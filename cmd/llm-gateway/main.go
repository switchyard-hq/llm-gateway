// Command llm-gateway runs Switchyard's LLM gateway: the OpenAI-compatible
// chat API over the providers and model chain in its config. It accepts
// only active team keys, loaded from team-manager and reloaded on its
// tenancy events; holds each team to its rate limit and monthly budget,
// shared through Valkey and seeded from usage-ledger; and publishes a usage
// event per call to Kafka for usage-ledger to record.
// It is the composition root: wiring, startup and graceful shutdown only.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/switchyard-hq/go-service-kit/buildinfo"
	"github.com/switchyard-hq/go-service-kit/httpapi"
	"github.com/switchyard-hq/go-service-kit/httpserver"
	"github.com/switchyard-hq/go-service-kit/kafka"
	"github.com/switchyard-hq/go-service-kit/logging"
	"github.com/switchyard-hq/go-service-kit/prometheusmetrics"
	"github.com/switchyard-hq/go-service-kit/secret"
	"github.com/switchyard-hq/go-service-kit/telemetry"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/switchyard-hq/llm-gateway/internal/app/access"
	"github.com/switchyard-hq/llm-gateway/internal/app/completion"
	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/app/routing"
	"github.com/switchyard-hq/llm-gateway/internal/app/spending"
	"github.com/switchyard-hq/llm-gateway/internal/domain/policy"
	"github.com/switchyard-hq/llm-gateway/internal/infra/metrics"
	"github.com/switchyard-hq/llm-gateway/internal/infra/providerhttp"
	"github.com/switchyard-hq/llm-gateway/internal/infra/rest"
	"github.com/switchyard-hq/llm-gateway/internal/infra/tenancyfeed"
	"github.com/switchyard-hq/llm-gateway/internal/infra/usagepublisher"
	"github.com/switchyard-hq/llm-gateway/internal/infra/valkey"
	"github.com/switchyard-hq/llm-gateway/internal/integrations/anthropic"
	"github.com/switchyard-hq/llm-gateway/internal/integrations/gemini"
	"github.com/switchyard-hq/llm-gateway/internal/integrations/openaicompat"
	"github.com/switchyard-hq/llm-gateway/internal/integrations/teammanager"
	"github.com/switchyard-hq/llm-gateway/internal/integrations/usageledger"
)

// usageFlushTimeout bounds how long shutdown waits for usage events to send.
const usageFlushTimeout = 5 * time.Second

// tracerName is the instrumentation scope of the service's spans.
const tracerName = "github.com/switchyard-hq/llm-gateway"

// errKeysNotLoaded fails readiness until the gateway has its first key snapshot.
var errKeysNotLoaded = errors.New("team keys not loaded yet")

const (
	// binaryName names the flag set and the error logged when no config
	// (and so no service name) could be loaded.
	binaryName = "llm-gateway"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	if err := Run(ctx, os.Stdout, os.Args[1:], os.Getenv); err != nil {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error(binaryName+" stopped", slog.Any("error", err))
		stop() // os.Exit skips deferred calls
		os.Exit(1)
	}
	stop()
}

// Run starts llm-gateway and serves until ctx is done, then drains: requests
// finish first, background work stops next, resources close last. args may
// hold -config <path>, else PROFILE picks the file; getenv supplies secrets.
// A configuration error is returned, not logged: the logger is built from it.
func Run(ctx context.Context, logOutput io.Writer, args []string, getenv func(string) string) error {
	settings, err := loadConfiguration(args, getenv)
	if err != nil {
		return err
	}
	serviceTelemetry, err := telemetry.Setup(ctx, settings.Service.Name, buildinfo.Version(), settings.Telemetry)
	if err != nil {
		return err
	}
	logger := logging.New(logOutput, settings.Service.Name, buildinfo.Version(), settings.Log.Level,
		serviceTelemetry.LogHandlers...)
	defer serviceTelemetry.Flush(ctx, logger)
	registry := prometheusmetrics.NewRegistry()

	external, err := openResources(ctx, settings, getenv)
	if err != nil {
		return err
	}
	defer external.close()

	gatewayServices := newServices(settings, external, logger, observers{
		gateway: metrics.NewGateway(registry),
		tracing: httpapi.Tracing{
			Tracer: serviceTelemetry.Tracer.Tracer(tracerName), Propagator: serviceTelemetry.Propagator,
		},
	})
	metrics.RegisterGatewayState(registry, gatewayServices.gatewayState())
	health := httpserver.NewHealth(gatewayServices.ready)
	controllers := gatewayServices.controllers(health, logger)
	controllers.Metrics = rest.NewMetricsController(prometheusmetrics.Handler(registry))
	controllers.Requests = prometheusmetrics.NewHTTP(registry, metrics.LatencyBuckets())
	debugDone, err := httpserver.ServeDebug(ctx, settings.Server)
	if err != nil {
		return err
	}
	defer func() { <-debugDone }()
	stopBackground := gatewayServices.startBackground(ctx)

	logger.Info("listening", slog.Int("port", settings.Server.Port), slog.String("config", settings.source),
		slog.Int("providers", len(external.providers)), slog.Any("model_chain", modelNames(gatewayServices.routes.Default)),
		slog.Any("model_aliases", aliasedModelNames(gatewayServices.routes)))
	err = httpserver.Serve(ctx, settings.Server, rest.NewHandler(logger, controllers), health)
	stopBackground()
	if err != nil {
		return err
	}
	logger.Info("stopped cleanly")
	return nil
}

// resources holds the outside systems the service talks to. Each is opened
// once, in openResources, and closed in close, in reverse order.
type resources struct {
	// providers are the LLM gateway's upstreams, by config name.
	providers map[string]provider.Provider
	// httpClient is shared by every provider, so connections are pooled.
	// Timeouts are set per call, not here.
	httpClient *http.Client
	// teamManager loads the key snapshot; usageLedger reads a team's
	// month-to-date spend. Both call internal APIs with the service token.
	teamManager *teammanager.Client
	usageLedger *usageledger.Client
	// eventProducer publishes usage events.
	eventProducer *kgo.Client
	// tenancyFeed reads team-manager's tenancy events, so the gateway
	// reloads its keys when they change.
	tenancyFeed *kgo.Client
	// serviceAuth checks the token other services show on the internal API.
	serviceAuth *httpapi.ServiceAuth
	// valkey holds the rate limit buckets and budget counters.
	valkey *redis.Client
}

// openResources opens every resource the config names; if one fails, the
// ones already open are closed.
func openResources(ctx context.Context, settings configuration, getenv func(string) string) (*resources, error) {
	external := &resources{httpClient: &http.Client{}}
	providers, err := openProviders(settings.Providers, external.httpClient, getenv)
	if err != nil {
		return nil, err
	}
	external.providers = providers
	if err := external.createServiceClients(settings, getenv); err != nil {
		return nil, err
	}
	if err := external.openKafka(ctx, settings); err != nil {
		external.close()
		return nil, err
	}
	password, err := secret.Load(getenv, settings.Valkey.PasswordEnv)
	if err != nil {
		external.close()
		return nil, fmt.Errorf("valkey: %w", err)
	}
	if external.valkey, err = valkey.Open(ctx, valkey.Server{
		Addr: settings.Valkey.Addr, Username: settings.Valkey.Username, Password: password,
	}); err != nil {
		external.close()
		return nil, err
	}
	return external, nil
}

// createServiceClients reads the token services call the gateway with, and builds
// the clients of team-manager and usage-ledger. No call is made: the gateway
// starts while they are down, and becomes ready once team-manager answers.
func (r *resources) createServiceClients(settings configuration, getenv func(string) string) error {
	token, err := secret.Load(getenv, settings.InternalAPI.ServiceTokenEnv)
	if err != nil {
		return fmt.Errorf("internal_api: %w", err)
	}
	if r.serviceAuth, err = httpapi.NewServiceAuth(token); err != nil {
		return fmt.Errorf("internal_api: %w", err)
	}
	token, err = secret.Load(getenv, settings.TeamManager.ServiceTokenEnv)
	if err != nil {
		return fmt.Errorf("team_manager: %w", err)
	}
	r.teamManager = teammanager.NewClient(teammanager.ClientOptions{
		BaseURL: settings.TeamManager.BaseURL, ServiceToken: token, Timeout: settings.TeamManager.Timeout,
	})
	if token, err = secret.Load(getenv, settings.UsageLedger.ServiceTokenEnv); err != nil {
		return fmt.Errorf("usage_ledger: %w", err)
	}
	r.usageLedger = usageledger.NewClient(usageledger.ClientOptions{
		BaseURL: settings.UsageLedger.BaseURL, ServiceToken: token, Timeout: settings.UsageLedger.Timeout,
	})
	return nil
}

// openKafka connects the usage event producer, makes sure the usage topic
// exists, and connects the tenancy feed. The tenancy topic is
// team-manager's: the feed waits for it to appear.
func (r *resources) openKafka(ctx context.Context, settings configuration) error {
	var err error
	if r.eventProducer, err = kafka.NewProducer(ctx, settings.Kafka.Brokers, settings.Service.Name); err != nil {
		return err
	}
	if err := kafka.EnsureTopic(ctx, r.eventProducer, kafka.Topic{
		Name: usagepublisher.Topic, Partitions: settings.Kafka.TopicPartitions, Replicas: settings.Kafka.TopicReplicas,
	}); err != nil {
		return err
	}
	r.tenancyFeed, err = tenancyfeed.Connect(ctx, settings.Kafka.Brokers, settings.Service.Name)
	return err
}

// close releases the resources, in reverse order of opening.
func (r *resources) close() {
	if r.valkey != nil {
		_ = r.valkey.Close()
	}
	if r.tenancyFeed != nil {
		r.tenancyFeed.Close()
	}
	if r.eventProducer != nil {
		r.eventProducer.Close()
	}
	r.httpClient.CloseIdleConnections()
}

// openProviders builds every provider instance, reading each key from the
// environment variable its config names.
func openProviders(
	instances []providerConfiguration, client *http.Client, getenv func(string) string,
) (map[string]provider.Provider, error) {
	factory := providerhttp.NewFactory()
	gemini.Register(factory)
	openaicompat.Register(factory)
	anthropic.Register(factory)
	providers := make(map[string]provider.Provider, len(instances))
	for _, instance := range instances {
		var key secret.Value
		if instance.APIKeyEnv != "" {
			var err error
			if key, err = secret.Load(getenv, instance.APIKeyEnv); err != nil {
				return nil, fmt.Errorf("provider %s: %w", instance.Name, err)
			}
		}
		built, err := factory.Build(providerhttp.Config{
			Name: instance.Name, Type: instance.Type, BaseURL: instance.BaseURL, APIKey: key, Timeout: instance.Timeout,
		}, client)
		if err != nil {
			return nil, err
		}
		providers[instance.Name] = built
	}
	return providers, nil
}

// services holds the use cases, each built from the resources it needs.
type services struct {
	// router sends each chat request along its model chain: retries,
	// backoff, fallback and circuit breakers.
	router *routing.Router
	// routes are the default model chain and the ones requests pick by name.
	routes policy.Routes
	// keys is the gateway's snapshot of active team keys, kept current by
	// keySync from team-manager and the tenancy events in tenancyFeed.
	keys *access.Store
	// serviceToken opens the internal API to other services.
	serviceAuth *httpapi.ServiceAuth
	keySync     *access.Syncer
	tenancyFeed *kgo.Client
	// limiter holds each team to its rate limit.
	limiter *valkey.RateLimiter
	// budget is each team's monthly spend, shared through Valkey and seeded
	// from usage-ledger.
	budget *spending.Tracker
	// completions answers chat requests within each team's budget,
	// publishing a usage event per call.
	completions *completion.Service
	usage       *usagepublisher.Publisher
	// gatewayMetrics observes requests, calls and refusals for Prometheus.
	gatewayMetrics *metrics.Gateway
	// tracing traces requests and provider attempts.
	tracing httpapi.Tracing
	logger  *slog.Logger
}

// observers are the metrics and traces the services report to.
type observers struct {
	gateway *metrics.Gateway
	tracing httpapi.Tracing
}

// newServices builds the services, injecting the resources each one needs.
func newServices(settings configuration, external *resources, logger *slog.Logger, observed observers) services {
	routerOptions := settings.routerOptions()
	routerOptions.Tracer, routerOptions.Log = observed.tracing.Tracer, logger
	gatewayServices := services{
		router:         routing.New(external.providers, routerOptions),
		routes:         settings.routes(),
		keys:           &access.Store{},
		serviceAuth:    external.serviceAuth,
		tenancyFeed:    external.tenancyFeed,
		limiter:        valkey.NewRateLimiter(external.valkey, time.Now),
		gatewayMetrics: observed.gateway,
		tracing:        observed.tracing,
		logger:         logger,
	}
	gatewayServices.keySync = access.NewSyncer(external.teamManager, gatewayServices.keys, access.SyncerOptions{
		Poll: settings.Access.KeysPollInterval,
	}, logger)
	// A month's counter missing from Valkey (expired, or lost with Valkey's
	// data) starts from what usage-ledger has recorded.
	spendCounter := valkey.NewSpendCounter(external.valkey)
	gatewayServices.budget = spending.NewTracker(spendCounter, external.usageLedger, spending.Options{
		Replicas: settings.Budget.GatewayReplicas, Now: time.Now,
	}, logger)
	gatewayServices.usage = usagepublisher.New(external.eventProducer, observed.tracing.Propagator, logger)
	gatewayServices.completions = completion.New(gatewayServices.router, gatewayServices.routes, completion.Dependencies{
		Budget: gatewayServices.budget, Usage: gatewayServices.usage, Observer: observed.gateway, Now: time.Now, NewID: newID,
	})
	return gatewayServices
}

// gatewayState is what the gateway metrics read at scrape time.
func (s services) gatewayState() metrics.GatewayState {
	return metrics.GatewayState{
		Breakers:         s.router.BreakerStates,
		Now:              time.Now,
		BudgetDegraded:   s.budget.Degraded,
		SnapshotLoadedAt: s.keys.LoadedAt,
		ActiveKeys: func() int {
			if snapshot := s.keys.Current(); snapshot != nil {
				return snapshot.Len()
			}
			return 0
		},
		UsageDropped: s.usage.Dropped,
	}
}

// ready is the readiness check: the gateway has loaded its keys. It stays
// ready while team-manager is down, serving from its last snapshot.
func (s services) ready(context.Context) error {
	if !s.keys.Ready() {
		return errKeysNotLoaded
	}
	return nil
}

// controllers builds the HTTP controllers over the services.
func (s services) controllers(health *httpserver.Health, logger *slog.Logger) rest.Controllers {
	keys := rest.NewKeyAuth(s.keys, time.Now)
	return rest.Controllers{
		Tracing:       s.tracing,
		Health:        rest.NewHealthController(health),
		Chat:          rest.NewChatController(s.completions, s.gatewayMetrics, logger),
		Docs:          rest.NewDocsController(),
		Keys:          keys,
		InternalCalls: rest.NewInternalCallAuth(s.serviceAuth, keys),
		Limits:        rest.NewRateLimit(s.limiter, s.gatewayMetrics, logger),
	}
}

// startBackground starts the key sync and its tenancy feed, and returns a
// function that sends the last usage events and stops them. They outlive ctx,
// so keys stay current while requests drain.
func (s services) startBackground(ctx context.Context) (stop func()) {
	backgroundCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	changes := make(chan struct{}, 1)
	var workers sync.WaitGroup
	workers.Go(func() { tenancyfeed.Watch(backgroundCtx, s.tenancyFeed, changes, s.logger) })
	workers.Go(func() { s.keySync.Run(backgroundCtx, changes) })
	return func() {
		// The last requests have finished: send their usage events first.
		flushCtx, flushCancel := context.WithTimeout(backgroundCtx, usageFlushTimeout)
		if err := s.usage.Flush(flushCtx); err != nil {
			s.logger.Warn("usage events not all sent before shutdown", slog.Any("error", err))
		}
		flushCancel()
		cancel()
		workers.Wait()
	}
}

// newID returns a UUIDv7: unique, and ordered by creation time, so new rows
// land at the end of their primary-key index.
func newID() string {
	return uuid.Must(uuid.NewV7()).String()
}

// modelNames lists the chain as provider/model, for the startup log.
func modelNames(route policy.Route) []string {
	names := make([]string, len(route.Entries))
	for i, entry := range route.Entries {
		names[i] = entry.Provider + "/" + entry.Model
	}
	return names
}

// aliasedModelNames lists each aliased chain as modelNames does, by alias.
func aliasedModelNames(routes policy.Routes) map[string][]string {
	names := make(map[string][]string, len(routes.Aliases))
	for alias, route := range routes.Aliases {
		names[alias] = modelNames(route)
	}
	return names
}
