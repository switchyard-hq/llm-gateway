// Command llm-gateway runs Switchyard's LLM gateway: the OpenAI-compatible
// chat API over the providers and model chain in its config. It accepts
// only active team keys, loaded from team-manager and reloaded on its
// tenancy events; holds each team to its rate limit and monthly budget,
// shared through Valkey and seeded from usage-ledger; and publishes a usage
// event per call to Kafka for usage-ledger to record.
//
// This file is the composition root: it opens every resource the service
// uses, injects them into the services, builds the HTTP server, and owns
// startup and graceful shutdown. Business logic never goes here.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/switchyard-hq/llm-gateway/internal/app/access"
	"github.com/switchyard-hq/llm-gateway/internal/app/completion"
	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/app/routing"
	"github.com/switchyard-hq/llm-gateway/internal/app/spending"
	"github.com/switchyard-hq/llm-gateway/internal/domain/policy"
	"github.com/switchyard-hq/llm-gateway/internal/infra/metrics"
	"github.com/switchyard-hq/llm-gateway/internal/infra/rest"
	"github.com/switchyard-hq/llm-gateway/internal/infra/tenancyfeed"
	"github.com/switchyard-hq/llm-gateway/internal/infra/usagepublisher"
	"github.com/switchyard-hq/llm-gateway/internal/infra/valkey"
	"github.com/switchyard-hq/llm-gateway/internal/integrations/anthropic"
	"github.com/switchyard-hq/llm-gateway/internal/integrations/gemini"
	"github.com/switchyard-hq/llm-gateway/internal/integrations/openaicompat"
	"github.com/switchyard-hq/llm-gateway/internal/integrations/teammanager"
	"github.com/switchyard-hq/llm-gateway/internal/integrations/usageledger"
	"github.com/switchyard-hq/llm-gateway/internal/platform"
)

// usageFlushTimeout bounds how long shutdown waits for usage events to send.
const usageFlushTimeout = 5 * time.Second

// telemetryFlushTimeout bounds how long shutdown waits for buffered traces
// and logs to send.
const telemetryFlushTimeout = 5 * time.Second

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

// Run starts the service and serves until ctx is done, logging to
// logOutput. args may hold -config <path>; without it the PROFILE env var
// picks the file. getenv supplies secrets. The steps, in order:
//
//  1. Config, telemetry (traces and logs over OTLP, a metrics registry)
//     and the logger. A config error is returned, not logged, because the
//     logger is built from the config.
//  2. Resources: every outside system the service talks to (openResources).
//  3. Services, each given the resources it needs (newServices).
//  4. The HTTP server: port and timeouts (newServer); pprof on the debug
//     port, when set.
//  5. Background work (the key sync and its tenancy feed) starts beside
//     the server.
//  6. Serve, then shut down gracefully (serve); once requests have
//     drained, send their usage events and stop the background work; close
//     the resources.
//
// There is no worker pool: net/http runs each request on its own goroutine.
func Run(ctx context.Context, logOutput io.Writer, args []string, getenv func(string) string) error {
	settings, err := loadConfiguration(args, getenv)
	if err != nil {
		return err
	}
	telemetry, err := platform.SetupTelemetry(ctx, settings.Service.Name, version(), settings.Telemetry.endpoints())
	if err != nil {
		return err
	}
	logger := newLogger(logOutput, settings, telemetry)
	defer flushTelemetry(ctx, telemetry, logger)
	registry := platform.NewMetricsRegistry()

	outside, err := openResources(ctx, settings, getenv)
	if err != nil {
		return err
	}
	defer outside.close()

	gatewayServices := newServices(settings, outside, logger, observers{
		gateway: metrics.NewGateway(registry),
		tracing: rest.Tracing{Tracer: telemetry.Tracer.Tracer(tracerName), Propagator: telemetry.Propagator},
	})
	metrics.RegisterGatewayState(registry, gatewayServices.gatewayState())
	health := platform.NewHealth(gatewayServices.ready)
	controllers := gatewayServices.controllers(health, logger)
	controllers.Metrics = rest.NewMetricsController(platform.MetricsHandler(registry))
	server := newServer(settings.Server, rest.NewHandler(logger, controllers))
	debugDone, err := serveDebug(ctx, settings.Server)
	if err != nil {
		return err
	}
	defer func() { <-debugDone }()
	stopBackground := gatewayServices.startBackground(ctx)

	logger.Info("listening", slog.Int("port", settings.Server.Port), slog.String("config", settings.source),
		slog.Int("providers", len(outside.providers)), slog.Any("model_chain", modelNames(gatewayServices.routes.Default)),
		slog.Any("model_aliases", aliasedModelNames(gatewayServices.routes)))
	err = serve(ctx, server, health, settings.Server)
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
	// serviceToken is what other services show to call the internal API.
	serviceToken platform.Secret
	// valkey holds the rate limit buckets and budget counters.
	valkey *redis.Client
}

// openResources opens every resource the config names; if one fails, the
// ones already open are closed.
func openResources(ctx context.Context, settings configuration, getenv func(string) string) (*resources, error) {
	outside := &resources{httpClient: &http.Client{}}
	providers, err := openProviders(settings.Providers, outside.httpClient, getenv)
	if err != nil {
		return nil, err
	}
	outside.providers = providers
	if err := outside.openNeighbours(settings, getenv); err != nil {
		return nil, err
	}
	if err := outside.openKafka(ctx, settings); err != nil {
		outside.close()
		return nil, err
	}
	password, err := platform.LoadSecret(getenv, settings.Valkey.PasswordVar)
	if err != nil {
		outside.close()
		return nil, fmt.Errorf("valkey: %w", err)
	}
	if outside.valkey, err = platform.OpenValkey(ctx, platform.ValkeyServer{
		Addr: settings.Valkey.Addr, Username: settings.Valkey.Username, Password: password,
	}); err != nil {
		outside.close()
		return nil, err
	}
	return outside, nil
}

// openNeighbours reads the token services call the gateway with, and builds
// the clients of team-manager and usage-ledger. No call is made: the gateway
// starts while they are down, and becomes ready once team-manager answers.
func (r *resources) openNeighbours(settings configuration, getenv func(string) string) error {
	var err error
	if r.serviceToken, err = platform.LoadSecret(getenv, settings.InternalAPI.ServiceTokenEnv); err != nil {
		return fmt.Errorf("internal_api: %w", err)
	}
	token, err := platform.LoadSecret(getenv, settings.TeamManager.ServiceTokenEnv)
	if err != nil {
		return fmt.Errorf("team_manager: %w", err)
	}
	r.teamManager = teammanager.NewClient(teammanager.ClientOptions{
		BaseURL: settings.TeamManager.BaseURL, ServiceToken: token, Timeout: settings.TeamManager.Timeout,
	})
	if token, err = platform.LoadSecret(getenv, settings.UsageLedger.ServiceTokenEnv); err != nil {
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
	if r.eventProducer, err = platform.NewKafkaProducer(ctx, settings.Kafka.Brokers, settings.Service.Name); err != nil {
		return err
	}
	if err := platform.EnsureKafkaTopic(ctx, r.eventProducer, platform.KafkaTopic{
		Name: usagepublisher.Topic, Partitions: settings.Kafka.TopicPartitions, Replicas: settings.Kafka.TopicReplicas,
	}); err != nil {
		return err
	}
	r.tenancyFeed, err = platform.NewKafkaConsumer(ctx, settings.Kafka.Brokers, settings.Service.Name, tenancyfeed.Topic)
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
	factory := provider.NewFactory()
	gemini.Register(factory)
	openaicompat.Register(factory)
	anthropic.Register(factory)
	providers := make(map[string]provider.Provider, len(instances))
	for _, instance := range instances {
		var key platform.Secret
		if instance.KeyVar != "" {
			var err error
			if key, err = platform.LoadSecret(getenv, instance.KeyVar); err != nil {
				return nil, fmt.Errorf("provider %s: %w", instance.Name, err)
			}
		}
		built, err := factory.Build(provider.Config{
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
	serviceToken platform.Secret
	keySync      *access.Syncer
	tenancyFeed  *kgo.Client
	// limiter holds each team to its rate limit.
	limiter *valkey.Limiter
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
	tracing rest.Tracing
	logger  *slog.Logger
}

// observers are the metrics and traces the services report to.
type observers struct {
	gateway *metrics.Gateway
	tracing rest.Tracing
}

// newServices builds the services, injecting the resources each one needs.
func newServices(settings configuration, outside *resources, logger *slog.Logger, observed observers) services {
	routerOptions := settings.routerOptions()
	routerOptions.Tracer, routerOptions.Log = observed.tracing.Tracer, logger
	gatewayServices := services{
		router:         routing.New(outside.providers, routerOptions),
		routes:         settings.routes(),
		keys:           &access.Store{},
		serviceToken:   outside.serviceToken,
		tenancyFeed:    outside.tenancyFeed,
		limiter:        valkey.NewLimiter(outside.valkey, time.Now),
		gatewayMetrics: observed.gateway,
		tracing:        observed.tracing,
		logger:         logger,
	}
	gatewayServices.keySync = access.NewSyncer(outside.teamManager, gatewayServices.keys, access.SyncerOptions{
		Poll: settings.Access.KeysPollInterval,
	}, logger)
	// A month's counter missing from Valkey (expired, or lost with Valkey's
	// data) starts from what usage-ledger has recorded.
	spendCounter := valkey.NewSpendCounter(outside.valkey)
	gatewayServices.budget = spending.NewTracker(spendCounter, outside.usageLedger, spending.Options{
		Replicas: settings.Budget.GatewayReplicas, Now: time.Now,
	}, logger)
	gatewayServices.usage = usagepublisher.New(outside.eventProducer, observed.tracing.Propagator, logger)
	gatewayServices.completions = completion.New(gatewayServices.router, gatewayServices.routes, completion.Deps{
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
func (s services) controllers(health *platform.Health, logger *slog.Logger) rest.Controllers {
	keys := rest.NewKeyAuth(s.keys, time.Now)
	return rest.Controllers{
		Requests: s.gatewayMetrics,
		Tracing:  s.tracing,
		Health:   rest.NewHealthController(health),
		Chat:     rest.NewChatController(s.completions, s.gatewayMetrics, logger),
		Docs:     rest.NewDocsController(),
		Keys:     keys,
		Services: rest.NewServiceAuth(s.serviceToken, keys),
		Limits:   rest.NewRateLimit(s.limiter, s.gatewayMetrics, logger),
	}
}

// startBackground starts the work that runs beside the server (the key
// sync and its tenancy feed) and returns a function that sends the usage
// events still buffered, then stops the work and waits for it. The work
// gets its own context, so keys are still synced while requests drain
// after ctx ends.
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

// newLogger is the service's logger: JSON to logOutput and, when logs are
// exported, to the telemetry log handler too.
func newLogger(logOutput io.Writer, settings configuration, telemetry *platform.Telemetry) *slog.Logger {
	var extra []slog.Handler
	if telemetry.LogHandler != nil {
		extra = append(extra, telemetry.LogHandler)
	}
	return platform.NewLogger(logOutput, settings.Service.Name, version(), settings.Log.Level, extra...)
}

// flushTelemetry sends the traces and logs still buffered, within
// telemetryFlushTimeout, even after ctx has ended.
func flushTelemetry(ctx context.Context, telemetry *platform.Telemetry, logger *slog.Logger) {
	flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), telemetryFlushTimeout)
	defer cancel()
	if err := telemetry.Shutdown(flushCtx); err != nil {
		logger.Warn("telemetry not all sent before shutdown", slog.Any("error", err))
	}
}

// serveDebug serves pprof on settings.DebugPort until ctx ends; the returned
// channel closes when it has stopped. With no debug port it is closed at
// once. Listening happens before it returns, so a port in use fails
// startup.
func serveDebug(ctx context.Context, settings serverConfiguration) (<-chan struct{}, error) {
	done := make(chan struct{})
	if settings.DebugPort == 0 {
		close(done)
		return done, nil
	}
	server := &http.Server{
		Addr: ":" + strconv.Itoa(settings.DebugPort), Handler: platform.DebugHandler(),
		ReadHeaderTimeout: settings.ReadHeaderTimeout,
	}
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(ctx, "tcp", server.Addr)
	if err != nil {
		return nil, fmt.Errorf("debug port: %w", err)
	}
	go func() {
		defer close(done)
		_ = platform.Serve(ctx, server, listener, settings.DrainTimeout)
	}()
	return done, nil
}

// newServer builds the HTTP server from the server block. It sets no write
// timeout, so long streamed answers are not cut off; idle keep-alive
// connections are closed after settings.IdleTimeout.
func newServer(settings serverConfiguration, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              ":" + strconv.Itoa(settings.Port),
		Handler:           platform.RealIP(settings.trustedProxies(), handler),
		ReadHeaderTimeout: settings.ReadHeaderTimeout,
		IdleTimeout:       settings.IdleTimeout,
	}
}

// serve runs server until ctx is done, then shuts down gracefully:
//
//  1. /ready turns 503, and the server keeps serving for settings.ShutdownDelay,
//     so load balancers see it and stop sending new traffic first.
//  2. New connections are refused, and in-flight requests get
//     settings.DrainTimeout to finish; after that they are cancelled.
//
// ShutdownDelay plus DrainTimeout must fit in the platform's grace period
// (30s on Kubernetes by default), with a margin.
func serve(ctx context.Context, server *http.Server, health *platform.Health, settings serverConfiguration) error {
	serving, stopServing := context.WithCancel(context.WithoutCancel(ctx))
	defer stopServing()
	go func() {
		select {
		case <-ctx.Done():
		case <-serving.Done():
			return // the server stopped by itself
		}
		health.SetNotReady()
		delay := time.NewTimer(settings.ShutdownDelay)
		defer delay.Stop()
		<-delay.C
		stopServing()
	}()
	if err := platform.ListenAndServe(serving, server, settings.DrainTimeout); err != nil {
		return fmt.Errorf("serve: %w", err)
	}
	return nil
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

// version is the VCS revision the binary was built from, or "dev".
func version() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "dev"
	}
	for _, setting := range info.Settings {
		if setting.Key == "vcs.revision" {
			return setting.Value
		}
	}
	return "dev"
}
