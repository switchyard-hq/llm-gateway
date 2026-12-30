package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net/netip"
	"net/url"
	"time"

	"github.com/switchyard-hq/llm-gateway/internal/app/routing"
	"github.com/switchyard-hq/llm-gateway/internal/domain/budget"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/domain/policy"
	"github.com/switchyard-hq/llm-gateway/internal/platform"
)

const (
	// envProfile picks the config file (configuration-<profile>.yaml).
	envProfile = "PROFILE"
	// defaultProfile is used when PROFILE is unset.
	defaultProfile = "local"
	// configPathFormat locates a profile's config file from the working directory.
	configPathFormat = "resources/config/configuration-%s.yaml"
	// defaultDrainTimeout is how long in-flight requests get on shutdown.
	defaultDrainTimeout = 10 * time.Second
	// maxPort is the highest TCP port.
	maxPort = 65535
	// defaultIdleTimeout closes keep-alive connections left idle this long.
	defaultIdleTimeout = 120 * time.Second
	// defaultReadHeaderTimeout bounds slow clients when the config sets
	// none; there is no write timeout, so slow streams are not cut.
	defaultReadHeaderTimeout = 5 * time.Second
	// defaultRouteAlias names the default chain in logs and errors.
	defaultRouteAlias = "model"
	// defaultMaxOutputTokens caps an answer when a route entry sets no limit.
	defaultMaxOutputTokens = 2048
	// defaultNeighbourTimeout bounds one call to team-manager or usage-ledger.
	defaultNeighbourTimeout = 5 * time.Second
	// defaultTopicPartitions and defaultTopicReplicas shape the usage topic
	// when the config does not.
	defaultTopicPartitions = 3
	defaultTopicReplicas   = 1
)

var (
	errInvalidCIDR      = errors.New("is not a CIDR, like 10.0.0.0/8")
	errInvalidPort      = errors.New("server.port must be between 1 and 65535")
	errInvalidDebugPort = errors.New("server.debug_port must be 0 (off) or a port other than server.port")
	errInvalidURL       = errors.New("must be an absolute http or https URL")
	errNegativeDrain    = errors.New("server.drain_timeout must not be negative")
	errNegativeHeader   = errors.New("server.read_header_timeout must not be negative")
	errNegativeIdle     = errors.New("server.idle_timeout must not be negative")
	errNegativeDelay    = errors.New("server.shutdown_delay must not be negative")
	errMissingName      = errors.New("service.name is required")
	errInvalidLevel     = errors.New("log.level must be debug, info, warn or error")
	errUnexpectedArgs   = errors.New("unexpected arguments")
	errNoProviderName   = errors.New("name is required")
	errDuplicateName    = errors.New("is defined twice")
	errUnknownProvider  = errors.New("is not in providers")
	errNegativeSetting  = errors.New("must not be negative")
	errRequired         = errors.New("is required")
)

// configuration is configuration-<profile>.yaml: every setting of
// llm-gateway, one block per concern. Field names mirror the YAML keys.
type configuration struct {
	source    string                  // the file loaded, logged at startup; not read from YAML
	Service   serviceConfiguration    `yaml:"service"`
	Log       logConfiguration        `yaml:"log"`
	Telemetry telemetryConfiguration  `yaml:"telemetry"`
	Server    serverConfiguration     `yaml:"server"`
	Providers []providerConfiguration `yaml:"providers"`
	Routing   routingConfiguration    `yaml:"routing"`
	Model     modelConfiguration      `yaml:"model"`
	// ModelAliases are the chains clients pick by name, in the request's model
	// field; any other name takes Model.
	ModelAliases map[string]modelConfiguration `yaml:"model_aliases"`
	Access       accessConfiguration           `yaml:"access"`
	InternalAPI  internalAPIConfiguration      `yaml:"internal_api"`
	Budget       budgetConfiguration           `yaml:"budget"`
	TeamManager  neighbourConfiguration        `yaml:"team_manager"`
	UsageLedger  neighbourConfiguration        `yaml:"usage_ledger"`
	Kafka        kafkaConfiguration            `yaml:"kafka"`
	Valkey       valkeyConfiguration           `yaml:"valkey"`
}

// accessConfiguration is how the gateway keeps its team keys current.
type accessConfiguration struct {
	// KeysPollInterval is how often the key snapshot is reloaded from
	// team-manager without a change event from Kafka; zero uses 30s.
	KeysPollInterval time.Duration `yaml:"keys_poll_interval"`
}

// internalAPIConfiguration is who may call the internal API: the services that
// show the token in the env var service_token_env names.
type internalAPIConfiguration struct {
	ServiceTokenEnv string `yaml:"service_token_env"`
}

// budgetConfiguration is how the gateway enforces monthly budgets.
type budgetConfiguration struct {
	// GatewayReplicas is how many replicas share each team's budget while
	// Valkey is down: each may spend 1/GatewayReplicas of what was left.
	// Zero uses 1.
	GatewayReplicas int `yaml:"gateway_replicas"`
}

// neighbourConfiguration is how the gateway calls another Switchyard service's
// internal API. The service token comes from the env var service_token_env
// names.
type neighbourConfiguration struct {
	BaseURL         string        `yaml:"base_url"` // e.g. http://team-manager:8080
	ServiceTokenEnv string        `yaml:"service_token_env"`
	Timeout         time.Duration `yaml:"timeout"` // per call; zero uses defaultNeighbourTimeout
}

// kafkaConfiguration is where usage events are published and tenancy events read.
type kafkaConfiguration struct {
	Brokers         []string `yaml:"brokers"`
	TopicPartitions int32    `yaml:"topic_partitions"` // zero uses defaultTopicPartitions
	TopicReplicas   int16    `yaml:"topic_replicas"`   // zero uses defaultTopicReplicas
}

// valkeyConfiguration is where the gateway keeps its shared counters (rate limit
// buckets). The password comes from the env var password_env names.
type valkeyConfiguration struct {
	Addr        string `yaml:"addr"`         // host:port
	Username    string `yaml:"username"`     // ACL user; empty for the default user
	PasswordVar string `yaml:"password_env"` // env var holding the password
}

// serviceConfiguration identifies the service in logs (and later metrics and traces).
type serviceConfiguration struct {
	Name string `yaml:"name"`
}

// telemetryConfiguration is where traces and logs are sent, over OTLP/HTTP. An
// empty URL turns that signal off; metrics are scraped from /metrics.
type telemetryConfiguration struct {
	TracesURL string `yaml:"traces_url"` // e.g. http://tempo:4318/v1/traces
	LogsURL   string `yaml:"logs_url"`   // e.g. http://loki:3100/otlp/v1/logs
}

// endpoints is the telemetry block as the platform takes it.
func (t telemetryConfiguration) endpoints() platform.TelemetryEndpoints {
	return platform.TelemetryEndpoints{Traces: t.TracesURL, Logs: t.LogsURL}
}

// validate checks each URL set is absolute http(s).
func (t telemetryConfiguration) validate() []error {
	var errs []error
	for _, setting := range []struct{ key, value string }{
		{"telemetry.traces_url", t.TracesURL}, {"telemetry.logs_url", t.LogsURL},
	} {
		key, value := setting.key, setting.value
		if value == "" {
			continue
		}
		if u, err := url.Parse(value); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			errs = append(errs, fmt.Errorf("%s %q: %w", key, value, errInvalidURL))
		}
	}
	return errs
}

// logConfiguration is the logging block.
type logConfiguration struct {
	Level string `yaml:"level"` // debug, info, warn or error; empty means info
}

// serverConfiguration is the HTTP server block.
type serverConfiguration struct {
	Port int `yaml:"port"` // TCP port, on every interface
	// DebugPort serves pprof, reachable only inside the network (never
	// published); zero turns it off.
	DebugPort         int           `yaml:"debug_port"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"` // zero uses defaultReadHeaderTimeout
	IdleTimeout       time.Duration `yaml:"idle_timeout"`        // zero uses defaultIdleTimeout
	ShutdownDelay     time.Duration `yaml:"shutdown_delay"`      // not ready, still serving, before the drain
	DrainTimeout      time.Duration `yaml:"drain_timeout"`       // zero uses defaultDrainTimeout
	// TrustedProxies are the CIDRs of proxies in front of the service (the
	// nginx edge); from them, X-Real-IP names the client. Empty: none.
	TrustedProxies []string `yaml:"trusted_proxies"`
}

// trustedProxies parses TrustedProxies; validate has checked them.
func (s serverConfiguration) trustedProxies() []netip.Prefix {
	prefixes := make([]netip.Prefix, 0, len(s.TrustedProxies))
	for _, cidr := range s.TrustedProxies {
		if prefix, err := netip.ParsePrefix(cidr); err == nil {
			prefixes = append(prefixes, prefix.Masked())
		}
	}
	return prefixes
}

// providerConfiguration is one provider instance. The key is read from the
// environment variable api_key_env names, never from this file.
type providerConfiguration struct {
	Name    string        `yaml:"name"`        // what routes refer to, e.g. gemini-primary
	Type    string        `yaml:"type"`        // gemini, openai, openai_compatible or anthropic
	BaseURL string        `yaml:"base_url"`    // empty uses the provider's public endpoint
	KeyVar  string        `yaml:"api_key_env"` // the env var holding the key (its name, never the key); empty when none
	Timeout time.Duration `yaml:"timeout"`     // per call; streams: until the answer starts
}

// routingConfiguration tunes retries, backoff and breakers; zero values use the
// router's defaults.
type routingConfiguration struct {
	Retries           *int          `yaml:"retries"` // nil uses the default; 0 disables retries
	BackoffBase       time.Duration `yaml:"backoff_base"`
	BackoffMax        time.Duration `yaml:"backoff_max"`
	BreakerFailures   int           `yaml:"breaker_failures"`
	BreakerCooldown   time.Duration `yaml:"breaker_cooldown"`
	RequestTimeout    time.Duration `yaml:"request_timeout"`
	StreamIdleTimeout time.Duration `yaml:"stream_idle_timeout"`
}

// modelConfiguration is one model chain: the provider and model pairs tried in
// order.
type modelConfiguration struct {
	AttemptTimeout time.Duration        `yaml:"attempt_timeout"`
	Chain          []entryConfiguration `yaml:"chain"`
}

type entryConfiguration struct {
	Provider        string `yaml:"provider"`
	Model           string `yaml:"model"`
	MaxOutputTokens int    `yaml:"max_output_tokens"` // zero uses defaultMaxOutputTokens
	Reasoning       string `yaml:"reasoning"`         // minimal, low, medium or high; empty: provider default
	// The model's price in US dollars per million tokens; zero for a free tier.
	InputUSDPer1M  float64 `yaml:"input_usd_per_1m"`
	OutputUSDPer1M float64 `yaml:"output_usd_per_1m"`
}

// loadConfiguration reads the file named by -config, or the PROFILE's file.
func loadConfiguration(args []string, getenv func(string) string) (configuration, error) {
	profile := getenv(envProfile)
	if profile == "" {
		profile = defaultProfile
	}
	flags := flag.NewFlagSet(binaryName, flag.ContinueOnError)
	path := flags.String("config", fmt.Sprintf(configPathFormat, profile), "path to the YAML config")
	if err := flags.Parse(args); err != nil {
		return configuration{}, fmt.Errorf("parse flags: %w", err)
	}
	if flags.NArg() > 0 {
		return configuration{}, fmt.Errorf("%w: %v", errUnexpectedArgs, flags.Args())
	}
	loaded := configuration{source: *path}
	if err := platform.LoadYAML(*path, &loaded); err != nil {
		return configuration{}, err
	}
	loaded = loaded.withDefaults()
	if err := loaded.validate(); err != nil {
		return configuration{}, fmt.Errorf("invalid config %s: %w", *path, err)
	}
	return loaded, nil
}

// withDefaults returns c with the settings the file left at zero filled in.
func (c configuration) withDefaults() configuration {
	if c.Server.DrainTimeout == 0 {
		c.Server.DrainTimeout = defaultDrainTimeout
	}
	if c.Server.IdleTimeout == 0 {
		c.Server.IdleTimeout = defaultIdleTimeout
	}
	if c.Server.ReadHeaderTimeout == 0 {
		c.Server.ReadHeaderTimeout = defaultReadHeaderTimeout
	}
	for _, neighbour := range []*neighbourConfiguration{&c.TeamManager, &c.UsageLedger} {
		if neighbour.Timeout == 0 {
			neighbour.Timeout = defaultNeighbourTimeout
		}
	}
	if c.Kafka.TopicPartitions == 0 {
		c.Kafka.TopicPartitions = defaultTopicPartitions
	}
	if c.Kafka.TopicReplicas == 0 {
		c.Kafka.TopicReplicas = defaultTopicReplicas
	}
	c.Model.capOutput()
	for _, aliased := range c.ModelAliases {
		aliased.capOutput()
	}
	return c
}

// capOutput gives the chain's entries without an output limit the default one.
func (m modelConfiguration) capOutput() {
	for i := range m.Chain {
		if m.Chain[i].MaxOutputTokens == 0 {
			m.Chain[i].MaxOutputTokens = defaultMaxOutputTokens
		}
	}
}

// validate reports every invalid setting.
func (c configuration) validate() error {
	var errs []error
	if c.Service.Name == "" {
		errs = append(errs, errMissingName)
	}
	if !validLevel(c.Log.Level) {
		errs = append(errs, errInvalidLevel)
	}
	errs = append(errs, c.Server.validate()...)
	errs = append(errs, c.Telemetry.validate()...)
	if c.Routing.Retries != nil && *c.Routing.Retries < 0 {
		errs = append(errs, fmt.Errorf("routing.retries %w", errNegativeSetting))
	}
	errs = append(errs, c.validateRequired()...)
	errs = append(errs, c.validateNeighbours()...)
	return errors.Join(append(errs, c.validateProvidersAndModel()...)...)
}

// validateRequired reports every required setting left empty.
func (c configuration) validateRequired() []error {
	var errs []error
	required := []struct {
		key string
		set bool
	}{
		{"internal_api.service_token_env", c.InternalAPI.ServiceTokenEnv != ""},
		{"team_manager.base_url", c.TeamManager.BaseURL != ""},
		{"team_manager.service_token_env", c.TeamManager.ServiceTokenEnv != ""},
		{"usage_ledger.base_url", c.UsageLedger.BaseURL != ""},
		{"usage_ledger.service_token_env", c.UsageLedger.ServiceTokenEnv != ""},
		{"kafka.brokers", len(c.Kafka.Brokers) > 0},
		{"valkey.addr", c.Valkey.Addr != ""},
		{"valkey.password_env", c.Valkey.PasswordVar != ""},
	}
	for _, setting := range required {
		if !setting.set {
			errs = append(errs, fmt.Errorf("%s %w", setting.key, errRequired))
		}
	}
	return errs
}

// validateNeighbours checks the base URLs set are absolute http(s) and no
// duration is negative.
func (c configuration) validateNeighbours() []error {
	var errs []error
	neighbours := map[string]neighbourConfiguration{"team_manager": c.TeamManager, "usage_ledger": c.UsageLedger}
	for name, neighbour := range neighbours {
		if neighbour.BaseURL != "" {
			if parsed, err := url.Parse(neighbour.BaseURL); err != nil ||
				(parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
				errs = append(errs, fmt.Errorf("%s.base_url %q: %w", name, neighbour.BaseURL, errInvalidURL))
			}
		}
		if neighbour.Timeout < 0 {
			errs = append(errs, fmt.Errorf("%s.timeout %w", name, errNegativeSetting))
		}
	}
	for name, negative := range map[string]bool{
		"access.keys_poll_interval": c.Access.KeysPollInterval < 0, "budget.gateway_replicas": c.Budget.GatewayReplicas < 0,
	} {
		if negative {
			errs = append(errs, fmt.Errorf("%s %w", name, errNegativeSetting))
		}
	}
	return errs
}

// validateProvidersAndModel checks provider names are unique and every
// entry of every chain names a configured provider.
func (c configuration) validateProvidersAndModel() []error {
	var errs []error
	providers := make(map[string]bool, len(c.Providers))
	for i, instance := range c.Providers {
		switch {
		case instance.Name == "":
			errs = append(errs, fmt.Errorf("providers[%d]: %w", i, errNoProviderName))
		case providers[instance.Name]:
			errs = append(errs, fmt.Errorf("providers[%d]: %s %w", i, instance.Name, errDuplicateName))
		}
		providers[instance.Name] = true
	}
	routes := c.routes()
	errs = append(errs, validateRoute("model", routes.Default, providers)...)
	for alias, route := range routes.Aliases {
		errs = append(errs, validateRoute("model_aliases."+alias, route, providers)...)
	}
	return errs
}

// validateRoute checks the route configured under setting, and that its
// entries name configured providers.
func validateRoute(setting string, route policy.Route, providers map[string]bool) []error {
	var errs []error
	if err := route.Validate(); err != nil {
		errs = append(errs, fmt.Errorf("%s: %w", setting, err))
	}
	for i, entry := range route.Entries {
		if entry.Provider != "" && !providers[entry.Provider] {
			errs = append(errs, fmt.Errorf("%s.chain[%d]: provider %s %w", setting, i, entry.Provider, errUnknownProvider))
		}
	}
	return errs
}

// routes returns the default chain and the aliased ones as the routes
// requests take.
func (c configuration) routes() policy.Routes {
	routes := policy.Routes{
		Default: c.Model.route(defaultRouteAlias), Aliases: make(map[string]policy.Route, len(c.ModelAliases)),
	}
	for alias, aliased := range c.ModelAliases {
		routes.Aliases[alias] = aliased.route(alias)
	}
	return routes
}

// route returns the chain as a route called alias.
func (m modelConfiguration) route(alias string) policy.Route {
	route := policy.Route{Alias: alias, AttemptTimeout: m.AttemptTimeout}
	for _, entry := range m.Chain {
		route.Entries = append(route.Entries, policy.Entry{
			Provider: entry.Provider, Model: entry.Model, MaxOutputTokens: entry.MaxOutputTokens,
			Reasoning: chat.Reasoning(entry.Reasoning),
			Price: budget.Price{
				InputPer1M: usdToMicros(entry.InputUSDPer1M), OutputPer1M: usdToMicros(entry.OutputUSDPer1M),
			},
		})
	}
	return route
}

// usdToMicros converts a dollar amount from the config to micro-dollars.
func usdToMicros(usd float64) budget.Micros {
	return budget.Micros(math.Round(usd * budget.MicrosPerUSD))
}

// routerOptions returns the router defaults overridden by the routing block.
func (c configuration) routerOptions() routing.Options {
	opts := routing.DefaultOptions()
	set := func(dst *time.Duration, value time.Duration) {
		if value > 0 {
			*dst = value
		}
	}
	if c.Routing.Retries != nil {
		opts.Retries = *c.Routing.Retries
	}
	if c.Routing.BreakerFailures > 0 {
		opts.BreakerFailures = c.Routing.BreakerFailures
	}
	set(&opts.BackoffBase, c.Routing.BackoffBase)
	set(&opts.BackoffMax, c.Routing.BackoffMax)
	set(&opts.BreakerCooldown, c.Routing.BreakerCooldown)
	set(&opts.RequestTimeout, c.Routing.RequestTimeout)
	set(&opts.StreamIdleTimeout, c.Routing.StreamIdleTimeout)
	return opts
}

// validate reports every invalid setting in the server block.
func (s serverConfiguration) validate() []error {
	var errs []error
	if s.Port < 1 || s.Port > maxPort {
		errs = append(errs, errInvalidPort)
	}
	if s.DebugPort < 0 || s.DebugPort > maxPort || s.DebugPort == s.Port {
		errs = append(errs, errInvalidDebugPort)
	}
	negative := []struct {
		value time.Duration
		err   error
	}{
		{s.DrainTimeout, errNegativeDrain},
		{s.IdleTimeout, errNegativeIdle},
		{s.ShutdownDelay, errNegativeDelay},
		{s.ReadHeaderTimeout, errNegativeHeader},
	}
	for _, setting := range negative {
		if setting.value < 0 {
			errs = append(errs, setting.err)
		}
	}
	for _, cidr := range s.TrustedProxies {
		if _, err := netip.ParsePrefix(cidr); err != nil {
			errs = append(errs, fmt.Errorf("server.trusted_proxies %q: %w", cidr, errInvalidCIDR))
		}
	}
	return errs
}

// validLevel reports whether level is a log level slog knows, or empty.
func validLevel(level string) bool {
	if level == "" {
		return true
	}
	var parsed slog.Level
	return parsed.UnmarshalText([]byte(level)) == nil
}
