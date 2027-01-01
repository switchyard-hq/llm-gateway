package main

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/switchyard-hq/go-service-kit/config"

	"github.com/switchyard-hq/llm-gateway/internal/app/routing"
	"github.com/switchyard-hq/llm-gateway/internal/domain/budget"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/domain/policy"
)

const (
	// defaultRouteAlias names the default chain in logs and errors.
	defaultRouteAlias = "model"
	// defaultMaxOutputTokens caps an answer when a route entry sets no limit.
	defaultMaxOutputTokens = 2048
	// defaultServiceCallTimeout bounds one call to team-manager or usage-ledger.
	defaultServiceCallTimeout = 5 * time.Second
	// defaultTopicPartitions and defaultTopicReplicas shape the usage topic
	// when the config does not.
	defaultTopicPartitions = 3
	defaultTopicReplicas   = 1
)

var (
	errNoProviderName  = errors.New("name is required")
	errDuplicateName   = errors.New("is defined twice")
	errUnknownProvider = errors.New("is not in providers")
	errNegativeSetting = errors.New("must not be negative")
	errRequired        = errors.New("is required")
)

// configuration is configuration-<profile>.yaml: every setting of
// llm-gateway, one block per concern. Field names mirror the YAML keys.
type configuration struct {
	config.CommonSettings `yaml:",inline"`

	source string // the file loaded, logged at startup; not read from YAML

	Providers []providerConfiguration `yaml:"providers"`
	Routing   routingConfiguration    `yaml:"routing"`
	Model     modelConfiguration      `yaml:"model"`
	// ModelAliases are the chains clients pick by name, in the request's model
	// field; any other name takes Model.
	ModelAliases map[string]modelConfiguration `yaml:"model_aliases"`
	Access       accessConfiguration           `yaml:"access"`
	InternalAPI  internalAPIConfiguration      `yaml:"internal_api"`
	Budget       budgetConfiguration           `yaml:"budget"`
	TeamManager  serviceClientConfiguration    `yaml:"team_manager"`
	UsageLedger  serviceClientConfiguration    `yaml:"usage_ledger"`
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

// serviceClientConfiguration is how the gateway calls another Switchyard service's
// internal API. The service token comes from the env var service_token_env
// names.
type serviceClientConfiguration struct {
	BaseURL         string        `yaml:"base_url"` // e.g. http://team-manager:8080
	ServiceTokenEnv string        `yaml:"service_token_env"`
	Timeout         time.Duration `yaml:"timeout"` // per call; zero uses defaultServiceCallTimeout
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
	PasswordEnv string `yaml:"password_env"` // env var holding the password
}

// providerConfiguration is one provider instance. The key is read from the
// environment variable api_key_env names, never from this file.
type providerConfiguration struct {
	Name      string        `yaml:"name"`        // what routes refer to, e.g. gemini-primary
	Type      string        `yaml:"type"`        // gemini, openai, openai_compatible or anthropic
	BaseURL   string        `yaml:"base_url"`    // empty uses the provider's public endpoint
	APIKeyEnv string        `yaml:"api_key_env"` // the env var holding the key (its name, never the key); empty when none
	Timeout   time.Duration `yaml:"timeout"`     // per call; streams: until the answer starts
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
	AttemptTimeout time.Duration             `yaml:"attempt_timeout"`
	Chain          []chainEntryConfiguration `yaml:"chain"`
}

type chainEntryConfiguration struct {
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
	var loaded configuration
	path, err := config.Load(binaryName, args, getenv, &loaded)
	if err != nil {
		return configuration{}, err
	}
	loaded.source = path
	loaded = loaded.withDefaults()
	if err := loaded.validate(); err != nil {
		return configuration{}, fmt.Errorf("invalid config %s: %w", path, err)
	}
	return loaded, nil
}

// withDefaults returns c with the settings the file left at zero filled in.
func (c configuration) withDefaults() configuration {
	c.CommonSettings = c.WithDefaults()
	for _, client := range []*serviceClientConfiguration{&c.TeamManager, &c.UsageLedger} {
		if client.Timeout == 0 {
			client.Timeout = defaultServiceCallTimeout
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
	errs := []error{c.Validate()}
	if c.Routing.Retries != nil && *c.Routing.Retries < 0 {
		errs = append(errs, fmt.Errorf("routing.retries %w", errNegativeSetting))
	}
	errs = append(errs, c.validateRequired()...)
	errs = append(errs, c.validateServiceClients()...)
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
		{"valkey.password_env", c.Valkey.PasswordEnv != ""},
	}
	for _, setting := range required {
		if !setting.set {
			errs = append(errs, fmt.Errorf("%s %w", setting.key, errRequired))
		}
	}
	return errs
}

// validateServiceClients checks the base URLs set are absolute http(s) and no
// duration is negative.
func (c configuration) validateServiceClients() []error {
	var errs []error
	clients := map[string]serviceClientConfiguration{"team_manager": c.TeamManager, "usage_ledger": c.UsageLedger}
	for name, client := range clients {
		if client.BaseURL != "" {
			errs = append(errs, config.CheckURL(name+".base_url", client.BaseURL))
		}
		if client.Timeout < 0 {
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
		route.Entries = append(route.Entries, policy.ChainEntry{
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
	options := routing.DefaultOptions()
	override := func(setting *time.Duration, value time.Duration) {
		if value > 0 {
			*setting = value
		}
	}
	if c.Routing.Retries != nil {
		options.Retries = *c.Routing.Retries
	}
	if c.Routing.BreakerFailures > 0 {
		options.BreakerFailures = c.Routing.BreakerFailures
	}
	override(&options.BackoffBase, c.Routing.BackoffBase)
	override(&options.BackoffMax, c.Routing.BackoffMax)
	override(&options.BreakerCooldown, c.Routing.BreakerCooldown)
	override(&options.RequestTimeout, c.Routing.RequestTimeout)
	override(&options.StreamIdleTimeout, c.Routing.StreamIdleTimeout)
	return options
}
