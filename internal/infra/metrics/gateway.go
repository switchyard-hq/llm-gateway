// Package metrics turns what the service observes into Prometheus metrics.
// The app and rest packages declare small observer interfaces; the types
// here implement them, so nothing outside this package imports Prometheus
// collectors.
package metrics

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/switchyard-hq/go-service-kit/prometheusmetrics"

	"github.com/switchyard-hq/llm-gateway/internal/app/completion"
	"github.com/switchyard-hq/llm-gateway/internal/app/routing"
	"github.com/switchyard-hq/llm-gateway/internal/app/spending"
	"github.com/switchyard-hq/llm-gateway/internal/domain/budget"
)

// Label values.
const (
	outcomeOK         = "ok"
	outcomeError      = "error"
	reasonExceeded    = "exceeded"
	reasonUnavailable = "unavailable"
)

// LatencyBuckets span a probe (milliseconds) to a long LLM answer (minutes).
func LatencyBuckets() []float64 {
	return []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120}
}

// overheadBuckets are fine around the 10ms SLO threshold.
func overheadBuckets() []float64 {
	return []float64{0.0005, 0.001, 0.0025, 0.005, 0.0075, 0.01, 0.025, 0.05, 0.1}
}

// Gateway holds the metrics of the gateway's own work. It is the gateway
// observer of the rest package and the completion service's observer.
type Gateway struct {
	overhead      prometheus.Observer
	requests      *prometheus.CounterVec   // team, provider, model, status
	duration      *prometheus.HistogramVec // provider
	tokens        *prometheus.CounterVec   // team, provider, direction
	cost          *prometheus.CounterVec   // team, provider
	attempts      *prometheus.CounterVec   // provider, outcome
	fallbacks     *prometheus.CounterVec   // from, to
	rateLimited   *prometheus.CounterVec   // team
	limiterErrors prometheus.Counter
	budgetRefused *prometheus.CounterVec // team, reason
	budgetUse     *budgetUse
}

// NewGateway registers the gateway's metrics with registry.
func NewGateway(registry prometheus.Registerer) *Gateway {
	factory := prometheusmetrics.NewFactory(registry)
	usedShares := &budgetUse{
		desc: prometheus.NewDesc(prometheusmetrics.Namespace+"_budget_used_ratio", budgetUseHelp, []string{"team"}, nil),
		now:  time.Now, teams: map[string]monthShare{},
	}
	registry.MustRegister(usedShares)
	return &Gateway{
		budgetUse: usedShares,
		overhead: factory.Histogram("gateway_overhead_seconds",
			"Time a served chat request spent outside the router: key check, rate limit, budget, encoding.",
			overheadBuckets()).WithLabelValues(),
		requests: factory.Counter("requests_total", "Routed chat calls, by team, the provider and model that "+
			"served them (empty when none did) and status.", "team", "provider", "model", "status"),
		duration: factory.Histogram("request_duration_seconds", "Routed chat call duration, by serving provider.",
			LatencyBuckets(), "provider"),
		tokens: factory.Counter("tokens_total", "Tokens used, by team, provider and direction "+
			"(input, output, reasoning).", "team", "provider", "direction"),
		cost: factory.Counter("cost_micros_total", "Spend in micro-dollars, by team and provider.", "team", "provider"),
		attempts: factory.Counter("provider_attempts_total", "Calls to provider instances, by outcome (ok, error).",
			"provider", "outcome"),
		fallbacks: factory.Counter("fallbacks_total", "Moves along the model chain from one provider instance to "+
			"the next.", "from", "to"),
		rateLimited: factory.Counter("ratelimit_rejections_total", "Requests refused by the team's rate limit.", "team"),
		limiterErrors: factory.Counter("ratelimit_errors_total", "Requests let through because the rate limiter "+
			"failed.").WithLabelValues(),
		budgetRefused: factory.Counter("budget_rejections_total", "Calls refused by the team's budget, by reason "+
			"(exceeded, unavailable).", "team", "reason"),
	}
}

// Overhead records a served chat request's time outside the router.
func (g *Gateway) Overhead(ctx context.Context, overhead time.Duration) {
	prometheusmetrics.ObserveDuration(ctx, g.overhead, max(0, overhead))
}

// RateLimited counts a request the team's rate limit refused.
func (g *Gateway) RateLimited(_ context.Context, team string) {
	g.rateLimited.WithLabelValues(team).Inc()
}

// RateLimiterFailed counts a request let through because the limiter failed.
func (g *Gateway) RateLimiterFailed(context.Context) { g.limiterErrors.Inc() }

// CallFinished counts a routed call: its status, tokens, cost, the
// attempts it took and the fallbacks between them.
func (g *Gateway) CallFinished(ctx context.Context, call completion.Finished) {
	event := call.Event
	g.requests.WithLabelValues(call.Team, event.Provider, event.Model, strconv.Itoa(event.Status)).Inc()
	prometheusmetrics.ObserveDuration(ctx, g.duration.WithLabelValues(event.Provider), event.Latency)
	if event.Provider != "" {
		for direction, count := range map[string]int{
			"input": event.PromptTokens, "output": event.CompletionTokens, "reasoning": event.ReasoningTokens,
		} {
			if count > 0 {
				g.tokens.WithLabelValues(call.Team, event.Provider, direction).Add(float64(count))
			}
		}
		g.cost.WithLabelValues(call.Team, event.Provider).Add(float64(event.Cost))
	}
	g.countAttempts(call.Attempts)
}

// BudgetUsed records the share of team's monthly budget spent or reserved.
func (g *Gateway) BudgetUsed(_ context.Context, team string, spent, limit budget.Micros) {
	g.budgetUse.set(team, spent, limit)
}

// BudgetRefused counts a call the team's budget refused.
func (g *Gateway) BudgetRefused(_ context.Context, team string, err error) {
	reason := reasonUnavailable
	if errors.Is(err, spending.ErrBudgetExceeded) {
		reason = reasonExceeded
	}
	g.budgetRefused.WithLabelValues(team, reason).Inc()
}

// countAttempts counts each provider attempt and each move to another
// provider instance.
func (g *Gateway) countAttempts(attempts []routing.Attempt) {
	previous := ""
	for _, attempt := range attempts {
		if attempt.Provider == "" {
			continue // the route failed before naming a provider
		}
		outcome := outcomeOK
		if attempt.Err != nil {
			outcome = outcomeError
		}
		g.attempts.WithLabelValues(attempt.Provider, outcome).Inc()
		if previous != "" && previous != attempt.Provider {
			g.fallbacks.WithLabelValues(previous, attempt.Provider).Inc()
		}
		previous = attempt.Provider
	}
}

// GatewayState reads the gateway's state at scrape time. A nil function
// leaves its metric out.
type GatewayState struct {
	Breakers         func() map[string]routing.State
	BudgetDegraded   func() bool
	SnapshotLoadedAt func() (time.Time, bool)
	ActiveKeys       func() int
	UsageDropped     func() int64
	Now              func() time.Time
}

// RegisterGatewayState registers the metrics read from state at scrape
// time: breaker states, budget degraded mode, the key snapshot's age and
// the dropped usage events.
func RegisterGatewayState(registry prometheus.Registerer, state GatewayState) {
	if state.Breakers != nil {
		registry.MustRegister(&breakerCollector{
			desc: prometheus.NewDesc(prometheusmetrics.Namespace+"_breaker_state",
				"Each provider instance's circuit breaker: 0 closed, 1 open, 2 half-open.", []string{"provider"}, nil),
			states: state.Breakers,
		})
	}
	if state.BudgetDegraded != nil {
		registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: prometheusmetrics.Namespace, Name: "budget_degraded",
			Help: "1 while the budget store is down and this replica spends from its local share.",
		}, func() float64 { return boolValue(state.BudgetDegraded()) }))
	}
	if state.SnapshotLoadedAt != nil {
		registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: prometheusmetrics.Namespace, Name: "policy_snapshot_age_seconds",
			Help: "Age of the gateway's key snapshot; 0 before the first load.",
		}, func() float64 {
			loadedAt, ok := state.SnapshotLoadedAt()
			if !ok {
				return 0
			}
			return state.Now().Sub(loadedAt).Seconds()
		}))
	}
	if state.ActiveKeys != nil {
		registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: prometheusmetrics.Namespace, Name: "policy_active_keys",
			Help: "Active team API keys in the gateway's snapshot.",
		}, func() float64 { return float64(state.ActiveKeys()) }))
	}
	if state.UsageDropped != nil {
		registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
			Namespace: prometheusmetrics.Namespace, Name: "usage_events_dropped_total",
			Help: "Usage events dropped because the publish buffer was full.",
		}, func() float64 { return float64(state.UsageDropped()) }))
	}
}

// breakerCollector reports each breaker's state when scraped.
type breakerCollector struct {
	desc   *prometheus.Desc
	states func() map[string]routing.State
}

func (b *breakerCollector) Describe(descs chan<- *prometheus.Desc) { descs <- b.desc }

func (b *breakerCollector) Collect(metrics chan<- prometheus.Metric) {
	for provider, state := range b.states() {
		metrics <- prometheus.MustNewConstMetric(b.desc, prometheus.GaugeValue, float64(state), provider)
	}
}

// budgetUseHelp describes switchyard_budget_used_ratio.
const budgetUseHelp = "Share of each team's monthly budget spent or reserved this month, " +
	"as this replica last saw it at a reservation."

// budgetUse reports each team's budget share for the current month only:
// a share seen last month is dropped at the first scrape of the new one,
// so it cannot hold an alert open after the budget resets.
type budgetUse struct {
	desc  *prometheus.Desc
	now   func() time.Time
	mu    sync.Mutex
	teams map[string]monthShare
}

// monthShare is a team's budget share and the month (UTC, like the spend
// counters) it was seen in.
type monthShare struct {
	month string
	share float64
}

func (b *budgetUse) Describe(descs chan<- *prometheus.Desc) { descs <- b.desc }

func (b *budgetUse) Collect(metrics chan<- prometheus.Metric) {
	b.mu.Lock()
	defer b.mu.Unlock()
	month := b.month()
	for team, seen := range b.teams {
		if seen.month != month {
			delete(b.teams, team)
			continue
		}
		metrics <- prometheus.MustNewConstMetric(b.desc, prometheus.GaugeValue, seen.share, team)
	}
}

func (b *budgetUse) set(team string, spent, limit budget.Micros) {
	if limit <= 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.teams[team] = monthShare{month: b.month(), share: float64(spent) / float64(limit)}
}

func (b *budgetUse) month() string { return b.now().UTC().Format("2006-01") }

func boolValue(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
