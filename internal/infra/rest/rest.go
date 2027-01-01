//	@title			Switchyard LLM gateway API
//	@version		1.0
//	@description	OpenAI-compatible LLM gateway with team keys, rate limits, budgets, retries and provider fallback.
//	@license.name	Apache-2.0
//	@BasePath		/

//	@securityDefinitions.apikey	TeamKey
//	@in							header
//	@name						Authorization
//	@description				"Bearer " followed by a team API key (sk-sy-...), issued by team-manager.

// Package rest is llm-gateway's HTTP edge.
//
//   - rest.go: the route table, every endpoint in one place;
//   - <name>_controller.go: one controller per area, its handlers documented
//     with swag comments (make docs turns them into api/openapi);
//   - json_bodies.go: the JSON shapes (DTOs) and their mapping to the domain;
//   - errors.go: the error shape and codes.
package rest

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/switchyard-hq/go-service-kit/httpapi"
)

// Controllers holds every controller the route table calls. A new
// controller is a new field here, built in cmd/llm-gateway.
type Controllers struct {
	Health  *HealthController
	Chat    *ChatController
	Docs    *DocsController
	Metrics *MetricsController
	Keys    *KeyAuth   // nil: the gateway is open (unit tests of the other controllers)
	Limits  *RateLimit // nil: no rate limits
	// InternalCalls guards the internal API; nil leaves it out.
	InternalCalls *InternalCallAuth
	// Requests is told about every request (metrics); nil tells no one.
	Requests httpapi.RequestObserver
	// Tracing traces every request; the zero value traces nothing.
	Tracing httpapi.Tracing
}

// GatewayObserver is told about the gateway's own work, for metrics.
type GatewayObserver interface {
	// Overhead is the time a served chat request spent outside the router
	// (key check, rate limit, budget, encoding): the gateway's cost.
	Overhead(ctx context.Context, overhead time.Duration)
	RateLimited(ctx context.Context, team string)
	RateLimiterFailed(ctx context.Context)
}

// NewHandler serves the routes.
func NewHandler(logger *slog.Logger, controllers Controllers) http.Handler {
	return httpapi.NewHandler(routes(controllers), httpapi.HandlerOptions{
		Logger: logger, WriteError: writeError, Requests: controllers.Requests, Tracing: controllers.Tracing,
	})
}

// routes is the route table: to add an endpoint, add a line here and the
// controller function it names (with its swag comment), then run make docs.
func routes(c Controllers) []httpapi.Route { //nolint:varnamelen // c is read once per line of the table
	table := []httpapi.Route{
		{Method: http.MethodGet, Path: "/health", Handler: c.Health.live, Quiet: true},
		{Method: http.MethodGet, Path: "/ready", Handler: c.Health.ready, Quiet: true},
		{Method: http.MethodPost, Path: "/v1/chat/completions", Handler: c.withKey(c.Chat.chatCompletions)},
		{Method: http.MethodGet, Path: "/openapi.yaml", Handler: c.Docs.spec},
		{Method: http.MethodGet, Path: "/docs", Handler: c.Docs.swaggerUI},
		{Method: http.MethodGet, Path: "/metrics", Handler: c.Metrics.scrape, Quiet: true},
	}
	if c.InternalCalls != nil {
		table = append(table, httpapi.Route{
			Method: http.MethodPost, Path: "/internal/v1/keys/{" + pathKeyID + "}/chat/completions",
			Handler: c.InternalCalls.guard(c.withLimits(c.Chat.chatCompletions)),
		})
	}
	return table
}

// withKey guards a gateway handler with the team key, then the team's rate
// limit, when they are set.
func (c Controllers) withKey(handler http.HandlerFunc) http.HandlerFunc {
	handler = c.withLimits(handler)
	if c.Keys != nil {
		handler = c.Keys.guard(handler)
	}
	return handler
}

// withLimits holds the caller's team to its rate limit, when limits are set.
func (c Controllers) withLimits(handler http.HandlerFunc) http.HandlerFunc {
	if c.Limits != nil {
		return c.Limits.guard(handler)
	}
	return handler
}
