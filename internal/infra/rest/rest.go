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
//   - wire.go: the JSON shapes (DTOs) and their mapping to the domain;
//   - errors.go: the error shape and codes.
package rest

import (
	"crypto/rand"
	"log/slog"
	"net/http"
	"regexp"
	"runtime/debug"

	"github.com/switchyard-hq/llm-gateway/internal/platform"
)

// headerRequestID carries the request's ID, taken from the client when it
// sends a sensible one.
const headerRequestID = "X-Request-ID"

// Controllers holds every controller the route table calls. A new
// controller is a new field here, built in cmd/llm-gateway.
type Controllers struct {
	Health  *HealthController
	Chat    *ChatController
	Docs    *DocsController
	Metrics *MetricsController
	Keys    *KeyAuth   // nil: the gateway is open (unit tests of the other controllers)
	Limits  *RateLimit // nil: no rate limits
	// Services guards the internal API; nil leaves it out.
	Services *ServiceAuth
	// Requests is told about every request (metrics); nil tells no one.
	Requests RequestObserver
	// Tracing traces every request; the zero value traces nothing.
	Tracing Tracing
}

// route is one endpoint: a method and path, and the controller function
// that answers it. Quiet routes are left out of the access log (probes and
// scrapers call them every few seconds). Internal routes are for the
// platform inside the network, refused at the edge and left out of the
// API docs.
type route struct {
	Method   string
	Path     string
	Handler  http.HandlerFunc
	Quiet    bool
	Internal bool
}

// NewHandler returns the service's HTTP handler: every route in the table,
// wrapped in request IDs, the access log and the request observer.
func NewHandler(logger *slog.Logger, controllers Controllers) http.Handler {
	mux := http.NewServeMux()
	var quiet []string
	for _, r := range routes(controllers) {
		mux.HandleFunc(r.Method+" "+r.Path, r.Handler)
		if r.Quiet {
			quiet = append(quiet, r.Path)
		}
	}
	handler := withRecovery(logger, withJSONRefusals(mux))
	return observe(controllers.Requests, controllers.Tracing, withRequestID(platform.AccessLog(logger, quiet...)(handler)))
}

// routes is the route table: to add an endpoint, add a line here and the
// controller function it names (with its swag comment), then run make docs.
func routes(c Controllers) []route { //nolint:varnamelen // c is read once per line of the table
	table := []route{
		{Method: http.MethodGet, Path: "/health", Handler: c.Health.live, Quiet: true},
		{Method: http.MethodGet, Path: "/ready", Handler: c.Health.ready, Quiet: true},
		{Method: http.MethodPost, Path: "/v1/chat/completions", Handler: c.withKey(c.Chat.chatCompletions)},
		{Method: http.MethodGet, Path: "/openapi.yaml", Handler: c.Docs.spec},
		{Method: http.MethodGet, Path: "/docs", Handler: c.Docs.swaggerUI},
		{Method: http.MethodGet, Path: "/metrics", Handler: c.Metrics.scrape, Quiet: true, Internal: true},
	}
	if c.Services != nil {
		table = append(table, route{
			Method: http.MethodPost, Path: "/internal/v1/keys/{" + pathKeyID + "}/chat/completions",
			Handler: c.Services.guard(c.withLimits(c.Chat.chatCompletions)), Internal: true,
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

// withRequestID gives every request an X-Request-ID, echoed in the
// response: the client's own if it looks sane, otherwise a new one.

func withRequestID(next http.Handler) http.Handler {
	saneID := regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(headerRequestID)
		if !saneID.MatchString(id) {
			id = rand.Text()
			r.Header.Set(headerRequestID, id)
		}
		w.Header().Set(headerRequestID, id)
		next.ServeHTTP(w, r)
	})
}

// withRecovery logs a handler's panic and answers 500, so the request is still
// counted and traced. An answer already begun is cut off instead.
func withRecovery(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorder := &statusWriter{ResponseWriter: w}
		defer func() {
			if cause := recover(); cause != nil {
				answerPanic(logger, recorder, r, cause)
			}
		}()
		next.ServeHTTP(recorder, r)
	})
}

func answerPanic(logger *slog.Logger, w *statusWriter, r *http.Request, cause any) {
	logger.ErrorContext(r.Context(), "request handler panicked",
		slog.Any("error", cause), slog.String("stack", string(debug.Stack())))
	if w.status != 0 {
		panic(http.ErrAbortHandler)
	}
	writeError(w, http.StatusInternalServerError, codeInternal, "internal error")
}

// withJSONRefusals answers what no route serves, 404 or 405, in the shape of
// every other error; the mux alone answers in plain text.
func withJSONRefusals(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		refuse, pattern := mux.Handler(r)
		if pattern != "" {
			mux.ServeHTTP(w, r)
			return
		}
		refusal := &statusOnly{ResponseWriter: w}
		refuse.ServeHTTP(refusal, r) // sets Allow on a 405
		if refusal.status == http.StatusMethodNotAllowed {
			writeError(w, refusal.status, codeMethodNotAllowed, "this path does not take "+r.Method)
			return
		}
		writeError(w, http.StatusNotFound, codeNotFound, "no such path")
	})
}

// statusOnly keeps an answer's status and headers, and drops its body.
type statusOnly struct {
	http.ResponseWriter

	status int
}

// WriteHeader keeps the status for the caller to send.
func (s *statusOnly) WriteHeader(status int) { s.status = status }

// Write drops the body.
func (s *statusOnly) Write(body []byte) (int, error) { return len(body), nil }
