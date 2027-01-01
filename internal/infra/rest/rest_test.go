package rest_test

import (
	"bytes"
	"crypto/rand"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/switchyard-hq/go-service-kit/httpserver"

	"github.com/switchyard-hq/llm-gateway/internal/app/completion"
	"github.com/switchyard-hq/llm-gateway/internal/infra/rest"
)

func newHandler(logs *bytes.Buffer, router *fakeRouter) http.Handler {
	logger := slog.New(slog.NewJSONHandler(logs, nil))
	return rest.NewHandler(logger, rest.Controllers{
		Health: rest.NewHealthController(httpserver.NewHealth(nil)),
		Chat: rest.NewChatController(
			completion.New(router, testRoutes(), completion.Dependencies{Now: time.Now, NewID: rand.Text}), nil, logger),
		Docs: rest.NewDocsController(),
	})
}

func serve(t *testing.T, handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
	handler.ServeHTTP(recorder, request)
	return recorder
}

func TestNewHandler_LogsRequestsButNotHealthChecks(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	handler := newHandler(&logs, &fakeRouter{})

	serve(t, handler, http.MethodGet, "/health", "")
	serve(t, handler, http.MethodGet, "/ready", "")
	assert.Empty(t, logs.String(), "probes are not logged")

	serve(t, handler, http.MethodGet, "/nope", "")
	assert.Contains(t, logs.String(), "/nope")
	assert.Contains(t, logs.String(), "request_id")
}

func TestNewHandler_RefusesInTheErrorShape(t *testing.T) {
	t.Parallel()
	handler := newHandler(&bytes.Buffer{}, &fakeRouter{})
	tests := map[string]struct {
		method, path, code string
		status             int
	}{
		"unknown path": {http.MethodGet, "/nope", "not_found", http.StatusNotFound},
		"wrong method": {http.MethodDelete, "/health", "method_not_allowed", http.StatusMethodNotAllowed},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), test.method, test.path, nil))
			assert.Equal(t, test.status, recorder.Code)
			assert.Contains(t, recorder.Body.String(), `"code":"`+test.code+`"`)
			assert.Equal(t, test.status == http.StatusMethodNotAllowed, recorder.Header().Get("Allow") != "")
		})
	}
}
