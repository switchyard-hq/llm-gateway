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

func postChat(t *testing.T, handler http.Handler, body string) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(
		t.Context(), http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	handler.ServeHTTP(recorder, request)
	return recorder
}
