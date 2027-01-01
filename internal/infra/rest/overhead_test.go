package rest_test

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/switchyard-hq/go-service-kit/httpserver"

	"github.com/switchyard-hq/llm-gateway/internal/app/completion"
	"github.com/switchyard-hq/llm-gateway/internal/app/routing"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/infra/rest"
)

// overheadObserver records the overhead it is told of.
type overheadObserver struct {
	mu        sync.Mutex
	overheads []time.Duration
}

func (o *overheadObserver) Overhead(_ context.Context, overhead time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.overheads = append(o.overheads, overhead)
}

func (o *overheadObserver) RateLimited(context.Context, string) {}
func (o *overheadObserver) RateLimiterFailed(context.Context)   {}

func (o *overheadObserver) recorded() []time.Duration {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.overheads)
}

func newObservedHandler(router *fakeRouter, observer *overheadObserver) http.Handler {
	logger := slog.New(slog.DiscardHandler)
	return rest.NewHandler(logger, rest.Controllers{
		Health: rest.NewHealthController(httpserver.NewHealth(nil)),
		Chat: rest.NewChatController(
			completion.New(router, testRoutes(), completion.Dependencies{Now: time.Now, NewID: rand.Text}), observer, logger),
		Docs: rest.NewDocsController(),
	})
}

func TestChatController_ReportsTheOverheadOfServedCalls(t *testing.T) {
	t.Parallel()
	observer := &overheadObserver{}
	whole := newObservedHandler(&fakeRouter{chat: answers}, observer)
	require.Equal(t, http.StatusOK, serve(t, whole, http.MethodPost, "/v1/chat/completions", hello).Code)

	streamed := newObservedHandler(&fakeRouter{stream: chunks(
		chat.Chunk{Delta: "hel"}, chat.Chunk{Delta: "lo"}, chat.Chunk{FinishReason: chat.FinishStop},
	)}, observer)
	require.Equal(t, http.StatusOK, serve(t, streamed, http.MethodPost, "/v1/chat/completions", helloSt).Code)

	failed := newObservedHandler(&fakeRouter{chat: func(context.Context) (routing.Result, error) {
		return routing.Result{}, errors.New("down")
	}}, observer)
	serve(t, failed, http.MethodPost, "/v1/chat/completions", hello)

	overheads := observer.recorded()
	require.Len(t, overheads, 2, "one per served call, the stream's at its first chunk; none for the failure")
	for _, overhead := range overheads {
		assert.GreaterOrEqual(t, overhead, time.Duration(0))
	}
}
