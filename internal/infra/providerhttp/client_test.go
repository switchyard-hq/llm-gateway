package providerhttp

import (
	"context"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/infra/sse"
)

// clientFor returns a client of a server that answers with handler.
func clientFor(t *testing.T, timeout time.Duration, handler http.HandlerFunc) *Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return &Client{
		Name: "p", BaseURL: server.URL, Timeout: timeout, HTTP: server.Client(),
		SetHeaders:  func(http.Header) {},
		ReadRefusal: func([]byte) Refusal { return Refusal{} },
	}
}

// post sends an empty request to the client's server.
func post(client *Client) Send {
	return func(ctx context.Context) (*http.Response, error) { return client.Post(ctx, "/", nil) }
}

// hang reads the request and never answers it.
func hang(_ http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body) // the server notices a client leaving only after the body is read
	<-r.Context().Done()
}

// words decodes each event's data as text; "." finishes the answer.
func words(events *sse.Reader) NextChunk {
	return func() (chat.Chunk, bool, error) {
		event, err := events.Next()
		if err == nil && event.Data == "." {
			return chat.Chunk{FinishReason: chat.FinishStop}, true, nil
		}
		return chat.Chunk{Delta: event.Data}, true, err
	}
}

func requireProviderError(t *testing.T, err error) *provider.Error {
	t.Helper()
	var providerErr *provider.Error
	require.ErrorAs(t, err, &providerErr)
	assert.Equal(t, "p", providerErr.Provider)
	return providerErr
}

func TestClient_SendAndDecodeFailsForGood(t *testing.T) {
	t.Parallel()
	notJSON := func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "{not json") }
	tests := map[string]struct {
		path string
		body any
		want string
	}{
		"a body that cannot be encoded": {path: "/", body: math.NaN(), want: "encode request"},
		"an invalid URL":                {path: "\x7f", want: "build request"},
		"an answer that is not JSON":    {path: "/", want: "decode response"},
	}
	for name, testCase := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			client := clientFor(t, 0, notJSON)
			send := func(ctx context.Context) (*http.Response, error) {
				return client.Post(ctx, testCase.path, testCase.body)
			}

			err := client.SendAndDecode(t.Context(), send, &struct{}{})

			require.ErrorContains(t, err, testCase.want)
			assert.False(t, requireProviderError(t, err).Retryable)
		})
	}
}

func TestClient_RefusalFallsBackToStatusAndHeader(t *testing.T) {
	t.Parallel()
	client := clientFor(t, 0, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusBadGateway)
	})

	_, streamErr := client.Stream(t.Context(), post(client), words)
	for _, err := range []error{client.SendAndDecode(t.Context(), post(client), nil), streamErr} {
		refused := requireProviderError(t, err)
		require.EqualError(t, err, "p: status 502: api error: Bad Gateway")
		assert.True(t, refused.Retryable)
		assert.Equal(t, 5*time.Second, refused.RetryAfter)
	}
}

func TestClient_TimeoutIsRetryable(t *testing.T) {
	t.Parallel()
	client := clientFor(t, 50*time.Millisecond, hang)

	_, streamErr := client.Stream(t.Context(), post(client), words)
	for _, err := range []error{client.SendAndDecode(t.Context(), post(client), nil), streamErr} {
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.True(t, requireProviderError(t, err).Retryable)
	}
}

func TestClient_TimeoutDoesNotCutALongAnswer(t *testing.T) {
	t.Parallel()
	const timeout = 50 * time.Millisecond
	client := clientFor(t, timeout, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "data: Hel\n\n")
		assert.NoError(t, http.NewResponseController(w).Flush())
		select { // the answer goes on well past the timeout
		case <-time.After(4 * timeout):
			_, _ = io.WriteString(w, "data: .\n\n")
		case <-r.Context().Done():
		}
	})

	chunks, err := client.Stream(t.Context(), post(client), words)

	require.NoError(t, err)
	assert.Equal(t, []chat.Chunk{{Delta: "Hel"}, {FinishReason: chat.FinishStop}}, drain(t, chunks))
}

func TestClient_CancelEndsTheRequest(t *testing.T) {
	t.Parallel()
	gone := make(chan struct{})
	client := clientFor(t, 0, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "data: Hel\n\n")
		assert.NoError(t, http.NewResponseController(w).Flush())
		hang(w, r)
		close(gone)
	})
	ctx, cancel := context.WithCancel(t.Context())

	chunks, err := client.Stream(ctx, post(client), words)
	require.NoError(t, err)
	assert.Equal(t, "Hel", (<-chunks).Delta)
	cancel()

	assert.Eventually(t, func() bool { return isClosed(gone) }, waitFor, tick, "the provider's request was not cancelled")
	assert.Empty(t, drain(t, chunks), "the channel closes")
}

func TestParseRetryAfter(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	tests := []struct {
		name   string
		header string
		want   time.Duration
	}{
		{name: "empty", header: "", want: 0},
		{name: "seconds", header: "17", want: 17 * time.Second},
		{name: "seconds with spaces", header: " 3 ", want: 3 * time.Second},
		{name: "negative seconds", header: "-5", want: 0},
		{name: "http date", header: now.Add(90 * time.Second).Format(http.TimeFormat), want: 90 * time.Second},
		{name: "http date in the past", header: now.Add(-time.Minute).Format(http.TimeFormat), want: 0},
		{name: "garbage", header: "soon", want: 0},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, testCase.want, parseRetryAfter(testCase.header, now))
		})
	}
}
