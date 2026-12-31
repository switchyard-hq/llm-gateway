package gemini

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
)

// streamServer serves events as SSE, then ends the stream the way finish
// says: "close" ends it cleanly, "abort" drops the connection, "hang" waits
// until the client goes and reports that on gone.
func streamServer(t *testing.T, events []string) *Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/v1beta/models/"+testModel+":streamGenerateContent", r.URL.Path)
		assert.Equal(t, "sse", r.URL.Query().Get("alt"))
		assert.Equal(t, testKey, r.Header.Get(apiKeyHeader))
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, ok := w.(http.Flusher)
		assert.True(t, ok)
		for _, event := range events {
			_, _ = io.WriteString(w, "data: "+event+"\r\n\r\n")
			flusher.Flush()
		}
	}))
	t.Cleanup(server.Close)
	return newTestClient(t, server.URL)
}

// collect reads chunks until the channel closes.
func collect(chunks <-chan chat.Chunk) []chat.Chunk {
	var got []chat.Chunk
	for chunk := range chunks {
		got = append(got, chunk)
	}
	return got
}

func textEvent(text string) string {
	return `{"responseId": "r1", "candidates": [{"content": {"role": "model", "parts": [{"text": "` + text + `"}]}}]}`
}

// finalEvent finishes the answer; one line, as an SSE data field must be.
const finalEvent = `{"responseId": "r1", ` +
	`"candidates": [{"content": {"role": "model", "parts": [{"text": " world"}]}, "finishReason": "STOP"}], ` +
	`"usageMetadata": {"promptTokenCount": 4, "candidatesTokenCount": 3, "thoughtsTokenCount": 10}}`

func TestStream_ChunksInOrder(t *testing.T) {
	t.Parallel()
	client := streamServer(t, []string{textEvent("Hel"), textEvent("lo"), finalEvent})

	chunks, err := client.Stream(t.Context(), sayHi())

	require.NoError(t, err)
	assert.Equal(t, []chat.Chunk{
		{Delta: "Hel"},
		{Delta: "lo"},
		{
			Delta: " world", FinishReason: chat.FinishStop,
			Usage: &chat.Usage{PromptTokens: 4, CompletionTokens: 13, ReasoningTokens: 10},
		},
	}, collect(chunks))
}

func TestStream_SkipsThoughtsAndEmptyEvents(t *testing.T) {
	t.Parallel()
	thought := `{"candidates": [{"content": {"parts": [{"text": "thinking...", "thought": true}]}}]}`
	usageOnly := `{"usageMetadata": {"promptTokenCount": 4}}`
	client := streamServer(t, []string{thought, usageOnly, textEvent("Hel"), finalEvent})

	chunks, err := client.Stream(t.Context(), sayHi())

	require.NoError(t, err)
	got := collect(chunks)
	require.Len(t, got, 2, "events with nothing to say send no chunk")
	assert.Equal(t, "Hel", got[0].Delta)
}

func TestStream_PromptBlocked(t *testing.T) {
	t.Parallel()
	blocked := `{"promptFeedback": {"blockReason": "SAFETY"}, "usageMetadata": {"promptTokenCount": 4}}`
	client := streamServer(t, []string{blocked})

	chunks, err := client.Stream(t.Context(), sayHi())

	require.NoError(t, err)
	got := collect(chunks)
	require.Len(t, got, 1)
	assert.Equal(t, chat.FinishContentFilter, got[0].FinishReason)
	assert.Equal(t, &chat.Usage{PromptTokens: 4}, got[0].Usage)
	assert.NoError(t, got[0].Err)
}

func TestStream_MalformedEventIsAnError(t *testing.T) {
	t.Parallel()
	client := streamServer(t, []string{textEvent("Hel"), `{"candidates": "nope"}`})

	chunks, err := client.Stream(t.Context(), sayHi())

	require.NoError(t, err)
	got := collect(chunks)
	require.Len(t, got, 2)
	assert.False(t, requireProviderError(t, got[1].Err).Retryable)
}
