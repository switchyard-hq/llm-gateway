package openaicompat

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
)

// Events of a typical OpenAI stream, in order.
const (
	roleEvent   = `{"id": "c1", "model": "gpt-5-mini", "choices": [{"delta": {"role": "assistant", "content": ""}}]}`
	finishEvent = `{"id": "c1", "choices": [{"delta": {}, "finish_reason": "length"}]}`
	usageEvent  = `{"id": "c1", "choices": [], "usage": {"prompt_tokens": 4, "completion_tokens": 30, ` +
		`"completion_tokens_details": {"reasoning_tokens": 20}}}`
	doneEvent = "[DONE]"
)

func textEvent(text string) string {
	return `{"id": "c1", "choices": [{"delta": {"content": "` + text + `"}, "finish_reason": null}]}`
}

// streamServer checks the request asks for a stream with usage, serves
// events as SSE, then ends the way finish says: "close" ends cleanly,
// "abort" drops the connection, "hang" waits until the client goes and
// reports that on gone.
func streamServer(t *testing.T, events []string) *Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, true, body["stream"])
		assert.Equal(t, map[string]any{"include_usage": true}, body["stream_options"])
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, ok := w.(http.Flusher)
		assert.True(t, ok)
		for _, event := range events {
			_, _ = io.WriteString(w, "data: "+event+"\n\n")
			flusher.Flush()
		}
	}))
	t.Cleanup(server.Close)
	return clientFor(t, server.URL)
}

// collect reads chunks until the channel closes.
func collect(chunks <-chan chat.Chunk) []chat.Chunk {
	var got []chat.Chunk
	for chunk := range chunks {
		got = append(got, chunk)
	}
	return got
}

func TestStream_ChunksInOrder(t *testing.T) {
	t.Parallel()
	events := []string{roleEvent, textEvent("Hel"), textEvent("lo"), finishEvent, usageEvent, doneEvent}
	client := streamServer(t, events)

	chunks, err := client.Stream(t.Context(), sayHi())

	require.NoError(t, err)
	assert.Equal(t, []chat.Chunk{
		{Delta: "Hel"},
		{Delta: "lo"},
		{
			FinishReason: chat.FinishLength,
			Usage:        &chat.Usage{PromptTokens: 4, CompletionTokens: 30, ReasoningTokens: 20},
		},
	}, collect(chunks), "the empty role event sends nothing; usage rides on the finish")
}

func TestStream_ServerWithoutUsageStillFinishes(t *testing.T) {
	t.Parallel()
	client := streamServer(t, []string{textEvent("Hel"), finishEvent, doneEvent})

	chunks, err := client.Stream(t.Context(), sayHi())

	require.NoError(t, err)
	got := collect(chunks)
	require.Len(t, got, 2)
	assert.Equal(t, chat.FinishLength, got[1].FinishReason)
	assert.Nil(t, got[1].Usage)
	assert.NoError(t, got[1].Err)
}

func TestStream_FinishWithoutDoneStillFinishes(t *testing.T) {
	t.Parallel()
	client := streamServer(t, []string{textEvent("Hel"), finishEvent, usageEvent})

	chunks, err := client.Stream(t.Context(), sayHi())

	require.NoError(t, err)
	got := collect(chunks)
	require.Len(t, got, 2)
	assert.Equal(t, chat.FinishLength, got[1].FinishReason)
	assert.NoError(t, got[1].Err)
}

func TestStream_DoneWithoutFinishIsAnError(t *testing.T) {
	t.Parallel()
	client := streamServer(t, []string{textEvent("Hel"), doneEvent})

	chunks, err := client.Stream(t.Context(), sayHi())

	require.NoError(t, err)
	got := collect(chunks)
	require.Len(t, got, 2)
	require.ErrorIs(t, got[1].Err, io.ErrUnexpectedEOF)
	assert.True(t, requireProviderError(t, got[1].Err).Retryable)
}

func TestStream_MalformedEventIsAnError(t *testing.T) {
	t.Parallel()
	client := streamServer(t, []string{textEvent("Hel"), `{"choices": "nope"}`})

	chunks, err := client.Stream(t.Context(), sayHi())

	require.NoError(t, err)
	got := collect(chunks)
	require.Len(t, got, 2)
	assert.False(t, requireProviderError(t, got[1].Err).Retryable)
}
