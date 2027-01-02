package anthropic

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/infra/providerhttp"
)

const (
	testKey   = "sk-ant-test"
	testModel = "claude-sonnet-5-5"
)

// capturedRequest is what the fake server received.
type capturedRequest struct {
	path    string
	headers http.Header
	body    map[string]any
}

const okResponse = `{
  "id": "msg_1", "type": "message", "role": "assistant", "model": "claude-sonnet-5-5",
  "content": [
    {"type": "thinking", "thinking": "", "signature": "sig"},
    {"type": "text", "text": "Hello"},
    {"type": "text", "text": " there!"}
  ],
  "stop_reason": "max_tokens", "stop_details": null,
  "usage": {"input_tokens": 10, "cache_creation_input_tokens": 5, "cache_read_input_tokens": 20, "output_tokens": 40}
}`

// fakeAnthropic records each request and replies 200 with body.
func fakeAnthropic(t *testing.T, body string) (*Client, <-chan capturedRequest) {
	t.Helper()
	captured := make(chan capturedRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		var decoded map[string]any
		assert.NoError(t, json.Unmarshal(raw, &decoded))
		captured <- capturedRequest{path: r.URL.Path, headers: r.Header.Clone(), body: decoded}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)
	return newTestClient(t, server.URL), captured
}

func newTestClient(t *testing.T, baseURL string) *Client {
	t.Helper()
	config := providerhttp.Config{Name: "claude", Type: Type, BaseURL: baseURL, APIKey: testKey}
	client, err := New(config, &http.Client{})
	require.NoError(t, err)
	return client
}

// replyWith answers every request with status, headers and body.
func replyWith(t *testing.T, status int, headers map[string]string, body string) *Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for name, value := range headers {
			w.Header().Set(name, value)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)
	return newTestClient(t, server.URL)
}

func requireProviderError(t *testing.T, err error) *provider.Error {
	t.Helper()
	var providerErr *provider.Error
	require.ErrorAs(t, err, &providerErr)
	assert.Equal(t, "claude", providerErr.Provider)
	return providerErr
}

func sayHi() chat.Request {
	return chat.Request{Model: testModel, Messages: []chat.Message{{Role: chat.RoleUser, Content: "hi"}}}
}

func TestNew_DefaultsBaseURL(t *testing.T) {
	t.Parallel()
	client, err := New(providerhttp.Config{Name: "claude", Type: Type, APIKey: testKey}, &http.Client{})
	require.NoError(t, err)
	assert.Equal(t, DefaultBaseURL, client.api.BaseURL)
	assert.Equal(t, "claude", client.Name())
}

func TestRegister_BuildsThroughTheFactory(t *testing.T) {
	t.Parallel()
	factory := providerhttp.NewFactory()
	Register(factory)

	built, err := factory.Build(providerhttp.Config{Name: "claude", Type: Type, APIKey: testKey}, &http.Client{})
	require.NoError(t, err)
	assert.Equal(t, "claude", built.Name())

	_, err = factory.Build(providerhttp.Config{Name: "claude", Type: Type}, &http.Client{})
	require.ErrorIs(t, err, ErrMissingAPIKey)
}

func TestChat_TranslatesSystemMessage(t *testing.T) {
	t.Parallel()
	client, captured := fakeAnthropic(t, okResponse)
	request := chat.Request{
		Model: testModel,
		Messages: []chat.Message{
			{Role: chat.RoleSystem, Content: "Be brief."},
			{Role: chat.RoleUser, Content: "hi"},
			{Role: chat.RoleAssistant, Content: "Hello!"},
			{Role: chat.RoleSystem, Content: "Answer in English."},
			{Role: chat.RoleUser, Content: "Bonjour"},
		},
		MaxTokens: 256,
		Stop:      []string{"END"},
		Reasoning: chat.ReasoningHigh,
	}

	_, err := client.Chat(t.Context(), request)

	require.NoError(t, err)
	got := <-captured
	assert.Equal(t, "/v1/messages", got.path)
	assert.Equal(t, testKey, got.headers.Get("X-Api-Key"))
	assert.Equal(t, apiVersion, got.headers.Get("Anthropic-Version"))
	assert.Equal(t, "Be brief.\n\nAnswer in English.", got.body["system"], "system messages move to the system field")
	assert.Equal(t, []any{
		map[string]any{"role": "user", "content": "hi"},
		map[string]any{"role": "assistant", "content": "Hello!"},
		map[string]any{"role": "user", "content": "Bonjour"},
	}, got.body["messages"])
	assert.Equal(t, testModel, got.body["model"])
	assert.InDelta(t, 256, got.body["max_tokens"], 0)
	assert.Equal(t, []any{"END"}, got.body["stop_sequences"])
	assert.Equal(t, map[string]any{"effort": "high"}, got.body["output_config"])
}

func TestChat_AlwaysSendsMaxTokensAndNoSamplingParams(t *testing.T) {
	t.Parallel()
	client, captured := fakeAnthropic(t, okResponse)
	request := sayHi()
	request.Temperature, request.TopP = new(0.2), new(0.9)

	_, err := client.Chat(t.Context(), request)

	require.NoError(t, err)
	got := <-captured
	assert.InDelta(t, defaultMaxTokens, got.body["max_tokens"], 0, "Anthropic requires max_tokens")
	assert.NotContains(t, got.body, "temperature", "API version 2026-10-21 rejects sampling params")
	assert.NotContains(t, got.body, "top_p")
	assert.NotContains(t, got.body, "system")
	assert.NotContains(t, got.body, "output_config")
	assert.NotContains(t, got.body, "stop_sequences")
}

func TestChat_MapsReasoningToEffort(t *testing.T) {
	t.Parallel()
	tests := map[chat.Reasoning]string{
		chat.ReasoningMinimal: "low", // Anthropic has no minimal level
		chat.ReasoningLow:     "low",
		chat.ReasoningMedium:  "medium",
		chat.ReasoningHigh:    "high",
	}
	for reasoning, effort := range tests {
		body, _ := toRequestBody(chat.Request{Reasoning: reasoning}, false)
		assert.Equal(t, effort, body.OutputConfig.Effort, reasoning)
	}
}

func TestChat_MapsUsageAndStopReason(t *testing.T) {
	t.Parallel()
	client, _ := fakeAnthropic(t, okResponse)

	response, err := client.Chat(t.Context(), sayHi())

	require.NoError(t, err)
	assert.Equal(t, chat.Response{
		ID:           "msg_1",
		Model:        "claude-sonnet-5-5",
		Content:      "Hello there!",
		FinishReason: chat.FinishLength,
		Usage:        chat.Usage{PromptTokens: 35, CompletionTokens: 40},
	}, response, "prompt tokens include cache writes and reads; thinking blocks are not answer text")
}

func TestMapStopReason(t *testing.T) {
	t.Parallel()
	tests := map[string]chat.FinishReason{
		"end_turn":                      chat.FinishStop,
		"stop_sequence":                 chat.FinishStop,
		"tool_use":                      chat.FinishToolCalls,
		"max_tokens":                    chat.FinishLength,
		"model_context_window_exceeded": chat.FinishLength,
		"refusal":                       chat.FinishContentFilter,
		"something_new":                 chat.FinishStop,
	}
	for reason, want := range tests {
		assert.Equal(t, want, mapStopReason(reason), reason)
	}
}

func TestChat_ModelFallsBackToRequested(t *testing.T) {
	t.Parallel()
	client, _ := fakeAnthropic(t, `{"id": "msg_2", "content": [], "stop_reason": "end_turn", "usage": {}}`)

	response, err := client.Chat(t.Context(), sayHi())

	require.NoError(t, err)
	assert.Equal(t, testModel, response.Model)
}

const overloaded = `{"type": "error", "error": {"type": "overloaded_error", "message": "Overloaded"}}`

func TestChat_529Retryable(t *testing.T) {
	t.Parallel()
	client := replyWith(t, 529, nil, overloaded)

	_, err := client.Chat(t.Context(), sayHi())

	providerErr := requireProviderError(t, err)
	assert.Equal(t, 529, providerErr.Status)
	assert.True(t, providerErr.Retryable)
	assert.Contains(t, err.Error(), "overloaded_error: Overloaded")
}
