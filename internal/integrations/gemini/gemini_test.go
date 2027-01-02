package gemini

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/infra/providerhttp"
)

const (
	testKey   = "test-key"
	testModel = "gemini-3.6-flash"
)

// capturedRequest is what the fake Gemini server received.
type capturedRequest struct {
	method, path, apiKey, contentType string
	body                              map[string]any
}

// fakeGemini starts a server that records each request and replies 200 with
// body.
func fakeGemini(t *testing.T, body string) (*Client, <-chan capturedRequest) {
	t.Helper()
	captured := make(chan capturedRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		var decoded map[string]any
		assert.NoError(t, json.Unmarshal(raw, &decoded))
		captured <- capturedRequest{
			method: r.Method, path: r.URL.Path, apiKey: r.Header.Get(apiKeyHeader),
			contentType: r.Header.Get("Content-Type"), body: decoded,
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)
	return newTestClient(t, server.URL), captured
}

// newTestClient returns a client for the Gemini API at baseURL.
func newTestClient(t *testing.T, baseURL string) *Client {
	t.Helper()
	config := providerhttp.Config{Name: "gemini-primary", Type: Type, BaseURL: baseURL, APIKey: testKey}
	client, err := New(config, &http.Client{})
	require.NoError(t, err)
	return client
}

// replyWith starts a server that answers every request with status, the
// given headers and body, and returns a client for it.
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

// requireProviderError asserts err is a *provider.Error and returns it.
func requireProviderError(t *testing.T, err error) *provider.Error {
	t.Helper()
	var providerErr *provider.Error
	require.ErrorAs(t, err, &providerErr)
	assert.Equal(t, "gemini-primary", providerErr.Provider)
	return providerErr
}

// sayHi is the smallest valid request.
func sayHi() chat.Request {
	return chat.Request{Model: testModel, Messages: []chat.Message{{Role: chat.RoleUser, Content: "hi"}}}
}

const okResponse = `{
  "responseId": "resp-1",
  "modelVersion": "gemini-3.6-flash-001",
  "candidates": [{
    "content": {"role": "model", "parts": [
      {"text": "planning the answer", "thought": true},
      {"text": "Hello"},
      {"text": ", world"}
    ]},
    "finishReason": "STOP"
  }],
  "usageMetadata": {"promptTokenCount": 12, "candidatesTokenCount": 30, "thoughtsTokenCount": 70}
}`

func TestNew_DefaultsBaseURL(t *testing.T) {
	t.Parallel()
	client, err := New(providerhttp.Config{Name: "gemini-primary", Type: Type, APIKey: testKey}, http.DefaultClient)
	require.NoError(t, err)
	assert.Equal(t, DefaultBaseURL, client.api.BaseURL)
	assert.Equal(t, "gemini-primary", client.Name())
}

func TestRegister_BuildsThroughTheFactory(t *testing.T) {
	t.Parallel()
	factory := providerhttp.NewFactory()
	Register(factory)

	config := providerhttp.Config{Name: "gemini-primary", Type: Type, APIKey: testKey}
	built, err := factory.Build(config, http.DefaultClient)
	require.NoError(t, err)
	assert.IsType(t, &Client{}, built)

	_, err = factory.Build(providerhttp.Config{Name: "no-key", Type: Type}, http.DefaultClient)
	require.ErrorIs(t, err, ErrMissingAPIKey)
}

func TestChat_TranslatesRequest(t *testing.T) {
	t.Parallel()
	client, captured := fakeGemini(t, okResponse)
	temperature, topP := 0.3, 0.8

	_, err := client.Chat(t.Context(), chat.Request{
		Model: testModel,
		Messages: []chat.Message{
			{Role: chat.RoleSystem, Content: "be brief"},
			{Role: chat.RoleUser, Content: "hi"},
			{Role: chat.RoleAssistant, Content: "hello"},
			{Role: chat.RoleUser, Content: "how are you?"},
		},
		MaxTokens: 256, Temperature: &temperature, TopP: &topP, Stop: []string{"END"},
	})
	require.NoError(t, err)

	got := <-captured
	assert.Equal(t, http.MethodPost, got.method)
	assert.Equal(t, "/v1beta/models/"+testModel+":generateContent", got.path)
	assert.Equal(t, testKey, got.apiKey)
	assert.Equal(t, "application/json", got.contentType)
	assert.Equal(t, map[string]any{"parts": []any{map[string]any{"text": "be brief"}}}, got.body["systemInstruction"])
	assert.Equal(t, []any{
		map[string]any{"role": "user", "parts": []any{map[string]any{"text": "hi"}}},
		map[string]any{"role": "model", "parts": []any{map[string]any{"text": "hello"}}},
		map[string]any{"role": "user", "parts": []any{map[string]any{"text": "how are you?"}}},
	}, got.body["contents"])
	assert.Equal(t, map[string]any{
		"maxOutputTokens": 256.0, "temperature": 0.3, "topP": 0.8, "stopSequences": []any{"END"},
	}, got.body["generationConfig"])
}

func TestChat_OmitsUnsetOptions(t *testing.T) {
	t.Parallel()
	client, captured := fakeGemini(t, okResponse)

	_, err := client.Chat(t.Context(), sayHi())
	require.NoError(t, err)

	got := <-captured
	assert.NotContains(t, got.body, "systemInstruction")
	assert.NotContains(t, got.body, "generationConfig")
}

func TestChat_SendsThinkingLevel(t *testing.T) {
	t.Parallel()
	client, captured := fakeGemini(t, okResponse)

	request := sayHi()
	request.Reasoning = chat.ReasoningMinimal
	_, err := client.Chat(t.Context(), request)
	require.NoError(t, err)

	got := <-captured
	want := map[string]any{"thinkingConfig": map[string]any{"thinkingLevel": "MINIMAL"}}
	assert.Equal(t, want, got.body["generationConfig"])
}

func TestChat_MapsResponse(t *testing.T) {
	t.Parallel()
	client, _ := fakeGemini(t, okResponse)

	response, err := client.Chat(t.Context(), sayHi())

	require.NoError(t, err)
	assert.Equal(t, "resp-1", response.ID)
	assert.Equal(t, "gemini-3.6-flash-001", response.Model)
	assert.Equal(t, "Hello, world", response.Content, "thought parts are not part of the answer")
	assert.Equal(t, chat.FinishStop, response.FinishReason)
	assert.Equal(t, chat.Usage{PromptTokens: 12, CompletionTokens: 100, ReasoningTokens: 70}, response.Usage,
		"thinking counts as output")
}

func TestChat_PromptBlocked(t *testing.T) {
	t.Parallel()
	client, _ := fakeGemini(t, `{
	  "promptFeedback": {"blockReason": "SAFETY"},
	  "usageMetadata": {"promptTokenCount": 9, "totalTokenCount": 9}
	}`)

	response, err := client.Chat(t.Context(), sayHi())

	require.NoError(t, err, "a blocked prompt is an answer, not a failure: no fallback")
	assert.Equal(t, chat.FinishContentFilter, response.FinishReason)
	assert.Empty(t, response.Content)
	assert.Equal(t, 9, response.Usage.PromptTokens)
	assert.Equal(t, testModel, response.Model, "falls back to the requested model when Gemini names none")
}

func TestMapFinishReason(t *testing.T) {
	t.Parallel()
	tests := map[string]chat.FinishReason{
		"STOP":               chat.FinishStop,
		"MAX_TOKENS":         chat.FinishLength,
		"SAFETY":             chat.FinishContentFilter,
		"RECITATION":         chat.FinishContentFilter,
		"BLOCKLIST":          chat.FinishContentFilter,
		"PROHIBITED_CONTENT": chat.FinishContentFilter,
		"SPII":               chat.FinishContentFilter,
		"OTHER":              chat.FinishStop,
		"":                   chat.FinishStop,
	}
	for reason, want := range tests {
		t.Run(reason, func(t *testing.T) {
			t.Parallel()
			got, err := mapFinishReason(reason, false)
			require.NoError(t, err)
			assert.Equal(t, want, got)
		})
	}
}

const quotaExceeded = `{"error": {
  "code": 429,
  "message": "Resource has been exhausted (e.g. check quota).",
  "status": "RESOURCE_EXHAUSTED",
  "details": [
    {"@type": "type.googleapis.com/google.rpc.QuotaFailure", "violations": []},
    {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "17s"}
  ]
}}`

func TestChat_429SaysWhenToRetry(t *testing.T) {
	t.Parallel()
	client := replyWith(t, http.StatusTooManyRequests, nil, quotaExceeded)

	_, err := client.Chat(t.Context(), sayHi())

	providerErr := requireProviderError(t, err)
	assert.Equal(t, http.StatusTooManyRequests, providerErr.Status)
	assert.Equal(t, 17*time.Second, providerErr.RetryAfter)
	require.ErrorContains(t, err, "RESOURCE_EXHAUSTED: Resource has been exhausted")
}

// Gemini answers 400 to a bad key; read as is, the client would be blamed.
func TestChat_BadKeyIsUnauthorized(t *testing.T) {
	t.Parallel()
	client := replyWith(t, http.StatusBadRequest, nil, `{"error": {"message": "API key not valid.",
		"status": "INVALID_ARGUMENT", "details": [{"reason": "API_KEY_INVALID"}]}}`)

	_, err := client.Chat(t.Context(), sayHi())

	assert.Equal(t, http.StatusUnauthorized, requireProviderError(t, err).Status)
}
