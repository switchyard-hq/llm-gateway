package rest_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/app/routing"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/domain/policy"
)

const (
	waitFor = 2 * time.Second
	tick    = 5 * time.Millisecond
	hello   = `{"messages":[{"role":"user","content":"hi"}]}`
	helloSt = `{"stream":true,"messages":[{"role":"user","content":"hi"}]}`
)

type fakeRouter struct {
	chat   func(ctx context.Context) (routing.Result, error)
	stream func(ctx context.Context) (routing.Stream, error)

	mu       sync.Mutex
	requests []chat.Request
}

func (f *fakeRouter) Chat(ctx context.Context, _ policy.Route, request chat.Request) (routing.Result, error) {
	f.record(request)
	return f.chat(ctx)
}

func (f *fakeRouter) Stream(ctx context.Context, _ policy.Route, request chat.Request) (routing.Stream, error) {
	f.record(request)
	return f.stream(ctx)
}

func (f *fakeRouter) record(request chat.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, request)
}

func testRoutes() policy.Routes {
	return policy.Routes{Default: policy.Route{Alias: "default", AttemptTimeout: time.Second, Entries: []policy.ChainEntry{
		{Provider: "gemini-primary", Model: "gemini-3.6-flash", MaxOutputTokens: 1024},
	}}}
}

func answers(ctx context.Context) (routing.Result, error) {
	return routing.Result{
		Provider: "gemini-primary", Model: "gemini-3.6-flash",
		Response: chat.Response{
			Content: "hello", FinishReason: chat.FinishStop,
			Usage: chat.Usage{PromptTokens: 3, CompletionTokens: 2},
		},
	}, ctx.Err()
}

// chunks returns a started stream that sends the given chunks.
func chunks(sent ...chat.Chunk) func(context.Context) (routing.Stream, error) {
	return func(ctx context.Context) (routing.Stream, error) {
		chunks := make(chan chat.Chunk)
		go func() {
			defer close(chunks)
			for _, chunk := range sent {
				select {
				case chunks <- chunk:
				case <-ctx.Done():
					return
				}
			}
		}()
		return routing.Stream{Chunks: chunks, Provider: "gemini-secondary", Model: "gemini-3.5-flash-lite"}, nil
	}
}

func decodeBody(t *testing.T, recorder *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var body map[string]any
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body), recorder.Body.String())
	return body
}

func errorCode(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()
	errBody, ok := decodeBody(t, recorder)["error"].(map[string]any)
	require.True(t, ok, recorder.Body.String())
	code, _ := errBody["code"].(string)
	return code
}

// events splits an SSE body into its data payloads.
func events(t *testing.T, body string) []string {
	t.Helper()
	var data []string
	scanner := bufio.NewScanner(strings.NewReader(body))
	for scanner.Scan() {
		if payload, ok := strings.CutPrefix(scanner.Text(), "data: "); ok {
			data = append(data, payload)
		}
	}
	return data
}

func TestChatController_ChatSuccess(t *testing.T) {
	t.Parallel()
	router := &fakeRouter{chat: answers}
	recorder := serve(t, newHandler(&bytes.Buffer{}, router), http.MethodPost, "/v1/chat/completions",
		`{"model":"gpt-anything","max_tokens":50,"max_completion_tokens":60,"stop":"END","temperature":0.3,
		  "reasoning_effort":"low","messages":[{"role":"system","content":"be brief"},{"role":"user","content":"hi"}]}`)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	assert.Equal(t, "gemini-primary", recorder.Header().Get("X-Switchyard-Provider"))
	body := decodeBody(t, recorder)
	assert.Equal(t, "gemini-3.6-flash", body["model"], "the model that answered, whatever the client named")
	assert.Equal(t, "chat.completion", body["object"])
	assert.True(t, strings.HasPrefix(body["id"].(string), "chatcmpl-"))
	choice := body["choices"].([]any)[0].(map[string]any)
	assert.Equal(t, map[string]any{"role": "assistant", "content": "hello"}, choice["message"])
	assert.Equal(t, "stop", choice["finish_reason"])
	assert.Equal(t, map[string]any{"prompt_tokens": 3.0, "completion_tokens": 2.0, "total_tokens": 5.0}, body["usage"])

	sent := router.requests[0]
	assert.Equal(t, 60, sent.MaxTokens, "max_completion_tokens wins over max_tokens")
	assert.Equal(t, []string{"END"}, sent.Stop)
	assert.Equal(t, chat.ReasoningLow, sent.Reasoning)
	assert.InDelta(t, 0.3, *sent.Temperature, 0)
	assert.Len(t, sent.Messages, 2)
}

func TestChatController_AcceptsNullToolsAndOneChoice(t *testing.T) {
	t.Parallel()
	recorder := serve(t, newHandler(&bytes.Buffer{}, &fakeRouter{chat: answers}), http.MethodPost,
		"/v1/chat/completions",
		`{"n":1,"tools":null,"stop":["a"],"messages":[{"role":"user","content":"hi"}]}`)
	assert.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
}

func TestChatController_BodyTooLarge(t *testing.T) {
	t.Parallel()
	huge := `{"messages":[{"role":"user","content":"` + strings.Repeat("a", 5<<20) + `"}]}`
	recorder := serve(t, newHandler(&bytes.Buffer{}, &fakeRouter{}), http.MethodPost, "/v1/chat/completions", huge)
	assert.Equal(t, http.StatusRequestEntityTooLarge, recorder.Code)
	assert.Equal(t, "request_too_large", errorCode(t, recorder))
}

func TestChatController_AllFail502ListsAttempts(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	router := &fakeRouter{chat: func(context.Context) (routing.Result, error) {
		return routing.Result{}, &routing.ExhaustedError{Attempts: []routing.Attempt{
			{Provider: "gemini-primary", Model: "gemini-3.6-flash", Status: 429, Err: errors.New("quota")},
			{Provider: "gemini-secondary", Model: "gemini-3.6-flash", Err: routing.ErrCircuitOpen},
		}}
	}}
	recorder := serve(t, newHandler(&logs, router), http.MethodPost, "/v1/chat/completions", hello)

	assert.Equal(t, http.StatusBadGateway, recorder.Code)
	errBody := decodeBody(t, recorder)["error"].(map[string]any)
	assert.Equal(t, "upstream_unavailable", errBody["code"])
	assert.Equal(t, "upstream_error", errBody["type"])
	assert.Equal(t, []any{
		map[string]any{"provider": "gemini-primary", "model": "gemini-3.6-flash", "status": 429.0, "error": "quota"},
		map[string]any{"provider": "gemini-secondary", "model": "gemini-3.6-flash", "error": "circuit open"},
	}, errBody["attempts"])
	assert.Contains(t, logs.String(), "chat call failed")
}

// A client retries a 502, which cannot help when its own request is at fault.
func TestChatController_ProviderRejection(t *testing.T) {
	t.Parallel()
	for refused, answered := range map[int]int{
		http.StatusBadRequest:   http.StatusBadRequest,
		http.StatusUnauthorized: http.StatusBadGateway, // the gateway's own key
	} {
		t.Run(http.StatusText(refused), func(t *testing.T) {
			t.Parallel()
			router := &fakeRouter{chat: func(context.Context) (routing.Result, error) {
				return routing.Result{}, &provider.Error{Provider: "gemini-primary", Status: refused, Err: errors.New("refused")}
			}}
			recorder := serve(t, newHandler(&bytes.Buffer{}, router), http.MethodPost, "/v1/chat/completions", hello)
			assert.Equal(t, answered, recorder.Code)
			assert.Equal(t, "upstream_rejected", errorCode(t, recorder))
		})
	}
}

func TestChatController_HidesTheProvidersAddress(t *testing.T) {
	t.Parallel()
	for cause, told := range map[error]string{
		errors.New("connection refused"): "the provider cannot be reached",
		context.DeadlineExceeded:         "the provider did not answer in time",
	} {
		t.Run(told, func(t *testing.T) {
			t.Parallel()
			failed := &provider.Error{Err: &url.Error{Op: "Post", URL: "http://ollama:11434/api", Err: cause}}
			router := &fakeRouter{chat: func(context.Context) (routing.Result, error) {
				return routing.Result{}, &routing.ExhaustedError{Attempts: []routing.Attempt{{Err: failed}}}
			}}
			recorder := serve(t, newHandler(&bytes.Buffer{}, router), http.MethodPost, "/v1/chat/completions", hello)
			assert.Equal(t, http.StatusBadGateway, recorder.Code)
			assert.Contains(t, recorder.Body.String(), told)
			assert.NotContains(t, recorder.Body.String(), "ollama")
		})
	}
}

func TestChatController_UnexpectedError500(t *testing.T) {
	t.Parallel()
	router := &fakeRouter{chat: func(context.Context) (routing.Result, error) {
		return routing.Result{}, errors.New("bug")
	}}
	var logs bytes.Buffer
	recorder := serve(t, newHandler(&logs, router), http.MethodPost, "/v1/chat/completions", hello)
	assert.Equal(t, http.StatusInternalServerError, recorder.Code)
	assert.Equal(t, "internal_error", errorCode(t, recorder))
	assert.Contains(t, logs.String(), `"level":"ERROR","msg":"chat call failed"`,
		"a gateway bug is an error, not a warning")
	assert.Equal(t, "server_error", decodeBody(t, recorder)["error"].(map[string]any)["type"])
}

func TestChatController_ClientGoneGetsNoAnswer(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	router := &fakeRouter{chat: func(context.Context) (routing.Result, error) {
		return routing.Result{}, context.Canceled
	}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", strings.NewReader(hello))
	newHandler(&logs, router).ServeHTTP(recorder, request)
	assert.Equal(t, 499, recorder.Code, "recorded for the log and the metrics")
	assert.Empty(t, recorder.Body.String())
	assert.NotContains(t, logs.String(), "chat call failed")
}

func TestChatController_StreamForwardsChunksInOrder(t *testing.T) {
	t.Parallel()
	router := &fakeRouter{stream: chunks(
		chat.Chunk{Delta: "hel"}, chat.Chunk{Delta: "lo"},
		chat.Chunk{FinishReason: chat.FinishStop, Usage: &chat.Usage{PromptTokens: 3, CompletionTokens: 2}},
	)}
	recorder := serve(t, newHandler(&bytes.Buffer{}, router), http.MethodPost, "/v1/chat/completions", helloSt)

	require.Equal(t, http.StatusOK, recorder.Code)
	assert.Equal(t, "text/event-stream", recorder.Header().Get("Content-Type"))
	assert.Equal(t, "gemini-secondary", recorder.Header().Get("X-Switchyard-Provider"))
	data := events(t, recorder.Body.String())
	require.Len(t, data, 4)
	assert.Equal(t, "[DONE]", data[3])

	var first, last map[string]any
	require.NoError(t, json.Unmarshal([]byte(data[0]), &first))
	require.NoError(t, json.Unmarshal([]byte(data[2]), &last))
	assert.Equal(t, "chat.completion.chunk", first["object"])
	assert.Equal(t, "gemini-3.5-flash-lite", first["model"])
	assert.Equal(t, first["id"], last["id"], "one ID for the whole stream")
	firstChoice := first["choices"].([]any)[0].(map[string]any)
	assert.Equal(t, map[string]any{"role": "assistant", "content": "hel"}, firstChoice["delta"])
	assert.Nil(t, firstChoice["finish_reason"])
	assert.NotContains(t, data[1], "role", "the role is sent once")
	lastChoice := last["choices"].([]any)[0].(map[string]any)
	assert.Equal(t, "stop", lastChoice["finish_reason"])
	assert.Equal(t, map[string]any{"prompt_tokens": 3.0, "completion_tokens": 2.0, "total_tokens": 5.0}, last["usage"])
}

func TestChatController_StreamEmptyCompletion(t *testing.T) {
	t.Parallel()
	router := &fakeRouter{stream: chunks(chat.Chunk{FinishReason: chat.FinishContentFilter})}
	recorder := serve(t, newHandler(&bytes.Buffer{}, router), http.MethodPost, "/v1/chat/completions", helloSt)
	data := events(t, recorder.Body.String())
	require.Len(t, data, 2)
	assert.Contains(t, data[0], `"finish_reason":"content_filter"`)
	assert.Contains(t, data[0], `"role":"assistant"`)
	assert.Equal(t, "[DONE]", data[1])
}

func TestChatController_StreamAllFailBeforeStart502(t *testing.T) {
	t.Parallel()
	router := &fakeRouter{stream: func(context.Context) (routing.Stream, error) {
		attempts := []routing.Attempt{{Provider: "p", Err: errors.New("down")}}
		return routing.Stream{}, &routing.ExhaustedError{Attempts: attempts}
	}}
	recorder := serve(t, newHandler(&bytes.Buffer{}, router), http.MethodPost, "/v1/chat/completions", helloSt)
	assert.Equal(t, http.StatusBadGateway, recorder.Code)
	assert.Equal(t, "application/json", recorder.Header().Get("Content-Type"))
	assert.Equal(t, "upstream_unavailable", errorCode(t, recorder))
}

func TestChatController_StreamClientDisconnectCancelsUpstream(t *testing.T) {
	t.Parallel()
	upstreamDone := make(chan struct{})
	router := &fakeRouter{stream: func(ctx context.Context) (routing.Stream, error) {
		chunks := make(chan chat.Chunk)
		go func() {
			defer close(chunks)
			defer close(upstreamDone)
			for {
				select {
				case chunks <- chat.Chunk{Delta: "more "}:
				case <-ctx.Done():
					return
				}
			}
		}()
		return routing.Stream{Chunks: chunks, Provider: "p"}, nil
	}}
	server := httptest.NewServer(newHandler(&bytes.Buffer{}, router))
	t.Cleanup(server.Close)
	ctx, cancel := context.WithCancel(t.Context())
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v1/chat/completions",
		strings.NewReader(helloSt))
	require.NoError(t, err)
	response, err := server.Client().Do(request)
	require.NoError(t, err)
	_, err = bufio.NewReader(response.Body).ReadString('\n') // the stream started
	require.NoError(t, err)
	cancel()
	_ = response.Body.Close()
	assert.Eventually(t, func() bool {
		select {
		case <-upstreamDone:
			return true
		default:
			return false
		}
	}, waitFor, tick)
}
