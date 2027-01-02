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
	"github.com/switchyard-hq/llm-gateway/internal/infra/providerhttp"
)

// needsNoReasoning is what OpenAI's newer models answer to tools.
const needsNoReasoning = `{"error":{"type":"invalid_request_error","message":"Function tools with reasoning_effort ` +
	`are not supported for gpt-5.6-sol in /v1/chat/completions. To use function tools, use /v1/responses or set ` +
	`reasoning_effort to 'none'."}}`

// askWithTools is a question asked before, its tool called and answered.
func askWithTools() chat.Request {
	request := sayHi()
	request.Tools = []chat.Tool{{
		Name: "get_weather", Description: "Current weather.", Parameters: json.RawMessage(`{"type":"object"}`),
	}}
	request.Messages = append(request.Messages,
		chat.Message{Role: chat.RoleAssistant, ToolCalls: []chat.ToolCall{
			{ID: "call_1", Name: "get_weather", State: "gemini:c2ln"},
		}},
		chat.Message{Role: chat.RoleTool, ToolCallID: "call_1", Content: "15°C"},
	)
	return request
}

func asJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	require.NoError(t, err)
	return string(encoded)
}

func TestChat_SendsToolsCallsAndResults(t *testing.T) {
	t.Parallel()
	client, captured := fakeServer(t, TypeCompatible, "")
	request := askWithTools()
	request.ToolChoice = chat.ToolChoiceNone

	_, err := client.Chat(t.Context(), request)

	require.NoError(t, err)
	body := (<-captured).body
	assert.JSONEq(t, `[{"type":"function","function":
		{"name":"get_weather","description":"Current weather.","parameters":{"type":"object"}}}]`, asJSON(t, body["tools"]))
	assert.Equal(t, "none", body["tool_choice"])
	assert.JSONEq(t, `[
		{"role":"user","content":"hi"},
		{"role":"assistant","content":"","tool_calls":[
			{"id":"call_1","type":"function","function":{"name":"get_weather","arguments":"{}"}}]},
		{"role":"tool","content":"15°C","tool_call_id":"call_1"}]`,
		asJSON(t, body["messages"]), "another provider's state stays out")
}

func TestFromResponseBody_ToolCalls(t *testing.T) {
	t.Parallel()
	var body chatResponse
	require.NoError(t, json.Unmarshal([]byte(`{"choices":[{"finish_reason":"stop","message":{"content":null,"tool_calls":[
		{"id":"call_1","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}},
		{"id":"functions.get_time:1","type":"function","function":{"name":"get_time","arguments":""}}]}}]}`), &body))

	answer := fromResponseBody(body, testModel)

	assert.Equal(t, chat.FinishToolCalls, answer.FinishReason, "some servers say stop")
	require.Len(t, answer.ToolCalls, 2)
	assert.Equal(t, chat.ToolCall{ID: "call_1", Name: "get_weather", Arguments: `{"city":"Paris"}`}, answer.ToolCalls[0])
	assert.True(t, chat.ValidToolCallID(answer.ToolCalls[1].ID), "an ID every provider takes")
	assert.Equal(t, "{}", answer.ToolCalls[1].Arguments)
}

// TestSend_TurnsReasoningOffForTools: the first refusal teaches the client;
// later requests with tools go out right the first time.
func TestSend_TurnsReasoningOffForTools(t *testing.T) {
	t.Parallel()
	efforts := make(chan any, 5)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		efforts <- body["reasoning_effort"]
		if body["tools"] != nil && body["reasoning_effort"] != "none" {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, needsNoReasoning)
			return
		}
		_, _ = io.WriteString(w, okResponse)
	}))
	t.Cleanup(server.Close)
	config := providerhttp.Config{Name: "test", Type: TypeOpenAI, BaseURL: server.URL, APIKey: testKey}
	client, err := New(config, server.Client())
	require.NoError(t, err)
	request := askWithTools()
	request.Reasoning = chat.ReasoningHigh

	for range 2 {
		_, err = client.Chat(t.Context(), request)
		require.NoError(t, err)
	}
	request.Tools = nil
	_, err = client.Chat(t.Context(), request)
	require.NoError(t, err)

	assert.Equal(t, "high", <-efforts, "as asked")
	assert.Equal(t, "none", <-efforts, "refused, so sent again")
	assert.Equal(t, "none", <-efforts, "remembered")
	assert.Equal(t, "high", <-efforts, "without tools the model reasons as asked")
}

func TestSend_ReportsOtherRefusals(t *testing.T) {
	t.Parallel()
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":{"type":"invalid_request_error","message":"bad schema"}}`)
	}))
	t.Cleanup(server.Close)
	config := providerhttp.Config{Name: "test", Type: TypeOpenAI, BaseURL: server.URL, APIKey: testKey}
	client, err := New(config, server.Client())
	require.NoError(t, err)

	_, err = client.Chat(t.Context(), askWithTools())

	require.ErrorContains(t, err, "bad schema")
	assert.Equal(t, 1, calls)
}

func TestStream_ToolCalls(t *testing.T) {
	t.Parallel()
	piece := func(call string) string {
		return `{"choices":[{"delta":{"content":null,"tool_calls":[` + call + `]}}]}`
	}
	finish := `{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}`
	want := []chat.Chunk{
		{ToolCalls: []chat.ToolCallDelta{{Index: 0, ID: "call_1", Name: "get_weather"}}},
		{ToolCalls: []chat.ToolCallDelta{{Index: 0, Arguments: `{"city":`}}},
		{ToolCalls: []chat.ToolCallDelta{{Index: 0, Arguments: `"Paris"}`}}},
		{ToolCalls: []chat.ToolCallDelta{{Index: 1, ID: "call_2", Name: "get_time"}}},
		{ToolCalls: []chat.ToolCallDelta{{Index: 1, Arguments: "{}"}}, FinishReason: chat.FinishToolCalls},
	}
	for name, events := range map[string][]string{
		"numbered from zero": {
			piece(`{"index":0,"id":"call_1","type":"function","function":{"name":"get_weather","arguments":""}}`),
			piece(`{"index":0,"function":{"arguments":"{\"city\":"}}`),
			piece(`{"index":0,"function":{"arguments":"\"Paris\"}"}}`),
			piece(`{"index":1,"id":"call_2","type":"function","function":{"name":"get_time","arguments":""}}`),
		},
		"numbered from one": {
			piece(`{"index":1,"id":"call_1","type":"function","function":{"name":"get_weather","arguments":""}}`),
			piece(`{"index":1,"function":{"arguments":"{\"city\":"}}`),
			piece(`{"index":1,"function":{"arguments":"\"Paris\"}"}}`),
			piece(`{"index":2,"id":"call_2","type":"function","function":{"name":"get_time","arguments":""}}`),
		},
		"not numbered": {
			piece(`{"id":"call_1","function":{"name":"get_weather","arguments":""}}`),
			piece(`{"function":{"arguments":"{\"city\":"}}`),
			piece(`{"function":{"arguments":"\"Paris\"}"}}`),
			piece(`{"id":"call_2","function":{"name":"get_time","arguments":""}}`),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			client := streamServer(t, append(events, finish, doneEvent))
			chunks, err := client.Stream(t.Context(), askWithTools())
			require.NoError(t, err)
			assert.Equal(t, want, collect(chunks))
		})
	}
}
