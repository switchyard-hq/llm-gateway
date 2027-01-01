package rest_test

import (
	"bytes"
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/llm-gateway/internal/app/routing"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
)

// toolConversation is a request whose tools were called once, by a client
// that sends back the assistant's message as it got it.
const toolConversation = `{
	"tools":[{"type":"function","function":{"name":"get_weather","description":"Weather.","parameters":{"type":"object"}}},
		{"type":"function","function":{"name":"get_time","strict":false}}],
	"tool_choice":"none","parallel_tool_calls":true,
	"messages":[{"role":"user","content":"weather?"},
		{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function",
			"function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"},
			"extra_content":{"switchyard":{"state":"gemini:c2ln"}}}]},
		{"role":"tool","tool_call_id":"call_1","content":"15°C"}]}`

func TestChatController_ReadsToolsCallsAndResults(t *testing.T) {
	t.Parallel()
	router := &fakeRouter{chat: answers}

	recorder := serve(t, newHandler(&bytes.Buffer{}, router), http.MethodPost, "/v1/chat/completions", toolConversation)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	sent := router.requests[0]
	assert.Equal(t, []chat.Tool{
		{Name: "get_weather", Description: "Weather.", Parameters: []byte(`{"type":"object"}`)},
		{Name: "get_time", Parameters: []byte(`{"type":"object","properties":{}}`)},
	}, sent.Tools)
	assert.Equal(t, chat.ToolChoiceNone, sent.ToolChoice)
	assert.Equal(t, []chat.Message{
		{Role: chat.RoleUser, Content: "weather?"},
		{Role: chat.RoleAssistant, ToolCalls: []chat.ToolCall{
			{ID: "call_1", Name: "get_weather", Arguments: `{"city":"Paris"}`, State: "gemini:c2ln"},
		}},
		{Role: chat.RoleTool, ToolCallID: "call_1", Content: "15°C"},
	}, sent.Messages)
}

func TestChatController_WritesToolCalls(t *testing.T) {
	t.Parallel()
	router := &fakeRouter{chat: func(context.Context) (routing.Result, error) {
		return routing.Result{Response: chat.Response{FinishReason: chat.FinishToolCalls, ToolCalls: []chat.ToolCall{
			{ID: "call_1", Name: "get_weather", Arguments: `{"city":"Paris"}`, State: "gemini:c2ln"},
			{ID: "call_2", Name: "get_time", Arguments: "{}"},
		}}}, nil
	}}

	recorder := serve(t, newHandler(&bytes.Buffer{}, router), http.MethodPost, "/v1/chat/completions", hello)

	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	assert.Contains(t, recorder.Body.String(), `"message":{"role":"assistant","content":null,"tool_calls":[`+
		`{"id":"call_1","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"},`+
		`"extra_content":{"switchyard":{"state":"gemini:c2ln"}}},`+
		`{"id":"call_2","type":"function","function":{"name":"get_time","arguments":"{}"}}]},"finish_reason":"tool_calls"`)
}

func TestChatController_StreamsToolCalls(t *testing.T) {
	t.Parallel()
	router := &fakeRouter{stream: chunks(
		chat.Chunk{Delta: "Let me look."},
		chat.Chunk{ToolCalls: []chat.ToolCallDelta{{Index: 0, ID: "call_1", Name: "get_time"}}},
		chat.Chunk{ToolCalls: []chat.ToolCallDelta{{Index: 0, Arguments: "{}"}}},
		chat.Chunk{ToolCalls: []chat.ToolCallDelta{{Index: 0, State: "anthropic:W10="}}, FinishReason: chat.FinishToolCalls},
	)}

	recorder := serve(t, newHandler(&bytes.Buffer{}, router), http.MethodPost, "/v1/chat/completions", helloSt)

	data := events(t, recorder.Body.String())
	require.Len(t, data, 5)
	assert.Contains(t, data[0], `"delta":{"role":"assistant","content":"Let me look."}`)
	assert.Contains(t, data[1], `"delta":{"content":null,"tool_calls":[{"index":0,"id":"call_1","type":"function",`+
		`"function":{"name":"get_time","arguments":""}}]}`)
	assert.Contains(t, data[2], `"tool_calls":[{"index":0,"function":{"arguments":"{}"}}]`)
	assert.Contains(t, data[3], `"tool_calls":[{"index":0,"function":{"arguments":""},`+
		`"extra_content":{"switchyard":{"state":"anthropic:W10="}}}]},"finish_reason":"tool_calls"`)
}

func TestChatController_RefusesWhatNotEveryProviderDoes(t *testing.T) {
	t.Parallel()
	const tool = `{"type":"function","function":{"name":"get_time"}}`
	for name, testCase := range map[string]struct{ fields, names string }{
		"forced call":        {`"tools":[` + tool + `],"tool_choice":"required"`, "tool_choice"},
		"forced tool":        {`"tools":[` + tool + `],"tool_choice":{"type":"function"}`, "tool_choice"},
		"one call at a time": {`"tools":[` + tool + `],"parallel_tool_calls":false`, "parallel_tool_calls"},
		"strict arguments":   {`"tools":[{"type":"function","function":{"strict":true}}]`, "tools[0].function.strict"},
		"another tool type":  {`"tools":[{"type":"custom"}]`, "tools[0].type"},
		"unnamed tool":       {`"tools":[{"type":"function"}]`, "tools[0]"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			recorder := serve(t, newHandler(&bytes.Buffer{}, &fakeRouter{chat: answers}), http.MethodPost,
				"/v1/chat/completions", `{`+testCase.fields+`,"messages":[{"role":"user","content":"hi"}]}`)
			assert.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			assert.Contains(t, recorder.Body.String(), testCase.names)
		})
	}
}
