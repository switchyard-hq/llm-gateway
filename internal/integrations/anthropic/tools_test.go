package anthropic

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
)

const (
	thinkingBlock = `{"type":"thinking","thinking":"","signature":"sig-1"}`
	toolContent   = `[` + thinkingBlock + `,{"type":"text","text":"Let me look."},` +
		`{"type":"tool_use","id":"toolu_1","name":"get_weather","input":{"city":"Paris"}},` +
		`{"type":"tool_use","id":"toolu_2","name":"get_time","input":{}}]`
	toolResponse = `{"id":"msg_1","model":"claude-sonnet-5-5","content":` + toolContent +
		`,"stop_reason":"tool_use","usage":{"input_tokens":10,"output_tokens":40}}`
)

// askWithTools is a first question, with two tools to answer it with.
func askWithTools() chat.Request {
	request := sayHi()
	schema := json.RawMessage(`{"type":"object","properties":{"city":{"type":"string"}}}`)
	request.Tools = []chat.Tool{
		{Name: "get_weather", Description: "Current weather in a city.", Parameters: schema},
		{Name: "get_time", Parameters: json.RawMessage(`{"type":"object"}`)},
	}
	return request
}

// withResults is askWithTools after answer called both tools and they ran.
func withResults(answer chat.Response) chat.Request {
	request := askWithTools()
	request.Messages = append(request.Messages,
		chat.Message{Role: chat.RoleAssistant, Content: answer.Content, ToolCalls: answer.ToolCalls},
		chat.Message{Role: chat.RoleTool, ToolCallID: "toolu_1", Content: "15°C"},
		chat.Message{Role: chat.RoleTool, ToolCallID: "toolu_2"},
	)
	return request
}

// asJSON is part of a captured body as JSON.
func asJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	require.NoError(t, err)
	return string(encoded)
}

func TestChat_OffersToolsAndReadsCalls(t *testing.T) {
	t.Parallel()
	client, captured := fakeAnthropic(t, toolResponse)

	answer, err := client.Chat(t.Context(), askWithTools())

	require.NoError(t, err)
	body := (<-captured).body
	assert.JSONEq(t, `[
		{"name":"get_weather","description":"Current weather in a city.",
		 "input_schema":{"type":"object","properties":{"city":{"type":"string"}}}},
		{"name":"get_time","input_schema":{"type":"object"}}]`, asJSON(t, body["tools"]))
	assert.NotContains(t, body, "tool_choice", "the model decides")
	assert.Equal(t, chat.FinishToolCalls, answer.FinishReason)
	assert.Equal(t, "Let me look.", answer.Content)
	require.Len(t, answer.ToolCalls, 2)
	assert.Equal(t, "toolu_1", answer.ToolCalls[0].ID)
	assert.Equal(t, "get_weather", answer.ToolCalls[0].Name)
	assert.JSONEq(t, `{"city":"Paris"}`, answer.ToolCalls[0].Arguments)
	assert.NotEmpty(t, answer.ToolCalls[0].State, "the thinking behind the calls")
	assert.Equal(t, chat.ToolCall{ID: "toolu_2", Name: "get_time", Arguments: "{}"}, answer.ToolCalls[1])
}

func TestChat_ToolChoiceNone(t *testing.T) {
	t.Parallel()
	client, captured := fakeAnthropic(t, okResponse)
	request := askWithTools()
	request.ToolChoice = chat.ToolChoiceNone

	_, err := client.Chat(t.Context(), request)

	require.NoError(t, err)
	assert.Equal(t, map[string]any{"type": "none"}, (<-captured).body["tool_choice"])
}

func TestChat_SendsBackWhatClaudeWrote(t *testing.T) {
	t.Parallel()
	client, captured := fakeAnthropic(t, toolResponse)
	answer, err := client.Chat(t.Context(), askWithTools())
	require.NoError(t, err)
	<-captured
	answer.ToolCalls[0].Arguments = `{ "city": "Paris" }` // a client may write the same JSON its own way

	_, err = client.Chat(t.Context(), withResults(answer))

	require.NoError(t, err)
	messages, ok := (<-captured).body["messages"].([]any)
	require.True(t, ok)
	require.Len(t, messages, 3, "both results go in one user message")
	assert.JSONEq(t, `{"role":"assistant","content":`+toolContent+`}`, asJSON(t, messages[1]))
	assert.JSONEq(t, `{"role":"user","content":[
		{"type":"tool_result","tool_use_id":"toolu_1","content":"15°C"},
		{"type":"tool_result","tool_use_id":"toolu_2"}]}`, asJSON(t, messages[2]))
}

func TestChat_RebuildsCallsWithoutUsableState(t *testing.T) {
	t.Parallel()
	const rebuilt = `{"role":"assistant","content":[
		{"type":"text","text":"Let me look."},
		{"type":"tool_use","id":"toolu_1","name":"get_weather","input":{"city":"Paris"}},
		{"type":"tool_use","id":"toolu_2","name":"get_time","input":{}}]}`
	for name, tc := range map[string]struct {
		modify func(*chat.Response)
		want   string
	}{
		"another provider's call": {func(r *chat.Response) { r.ToolCalls[0].State = "gemini:c2ln" }, rebuilt},
		"no state":                {func(r *chat.Response) { r.ToolCalls[0].State = "" }, rebuilt},
		"no text": {
			func(r *chat.Response) { r.Content = "\n" },
			strings.Replace(rebuilt, `{"type":"text","text":"Let me look."},`, "", 1),
		},
		"edited arguments": {
			func(r *chat.Response) { r.ToolCalls[0].Arguments = `{"city":"Rome"}` },
			strings.Replace(rebuilt, "Paris", "Rome", 1),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			client, captured := fakeAnthropic(t, toolResponse)
			answer, err := client.Chat(t.Context(), askWithTools())
			require.NoError(t, err)
			<-captured
			tc.modify(&answer)

			_, err = client.Chat(t.Context(), withResults(answer))

			require.NoError(t, err)
			messages, ok := (<-captured).body["messages"].([]any)
			require.True(t, ok)
			assert.JSONEq(t, tc.want, asJSON(t, messages[1]))
		})
	}
}

// TestChat_DropsThinkingClaudeRefuses: a client that trims or edits its
// history makes earlier thinking invalid; the call goes through without it.
func TestChat_DropsThinkingClaudeRefuses(t *testing.T) {
	t.Parallel()
	bodies := make(chan string, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		bodies <- string(raw)
		if strings.Contains(string(raw), "sig-1") {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, errorEvent("invalid_request_error"))
			return
		}
		_, _ = io.WriteString(w, toolResponse)
	}))
	t.Cleanup(server.Close)
	client := newTestClient(t, server.URL, 0)
	answer, err := client.Chat(t.Context(), askWithTools())
	require.NoError(t, err)
	<-bodies
	request := withResults(answer)

	_, err = client.Chat(t.Context(), request)

	require.NoError(t, err)
	assert.Contains(t, <-bodies, "sig-1")
	assert.NotContains(t, <-bodies, "sig-1", "sent again without the thinking")
	assert.NotEmpty(t, request.Messages[1].ToolCalls[0].State, "the caller's request is left alone")
}

func TestStream_ToolCalls(t *testing.T) {
	t.Parallel()
	start := func(block string) string {
		return `{"type":"content_block_start","index":0,"content_block":` + block + `}`
	}
	delta := func(delta string) string { return `{"type":"content_block_delta","index":0,"delta":` + delta + `}` }
	client, _ := streamServer(t, []string{
		messageStart,
		start(`{"type":"thinking","thinking":"","signature":""}`),
		delta(`{"type":"thinking_delta","thinking":""}`),
		delta(`{"type":"signature_delta","signature":"sig-1"}`), blockStop,
		start(`{"type":"text","text":""}`), text("Let me look."), blockStop,
		start(`{"type":"tool_use","id":"toolu_1","name":"get_weather","input":{}}`),
		delta(`{"type":"input_json_delta","partial_json":""}`),
		delta(`{"type":"input_json_delta","partial_json":"{\"city\":"}`),
		delta(`{"type":"input_json_delta","partial_json":"\"Paris\"}"}`), blockStop,
		start(`{"type":"tool_use","id":"toolu_2","name":"get_time","input":{}}`), blockStop,
		`{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":12}}`, messageEnd,
	}, "close")

	chunks, err := client.Stream(t.Context(), askWithTools())
	require.NoError(t, err)
	got := collect(t, chunks)

	piece := func(index int, call chat.ToolCall) chat.Chunk {
		return chat.Chunk{ToolCalls: []chat.ToolCallDelta{{Index: index, ToolCall: call}}}
	}
	require.Len(t, got, 7)
	assert.Equal(t, []chat.Chunk{
		{Delta: "Let me look."},
		piece(0, chat.ToolCall{ID: "toolu_1", Name: "get_weather"}),
		piece(0, chat.ToolCall{Arguments: `{"city":`}),
		piece(0, chat.ToolCall{Arguments: `"Paris"}`}),
		piece(1, chat.ToolCall{ID: "toolu_2", Name: "get_time"}),
		piece(1, chat.ToolCall{Arguments: `{}`}),
	}, got[:6])
	last := got[6]
	assert.Equal(t, chat.FinishToolCalls, last.FinishReason)
	require.Len(t, last.ToolCalls, 1)

	answer := chat.Response{Content: "Let me look.", ToolCalls: []chat.ToolCall{
		{ID: "toolu_1", Name: "get_weather", Arguments: `{"city":"Paris"}`, State: last.ToolCalls[0].State},
		{ID: "toolu_2", Name: "get_time", Arguments: `{}`},
	}}
	body, replayed := toWire(withResults(answer), true)
	assert.True(t, replayed)
	assert.JSONEq(t, toolContent, asJSON(t, body.Messages[1].Content), "as if it had not been streamed")
	assert.True(t, body.Tools[0].EagerInputStreaming)
}

func TestStream_ArgumentsCutShortLeaveNoState(t *testing.T) {
	t.Parallel()
	client, _ := streamServer(t, []string{
		messageStart,
		`{"type":"content_block_start","index":0,"content_block":` + thinkingBlock + `}`, blockStop,
		`{"type":"content_block_start","index":1,"content_block":` +
			`{"type":"tool_use","id":"toolu_1","name":"get_time","input":{}}}`,
		`{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"ci"}}`, blockStop,
		`{"type":"message_delta","delta":{"stop_reason":"max_tokens"},"usage":{"output_tokens":12}}`,
	}, "close")

	chunks, err := client.Stream(t.Context(), askWithTools())
	require.NoError(t, err)
	got := collect(t, chunks)

	last := got[len(got)-1]
	assert.Equal(t, chat.FinishLength, last.FinishReason)
	assert.Empty(t, last.ToolCalls)
}
