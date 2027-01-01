package chat

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// toolRequest is a conversation in the middle of two tool calls.
func toolRequest() Request {
	return Request{
		Tools: []Tool{{Name: "get_weather", Parameters: json.RawMessage(`{"type":"object"}`)}},
		Messages: []Message{
			{Role: RoleUser, Content: "weather in Paris and Rome?"},
			{Role: RoleAssistant, ToolCalls: []ToolCall{
				{ID: "call_1", Name: "get_weather", Arguments: `{"city":"Paris"}`},
				{ID: "call_2", Name: "get_weather", Arguments: `{"city":"Rome"}`},
			}},
			{Role: RoleTool, ToolCallID: "call_2", Content: "24°C"},
			{Role: RoleTool, ToolCallID: "call_1", Content: "15°C"},
		},
	}
}

func TestRequest_ValidateTools(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		modify  func(*Request)
		wantErr error
		names   string // the field the error names
	}{
		"results in any order": {modify: func(*Request) {}},
		"an ID used again in a later step": {modify: func(r *Request) {
			r.Messages = append(r.Messages, r.Messages[1:]...)
		}},
		"too many tools": {func(r *Request) { r.Tools = make([]Tool, MaxTools+1) }, ErrTooManyTools, "tools"},
		"bad tool name":  {func(r *Request) { r.Tools[0].Name = "get weather" }, ErrInvalidToolName, "tools[0]"},
		"same tool name twice": {
			func(r *Request) { r.Tools = append(r.Tools, r.Tools[0]) }, ErrDuplicateTool, "tools[1]",
		},
		"parameters of another type": {
			func(r *Request) { r.Tools[0].Parameters = json.RawMessage(`{"type":"string"}`) }, ErrInvalidParameters, "tools[0]",
		},
		"parameters not a schema": {
			func(r *Request) { r.Tools[0].Parameters = json.RawMessage(`[]`) }, ErrInvalidParameters, "tools[0]",
		},
		"call ID some providers refuse": {
			func(r *Request) { r.Messages[1].ToolCalls[0].ID = "call:1" }, ErrInvalidToolCallID, "messages[1].tool_calls[0].id",
		},
		"two calls with one ID": {
			func(r *Request) { r.Messages[1].ToolCalls[1].ID = "call_1" }, ErrInvalidToolCallID, "messages[1].tool_calls[1].id",
		},
		"call without a name": {
			func(r *Request) { r.Messages[1].ToolCalls[0].Name = "" }, ErrInvalidToolName, "messages[1].tool_calls[0]",
		},
		"a user message with calls": {
			func(r *Request) { r.Messages[1].Role = RoleUser }, ErrMisplacedToolCall, "messages[1].tool_calls",
		},
		"a result missing at the end": {
			func(r *Request) { r.Messages = r.Messages[:3] }, ErrUnansweredCall, "messages",
		},
		"a message before the last result": {
			func(r *Request) { r.Messages[3] = Message{Role: RoleUser, Content: "hurry"} }, ErrUnansweredCall, "messages[3]",
		},
		"a result nobody asked for": {
			func(r *Request) { r.Messages[2].ToolCallID = "call_9" }, ErrUnknownToolCallID, "messages[2].tool_call_id",
		},
		"a second result for one call": {
			func(r *Request) { r.Messages = append(r.Messages, r.Messages[3]) },
			ErrUnknownToolCallID, "messages[4].tool_call_id",
		},
	}
	for name, testCase := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			request := toolRequest()
			testCase.modify(&request)
			err := request.Validate()
			if testCase.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, testCase.wantErr)
			assert.ErrorContains(t, err, testCase.names)
		})
	}
}

func TestToolCall_ArgumentsObject(t *testing.T) {
	t.Parallel()
	for arguments, want := range map[string]string{
		"":                       `{}`,
		"\n{\"city\":\"Paris\"}": `{"city":"Paris"}`,
		`{"city":"Par`:           `{"INVALID_JSON":"{\"city\":\"Par"}`,
		`["Paris"]`:              `{"INVALID_JSON":"[\"Paris\"]"}`,
	} {
		assert.JSONEq(t, want, string(ToolCall{Arguments: arguments}.ArgumentsObject()), arguments)
	}
}

func TestValidToolCallID(t *testing.T) {
	t.Parallel()
	assert.True(t, ValidToolCallID("toolu_01A09q90qw90lq917835lq9"))
	assert.False(t, ValidToolCallID(""))
	assert.False(t, ValidToolCallID(strings.Repeat("a", 41)))
}
