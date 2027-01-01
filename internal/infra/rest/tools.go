package rest

import (
	"encoding/json"
	"fmt"

	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
)

const (
	// typeFunction is the only type of tool the gateway takes.
	typeFunction = "function"
	// The tool choices every provider honours.
	toolChoiceAuto = "auto"
	toolChoiceNone = "none"
	// noParameters is the schema of a tool that takes no arguments.
	noParameters = `{"type":"object","properties":{}}`
)

// jsonTool is a function the model may ask the client to run.
type jsonTool struct {
	Type     string       `enums:"function" json:"type"`
	Function jsonFunction `json:"function"`
} //	@name	ChatTool

// jsonFunction describes a function to the model.
type jsonFunction struct {
	// 1 to 64 letters, digits, underscores or dashes.
	Name string `example:"get_weather" json:"name"`
	// What it does and when to call it; the model chooses by this.
	Description string `example:"Current weather in a city." json:"description"`
	// The JSON schema of its arguments, of type object; none means no arguments.
	Parameters json.RawMessage `json:"parameters" swaggertype:"object"`
	// Only false is supported: check a call's arguments before using them.
	Strict bool `json:"strict"`
} //	@name	ChatFunction

// jsonToolCall is a call the model asks for. In a stream it comes in pieces:
// those with one index are one call, and their arguments add up.
type jsonToolCall struct {
	// In streamed chunks only.
	Index *int `json:"index,omitempty"`
	// Name the call by it in the tool message with the result.
	ID       string           `example:"call_abc123" json:"id,omitempty"`
	Type     string           `enums:"function"      json:"type,omitempty"`
	Function jsonFunctionCall `json:"function"`
	// Send it back unchanged with the call; the model reasons better with it.
	ExtraContent *jsonExtraContent `json:"extra_content,omitempty"`
} //	@name	ChatToolCall

// jsonFunctionCall names the function to run and its arguments.
type jsonFunctionCall struct {
	Name string `example:"get_weather" json:"name,omitempty"`
	// JSON text; the model may get it wrong, so check it.
	Arguments string `example:"{\"city\":\"Paris\"}" json:"arguments"`
} //	@name	ChatFunctionCall

// jsonExtraContent is where OpenAI clients keep what their API does not define.
type jsonExtraContent struct {
	Switchyard jsonCallState `json:"switchyard"`
} //	@name	ChatExtraContent

// jsonCallState is what the provider that made the call wants back with it.
type jsonCallState struct {
	// Opaque.
	State string `json:"state"`
} //	@name	ChatCallState

// toTools reads the tools offered and whether the model may call them. It
// refuses the options some provider cannot honour, so that a request works
// the same on whichever one answers.
func (c completionRequest) toTools() ([]chat.Tool, chat.ToolChoice, error) {
	if c.ParallelToolCalls != nil && !*c.ParallelToolCalls {
		return nil, "", fmt.Errorf("parallel_tool_calls: false is %w", errUnsupported)
	}
	choice, err := toToolChoice(c.ToolChoice)
	if err != nil {
		return nil, "", err
	}
	tools := make([]chat.Tool, len(c.Tools))
	for index, tool := range c.Tools {
		if tool.Type != typeFunction {
			return nil, "", fmt.Errorf("tools[%d].type: only %q is supported; %q is %w",
				index, typeFunction, tool.Type, errUnsupported)
		}
		if tool.Function.Strict {
			return nil, "", fmt.Errorf("tools[%d].function.strict: true is %w", index, errUnsupported)
		}
		parameters := tool.Function.Parameters
		if !present(parameters) {
			parameters = json.RawMessage(noParameters)
		}
		tools[index] = chat.Tool{
			Name: tool.Function.Name, Description: tool.Function.Description, Parameters: parameters,
		}
	}
	return tools, choice, nil
}

func toToolChoice(value json.RawMessage) (chat.ToolChoice, error) {
	if !present(value) {
		return chat.ToolChoiceAuto, nil
	}
	var choice string
	if err := json.Unmarshal(value, &choice); err == nil {
		switch choice {
		case toolChoiceAuto:
			return chat.ToolChoiceAuto, nil
		case toolChoiceNone:
			return chat.ToolChoiceNone, nil
		}
	}
	return "", fmt.Errorf("tool_choice: anything but %q and %q is %w", toolChoiceAuto, toolChoiceNone, errUnsupported)
}

// toToolCalls reads the calls of an assistant message sent back.
func toToolCalls(converted []jsonToolCall) []chat.ToolCall {
	if len(converted) == 0 {
		return nil
	}
	calls := make([]chat.ToolCall, len(converted))
	for index, call := range converted {
		calls[index] = chat.ToolCall{ID: call.ID, Name: call.Function.Name, Arguments: call.Function.Arguments}
		if call.ExtraContent != nil {
			calls[index].State = call.ExtraContent.Switchyard.State
		}
	}
	return calls
}

// newAnswer is the assistant's message: its text, null when it only calls
// tools, and its calls.
func newAnswer(role, text string, calls []jsonToolCall) *jsonAnswer {
	answer := &jsonAnswer{Role: role, ToolCalls: calls}
	if text != "" || len(calls) == 0 {
		answer.Content = &text
	}
	return answer
}

// fromToolCalls writes a whole answer's calls.
func fromToolCalls(calls []chat.ToolCall) []jsonToolCall {
	if len(calls) == 0 {
		return nil
	}
	converted := make([]jsonToolCall, len(calls))
	for index, call := range calls {
		converted[index] = fromToolCall(call)
	}
	return converted
}

// fromToolCallDeltas writes the pieces of calls in a chunk.
func fromToolCallDeltas(pieces []chat.ToolCallDelta) []jsonToolCall {
	if len(pieces) == 0 {
		return nil
	}
	converted := make([]jsonToolCall, len(pieces))
	for index, piece := range pieces {
		converted[index] = fromToolCall(piece.ToolCall)
		converted[index].Index = new(piece.Index)
	}
	return converted
}

// fromToolCall writes a call or a piece of one; only its first piece, the
// one with the ID, has the type.
func fromToolCall(call chat.ToolCall) jsonToolCall {
	converted := jsonToolCall{ID: call.ID, Function: jsonFunctionCall{Name: call.Name, Arguments: call.Arguments}}
	if call.ID != "" {
		converted.Type = typeFunction
	}
	if call.State != "" {
		converted.ExtraContent = &jsonExtraContent{Switchyard: jsonCallState{State: call.State}}
	}
	return converted
}
