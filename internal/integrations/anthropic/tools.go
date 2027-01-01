package anthropic

import (
	"encoding/json"
	"reflect"
	"strings"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
)

// The content block types this adapter reads or writes.
const (
	blockText             = "text"
	blockThinking         = "thinking"
	blockRedactedThinking = "redacted_thinking"
	blockToolUse          = "tool_use"
	blockToolResult       = "tool_result"
)

// tool is a tool definition. EagerInputStreaming streams the arguments as
// they are written, so a long call does not look like a stalled stream.
type tool struct {
	Name                string          `json:"name"`
	Description         string          `json:"description,omitempty"`
	InputSchema         json.RawMessage `json:"input_schema"`
	EagerInputStreaming bool            `json:"eager_input_streaming,omitempty"`
}

type toolChoice struct {
	Type string `json:"type"`
}

func toTools(tools []chat.Tool, stream bool) []tool {
	converted := make([]tool, 0, len(tools))
	for _, t := range tools {
		converted = append(converted, tool{
			Name: t.Name, Description: t.Description, InputSchema: t.Parameters, EagerInputStreaming: stream,
		})
	}
	return converted
}

// toolCallContent is the content of an assistant message that calls tools.
// When the first call carries the content Claude wrote, thinking included,
// that is sent back unchanged, as Claude requires (replayed is then true).
// Otherwise the content is rebuilt without thinking, which Claude accepts.
func toolCallContent(message chat.Message) (content any, replayed bool) {
	providerState, ok := provider.DecodeState(Type, message.ToolCalls[0].State)
	if ok && matchesMessage(providerState, message) {
		return json.RawMessage(providerState), true
	}
	var blocks []contentBlock
	if strings.TrimSpace(message.Content) != "" { // Claude refuses blank text
		blocks = append(blocks, contentBlock{Type: blockText, Text: message.Content})
	}
	for _, call := range message.ToolCalls {
		blocks = append(blocks, contentBlock{
			Type: blockToolUse, ID: call.ID, Name: call.Name, Input: call.ArgumentsObject(),
		})
	}
	return blocks, false
}

// matchesMessage reports whether content has the message's text and calls;
// a client may have edited the message and left the old state on it.
func matchesMessage(content []byte, message chat.Message) bool {
	var blocks []json.RawMessage
	if json.Unmarshal(content, &blocks) != nil {
		return false
	}
	text, calls := answerOf(blocks)
	if text != message.Content || len(calls) != len(message.ToolCalls) {
		return false
	}
	for i, call := range calls {
		sent := message.ToolCalls[i]
		if call.ID != sent.ID || call.Name != sent.Name || !sameJSON(call.ArgumentsObject(), sent.ArgumentsObject()) {
			return false
		}
	}
	return true
}

func sameJSON(first, second []byte) bool {
	var left, right any
	return json.Unmarshal(first, &left) == nil && json.Unmarshal(second, &right) == nil && reflect.DeepEqual(left, right)
}

// answerOf is the text and the tool calls in content blocks. When there is
// thinking behind the calls, the first one carries the whole content.
func answerOf(blocks []json.RawMessage) (string, []chat.ToolCall) {
	var text strings.Builder
	var calls []chat.ToolCall
	thought := false
	for _, encoded := range blocks {
		var block contentBlock
		if json.Unmarshal(encoded, &block) != nil {
			continue // a block of a shape this adapter does not know
		}
		switch block.Type {
		case blockText:
			text.WriteString(block.Text)
		case blockToolUse:
			calls = append(calls, chat.ToolCall{ID: block.ID, Name: block.Name, Arguments: string(block.Input)})
		case blockThinking, blockRedactedThinking:
			thought = true
		}
	}
	if thought && len(calls) > 0 {
		if content, err := json.Marshal(blocks); err == nil {
			calls[0].State = provider.EncodeState(Type, content)
		}
	}
	return text.String(), calls
}

// withoutState is request with nothing of Claude's to replay.
func withoutState(request chat.Request) chat.Request {
	messages := make([]chat.Message, len(request.Messages))
	for index, message := range request.Messages {
		calls := make([]chat.ToolCall, len(message.ToolCalls))
		for j, call := range message.ToolCalls {
			call.State = ""
			calls[j] = call
		}
		message.ToolCalls = calls
		messages[index] = message
	}
	request.Messages = messages
	return request
}
