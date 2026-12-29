package llm

import (
	"encoding/json"
	"fmt"
	"strings"
)

const (
	// toolResultsReply starts the answer to tool results.
	toolResultsReply = "The tools said: "
	// choiceNone is the tool choice that keeps the mock from calling any,
	// and the reasoning effort that turns reasoning off.
	choiceNone    = "none"
	roleUser      = "user"
	roleAssistant = "assistant"
)

// conversation is what the mock makes of a request, whichever API it came by.
type conversation struct {
	prompt      string   // all its text, to be billed
	question    string   // the last user message
	toolNames   []string // the tools the mock may call
	toolResults []string // what the tools said, if that is the last message
}

// toolCall is a call the mock makes.
type toolCall struct {
	id, name, arguments string
}

// answer is the mock's reply: text or tool calls.
type answer struct {
	text  string
	calls []toolCall
}

// answerTo is deterministic: the mock calls every tool it is offered, with
// the question as the "text" argument, and then repeats what they said.
// Without tools it gives the configured reply.
func (s *Server) answerTo(asked conversation, sequence int) answer {
	switch {
	case len(asked.toolResults) > 0:
		return answer{text: toolResultsReply + strings.Join(asked.toolResults, ", ")}
	case len(asked.toolNames) == 0:
		return answer{text: s.config.Reply}
	}
	calls := make([]toolCall, len(asked.toolNames))
	for index, name := range asked.toolNames {
		arguments, _ := json.Marshal(map[string]string{"text": asked.question}) //nolint:errchkjson // strings always encode
		calls[index] = toolCall{
			id: fmt.Sprintf("call_mock_%d_%d", sequence, index), name: name, arguments: string(arguments),
		}
	}
	return answer{calls: calls}
}

// tokens is what the answer is billed as.
func (a answer) tokens() int {
	var output strings.Builder
	output.WriteString(a.text)
	for _, call := range a.calls {
		output.WriteString(call.name + call.arguments)
	}
	return tokens(output.String())
}
