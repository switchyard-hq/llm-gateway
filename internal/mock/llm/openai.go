package llm

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/switchyard-hq/go-service-kit/httpapi"
)

// openAIReasoningModels starts the names of the models that refuse tools
// unless reasoning is off.
const openAIReasoningModels = "gpt-5.6"

// Reasons OpenAI refuses a conversation.
var (
	errToolsNeedNoReasoning = errors.New("function tools with reasoning_effort are not supported for this model " +
		"in /v1/chat/completions; set reasoning_effort to 'none'")
	errToolCallsUnanswered = errors.New("tool_calls must be followed by tool messages responding to each tool_call_id")
)

// openAIRequest is the part of a chat completions body the mock reads.
type openAIRequest struct {
	Model         string          `json:"model"`
	Messages      []openAIMessage `json:"messages"`
	Stream        bool            `json:"stream"`
	StreamOptions struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
	ReasoningEffort string `json:"reasoning_effort"`
	ToolChoice      string `json:"tool_choice"`
	Tools           []struct {
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	} `json:"tools"`
}

type openAIMessage struct {
	Role       string           `json:"role"`
	Content    string           `json:"content"`
	ToolCalls  []openAIToolCall `json:"tool_calls,omitempty"`
	ToolCallID string           `json:"tool_call_id,omitempty"`
}

// openAIToolCall is a whole call, or a piece of one in a stream.
type openAIToolCall struct {
	Index    *int   `json:"index,omitempty"`
	ID       string `json:"id,omitempty"`
	Type     string `json:"type,omitempty"`
	Function struct {
		Name      string `json:"name,omitempty"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type openAIResponse struct {
	ID      string         `json:"id"`
	Object  string         `json:"object"`
	Model   string         `json:"model"`
	Choices []openAIChoice `json:"choices"`
	Usage   *openAIUsage   `json:"usage,omitempty"`
}

type openAIChoice struct {
	Index        int            `json:"index"`
	Message      *openAIMessage `json:"message,omitempty"`
	FinishReason *string        `json:"finish_reason"`
}

// openAIChunk is one chat.completion.chunk stream event.
type openAIChunk struct {
	ID      string              `json:"id"`
	Object  string              `json:"object"`
	Model   string              `json:"model"`
	Choices []openAIChunkChoice `json:"choices"`
	Usage   *openAIUsage        `json:"usage,omitempty"`
}

type openAIChunkChoice struct {
	Index        int         `json:"index"`
	Delta        openAIDelta `json:"delta"`
	FinishReason *string     `json:"finish_reason"`
}

type openAIDelta struct {
	Role      string           `json:"role,omitempty"`
	Content   string           `json:"content,omitempty"`
	ToolCalls []openAIToolCall `json:"tool_calls,omitempty"`
}

type openAIUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// handleOpenAI serves POST /v1/chat/completions.
func (s *Server) handleOpenAI(w http.ResponseWriter, r *http.Request) {
	var body openAIRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid json: "+err.Error(), http.StatusBadRequest)
		return
	}
	admitted := s.admit(w, r, body.Model, writeOpenAIError)
	if !admitted.proceed {
		return
	}
	if err := body.check(); err != nil {
		writeOpenAIErrorMessage(w, http.StatusBadRequest, err.Error())
		return
	}
	asked := body.conversation()
	reply := s.answerTo(asked, admitted.sequence)
	usage := openAIUsage{PromptTokens: tokens(asked.prompt), CompletionTokens: reply.tokens()}
	usage.TotalTokens = usage.PromptTokens + usage.CompletionTokens
	id := fmt.Sprintf("chatcmpl-mock-%d", admitted.sequence)
	if body.Stream {
		s.streamEvents(w, r, admitted.fault, openAIEvents(id, body, reply, &usage), true)
		return
	}
	httpapi.WriteJSON(w, http.StatusOK, openAIResponse{
		ID:     id,
		Object: "chat.completion",
		Model:  body.Model,
		Choices: []openAIChoice{{
			Message:      &openAIMessage{Role: roleAssistant, Content: reply.text, ToolCalls: openAIToolCalls(reply)},
			FinishReason: openAIFinish(reply),
		}},
		Usage: &usage,
	})
}

// check refuses what the real API refuses: tools on a reasoning model, and
// tool calls that are not all answered right after.
func (r openAIRequest) check() error {
	if len(r.Tools) > 0 && strings.HasPrefix(r.Model, openAIReasoningModels) && r.ReasoningEffort != choiceNone {
		return errToolsNeedNoReasoning
	}
	waiting := map[string]bool{}
	for _, message := range r.Messages {
		if message.Role == "tool" {
			if !waiting[message.ToolCallID] {
				return errToolCallsUnanswered
			}
			delete(waiting, message.ToolCallID)
			continue
		}
		if len(waiting) > 0 {
			return errToolCallsUnanswered
		}
		for _, call := range message.ToolCalls {
			waiting[call.ID] = true
		}
	}
	if len(waiting) > 0 {
		return errToolCallsUnanswered
	}
	return nil
}

func (r openAIRequest) conversation() conversation {
	var asked conversation
	var prompt strings.Builder
	for _, message := range r.Messages {
		prompt.WriteString(message.Content)
		switch message.Role {
		case "tool":
			asked.toolResults = append(asked.toolResults, message.Content)
			continue
		case roleUser:
			asked.question = message.Content
		}
		asked.toolResults = nil
	}
	asked.prompt = prompt.String()
	if r.ToolChoice != choiceNone {
		for _, tool := range r.Tools {
			asked.toolNames = append(asked.toolNames, tool.Function.Name)
		}
	}
	return asked
}

func openAIFinish(reply answer) *string {
	if len(reply.calls) > 0 {
		return new("tool_calls")
	}
	return new("stop")
}

func openAIToolCalls(reply answer) []openAIToolCall {
	calls := make([]openAIToolCall, len(reply.calls))
	for index, call := range reply.calls {
		calls[index].ID, calls[index].Type = call.id, "function"
		calls[index].Function.Name, calls[index].Function.Arguments = call.name, call.arguments
	}
	return calls
}

// openAIDeltas is the reply in pieces: a word each, or for a call its name
// and then its arguments.
func openAIDeltas(reply answer) []openAIDelta {
	var deltas []openAIDelta
	if len(reply.calls) == 0 {
		for _, word := range pieces(reply.text) {
			deltas = append(deltas, openAIDelta{Content: word})
		}
	}
	for index, call := range openAIToolCalls(reply) {
		arguments := openAIToolCall{Index: &index}
		arguments.Function.Arguments = call.Function.Arguments
		call.Index, call.Function.Arguments = &index, ""
		deltas = append(deltas,
			openAIDelta{ToolCalls: []openAIToolCall{call}}, openAIDelta{ToolCalls: []openAIToolCall{arguments}})
	}
	deltas[0].Role = roleAssistant
	return deltas
}

// openAIEvents is the reply as stream events: its pieces (the first also
// names the role), a finish event, and a usage event when asked for.
func openAIEvents(id string, body openAIRequest, reply answer, usage *openAIUsage) []any {
	chunk := func(choices []openAIChunkChoice, usage *openAIUsage) openAIChunk {
		return openAIChunk{ID: id, Object: "chat.completion.chunk", Model: body.Model, Choices: choices, Usage: usage}
	}
	var events []any
	for _, delta := range openAIDeltas(reply) {
		events = append(events, chunk([]openAIChunkChoice{{Delta: delta}}, nil))
	}
	events = append(events, chunk([]openAIChunkChoice{{FinishReason: openAIFinish(reply)}}, nil))
	if body.StreamOptions.IncludeUsage {
		events = append(events, chunk([]openAIChunkChoice{}, usage))
	}
	return events
}
