package openaicompat

import (
	"cmp"
	"encoding/json"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/infra/providerhttp"
)

const (
	// typeFunction is the only type of tool there is.
	typeFunction = "function"
	// reasoningNone turns reasoning off.
	reasoningNone = "none"
	// noArguments are the arguments of a call that has none.
	noArguments = "{}"
)

// chatRequest is the /chat/completions request body. OpenAI itself wants
// max_completion_tokens (max_tokens is deprecated there and rejected by its
// reasoning models); other compatible servers still read max_tokens.
type chatRequest struct {
	Model               string         `json:"model"`
	Messages            []message      `json:"messages"`
	MaxTokens           int            `json:"max_tokens,omitempty"`
	MaxCompletionTokens int            `json:"max_completion_tokens,omitempty"`
	Temperature         *float64       `json:"temperature,omitempty"`
	TopP                *float64       `json:"top_p,omitempty"`
	Stop                []string       `json:"stop,omitempty"`
	ReasoningEffort     string         `json:"reasoning_effort,omitempty"`
	Stream              bool           `json:"stream,omitempty"`
	StreamOptions       *streamOptions `json:"stream_options,omitempty"`
	Tools               []tool         `json:"tools,omitempty"`
	ToolChoice          string         `json:"tool_choice,omitempty"`
}

type message struct {
	Role       string     `json:"role"`
	Content    string     `json:"content"`
	ToolCalls  []toolCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
}

type tool struct {
	Type     string   `json:"type"`
	Function function `json:"function"`
}

type function struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters"`
}

// toolCall is a whole call, or a piece of one in a stream, where Index says
// which call it belongs to.
type toolCall struct {
	Index    *int         `json:"index,omitempty"`
	ID       string       `json:"id,omitempty"`
	Type     string       `json:"type,omitempty"`
	Function functionCall `json:"function"`
}

type functionCall struct {
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments"`
}

// chatResponse is the /chat/completions response body.
type chatResponse struct {
	ID      string   `json:"id"`
	Model   string   `json:"model"`
	Choices []choice `json:"choices"`
	Usage   usage    `json:"usage"`
}

type choice struct {
	Message      message `json:"message"`
	FinishReason string  `json:"finish_reason"`
}

// usage reports completion tokens with reasoning tokens already included.
type usage struct {
	PromptTokens            int `json:"prompt_tokens"`
	CompletionTokens        int `json:"completion_tokens"`
	CompletionTokensDetails struct {
		ReasoningTokens int `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
}

// errorResponse is the body of a failed call. Compatible servers vary, so
// only the message and type are read.
type errorResponse struct {
	Error struct {
		Message string `json:"message"`
		Type    string `json:"type"`
	} `json:"error"`
}

// readRefusal reads an error body; one that is not JSON, as from a proxy,
// says nothing.
func readRefusal(body []byte) providerhttp.Refusal {
	var failed errorResponse
	_ = json.Unmarshal(body, &failed)
	return providerhttp.Refusal{Kind: failed.Error.Type, Message: failed.Error.Message}
}

// toRequestBody translates a chat request. Only OpenAI itself gets
// max_completion_tokens and reasoning_effort; other servers get max_tokens
// and no reasoning field, which many of them would reject.
func toRequestBody(request chat.Request, openAI bool) chatRequest {
	body := chatRequest{
		Model:       request.Model,
		Messages:    make([]message, 0, len(request.Messages)),
		Temperature: request.Temperature,
		TopP:        request.TopP,
		Stop:        request.Stop,
	}
	for _, m := range request.Messages {
		body.Messages = append(body.Messages, message{
			Role: string(m.Role), Content: m.Content, ToolCalls: toToolCalls(m.ToolCalls), ToolCallID: m.ToolCallID,
		})
	}
	for _, t := range request.Tools {
		body.Tools = append(body.Tools, tool{Type: typeFunction, Function: function{
			Name: t.Name, Description: t.Description, Parameters: t.Parameters,
		}})
	}
	if len(body.Tools) > 0 {
		body.ToolChoice = string(request.ToolChoice)
	}
	if openAI {
		body.MaxCompletionTokens = request.MaxTokens
		body.ReasoningEffort = string(request.Reasoning)
	} else {
		body.MaxTokens = request.MaxTokens
	}
	return body
}

func toToolCalls(calls []chat.ToolCall) []toolCall {
	if len(calls) == 0 {
		return nil
	}
	wire := make([]toolCall, 0, len(calls))
	for _, call := range calls {
		wire = append(wire, toolCall{ID: call.ID, Type: typeFunction, Function: functionCall{
			Name: call.Name, Arguments: string(call.ArgumentsObject()),
		}})
	}
	return wire
}

// fromToolCalls reads a whole answer's calls.
func fromToolCalls(wire []toolCall) []chat.ToolCall {
	if len(wire) == 0 {
		return nil
	}
	calls := make([]chat.ToolCall, 0, len(wire))
	for _, call := range wire {
		calls = append(calls, chat.ToolCall{
			ID: provider.ToolCallID(call.ID), Name: call.Function.Name,
			Arguments: cmp.Or(call.Function.Arguments, noArguments),
		})
	}
	return calls
}

// streamOptions asks for a final usage-only chunk in a stream.
type streamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

// streamChunk is one event of a streamed chat completion. The usage-only
// chunk at the end has no choices.
type streamChunk struct {
	Choices []streamChoice `json:"choices"`
	Usage   *usage         `json:"usage"`
}

type streamChoice struct {
	Delta        message `json:"delta"`
	FinishReason string  `json:"finish_reason"`
}

// fromResponseBody translates a response, using the first choice.
func fromResponseBody(body chatResponse, requestedModel string) chat.Response {
	response := chat.Response{
		ID:           body.ID,
		Model:        body.Model,
		FinishReason: chat.FinishStop,
		Usage:        toUsage(body.Usage),
	}
	if response.Model == "" {
		response.Model = requestedModel
	}
	if len(body.Choices) > 0 {
		response.Content = body.Choices[0].Message.Content
		response.ToolCalls = fromToolCalls(body.Choices[0].Message.ToolCalls)
		response.FinishReason = mapFinishReason(body.Choices[0].FinishReason, len(response.ToolCalls) > 0)
	}
	return response
}

// toUsage translates token counts; reasoning tokens are already inside
// the completion tokens.
func toUsage(wire usage) chat.Usage {
	return chat.Usage{
		PromptTokens:     wire.PromptTokens,
		CompletionTokens: wire.CompletionTokens,
		ReasoningTokens:  wire.CompletionTokensDetails.ReasoningTokens,
	}
}

// mapFinishReason maps OpenAI's finish reasons; unknown ones count as a
// normal stop. Some servers say "stop" after a tool call: called corrects that.
func mapFinishReason(reason string, called bool) chat.FinishReason {
	switch {
	case reason == "length":
		return chat.FinishLength
	case reason == "content_filter":
		return chat.FinishContentFilter
	case called:
		return chat.FinishToolCalls
	default:
		return chat.FinishStop
	}
}
