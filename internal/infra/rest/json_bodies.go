package rest

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
)

// OpenAI object names.
const (
	objectCompletion = "chat.completion"
	objectChunk      = "chat.completion.chunk"
)

var (
	// errUnsupported marks request fields the gateway does not accept.
	errUnsupported = errors.New("not supported")
	errTextOnly    = errors.New("only text content is supported")
	errStopType    = errors.New("stop must be a string or a list of strings")
)

// completionRequest is the OpenAI chat completions request. Fields the
// gateway does not use are ignored, except the ones it must refuse.
type completionRequest struct {
	// A configured model alias, e.g. fast or smart; anything else uses the default chain.
	Model string `example:"smart" json:"model"`
	// The conversation so far; at least one message.
	Messages []jsonMessage `json:"messages" validate:"required"`
	// Deprecated by OpenAI in favour of max_completion_tokens; capped at the chain entry's limit.
	MaxTokens int `json:"max_tokens" minimum:"0"`
	// The most tokens to generate; capped at the chain entry's limit.
	MaxCompletionTokens int `json:"max_completion_tokens" minimum:"0"`
	// Sampling temperature.
	Temperature *float64 `json:"temperature" maximum:"2" minimum:"0"`
	// Nucleus sampling.
	TopP *float64 `json:"top_p" maximum:"1" minimum:"0"`
	// Up to 4 sequences that end the answer; a string or a list of strings.
	Stop stopList `json:"stop" swaggertype:"array,string"`
	// How hard the model thinks, where it can.
	ReasoningEffort string `enums:"minimal,low,medium,high" json:"reasoning_effort"`
	// Answer with server-sent events.
	Stream bool `json:"stream"`
	// Only 1 is supported.
	N int `json:"n" maximum:"1"`
	// Functions the model may ask to have run; at most 128, with different names.
	Tools []jsonTool `json:"tools"`
	// Whether the model may call the tools; auto when absent. Other choices get a 400.
	ToolChoice json.RawMessage `enums:"auto,none" json:"tool_choice" swaggertype:"string"`
	// Only true is supported: the model may ask for several calls at once.
	ParallelToolCalls *bool `json:"parallel_tool_calls"`
	// Not supported: a request with functions gets a 400. Use tools.
	Functions json.RawMessage `json:"functions" swaggertype:"array,object"`
} //	@name	ChatCompletionRequest

// jsonMessage is one message of the conversation.
type jsonMessage struct {
	Role string `enums:"system,user,assistant,tool" example:"user" json:"role"`
	// Text only. In a tool message, the result of the call.
	Content json.RawMessage `example:"Hello!" json:"content" swaggertype:"string"`
	// On an assistant message: the calls it made, as the gateway returned them.
	ToolCalls []jsonToolCall `json:"tool_calls"`
	// On a tool message: the ID of the call it answers.
	ToolCallID string `json:"tool_call_id"`
} //	@name	ChatMessage

// stopList accepts OpenAI's "stop" as one string or a list.
type stopList []string

// completionResponse is a whole answer.
type completionResponse struct {
	ID     string `example:"chatcmpl-abc123" json:"id"`
	Object string `example:"chat.completion" json:"object"`
	// Unix seconds.
	Created int64 `json:"created"`
	// The model that answered.
	Model   string       `example:"gemini-3.5-flash-lite" json:"model"`
	Choices []jsonChoice `json:"choices"`
	Usage   jsonUsage    `json:"usage"`
} //	@name	ChatCompletion

// jsonChoice is the one answer; message in a whole answer, delta in a chunk.
type jsonChoice struct {
	Index        int         `json:"index"`
	Message      *jsonAnswer `json:"message,omitempty"`
	Delta        *jsonAnswer `json:"delta,omitempty"`
	FinishReason *string     `enums:"stop,length,content_filter,tool_calls" json:"finish_reason"`
} //	@name	ChatChoice

// jsonAnswer is the assistant's text, tool calls or both.
type jsonAnswer struct {
	Role string `example:"assistant" json:"role,omitempty"`
	// Null when there are only tool calls.
	Content *string `extensions:"x-nullable" json:"content"`
	// Run them only when finish_reason is tool_calls: otherwise they may be cut short.
	ToolCalls []jsonToolCall `json:"tool_calls,omitempty"`
} //	@name	ChatAnswer

// jsonUsage counts the tokens the answer used.
type jsonUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
} //	@name	Usage

// chunkResponse is one server-sent event of a streamed answer.
type chunkResponse struct {
	ID      string       `json:"id"`
	Object  string       `example:"chat.completion.chunk" json:"object"`
	Created int64        `json:"created"`
	Model   string       `json:"model"`
	Choices []jsonChoice `json:"choices"`
	// On the last chunk only.
	Usage *jsonUsage `json:"usage,omitempty"`
} //	@name	ChatCompletionChunk

// UnmarshalJSON reads a string or a list of strings.
func (s *stopList) UnmarshalJSON(data []byte) error {
	var one string
	if err := json.Unmarshal(data, &one); err == nil {
		*s = stopList{one}
		return nil
	}
	var many []string
	if err := json.Unmarshal(data, &many); err != nil {
		return errStopType
	}
	*s = many
	return nil
}

// toChat maps the request to the domain, refusing what the gateway cannot
// honour. The error names the offending field.
func (c completionRequest) toChat() (chat.Request, error) {
	switch {
	case c.N > 1:
		return chat.Request{}, fmt.Errorf("n: more than one choice is %w", errUnsupported)
	case present(c.Functions):
		return chat.Request{}, fmt.Errorf("functions: %w", errUnsupported)
	}
	tools, toolChoice, err := c.toTools()
	if err != nil {
		return chat.Request{}, err
	}
	messages := make([]chat.Message, len(c.Messages))
	for index, message := range c.Messages {
		content, err := message.text()
		if err != nil {
			return chat.Request{}, fmt.Errorf("messages[%d].content: %w", index, err)
		}
		messages[index] = chat.Message{
			Role: chat.Role(message.Role), Content: content,
			ToolCalls: toToolCalls(message.ToolCalls), ToolCallID: message.ToolCallID,
		}
	}
	maxTokens := c.MaxCompletionTokens
	if maxTokens == 0 {
		maxTokens = c.MaxTokens
	}
	return chat.Request{
		Model:       c.Model,
		Messages:    messages,
		MaxTokens:   maxTokens,
		Temperature: c.Temperature,
		TopP:        c.TopP,
		Stop:        c.Stop,
		Reasoning:   chat.Reasoning(c.ReasoningEffort),
		Tools:       tools,
		ToolChoice:  toolChoice,
	}, nil
}

// text is the message's content, which only a message with tool calls may
// leave out.
func (m jsonMessage) text() (string, error) {
	if len(m.ToolCalls) > 0 && !present(m.Content) {
		return "", nil
	}
	var content string
	if err := json.Unmarshal(m.Content, &content); err != nil {
		return "", errTextOnly
	}
	return content, nil
}

func present(value json.RawMessage) bool {
	return len(value) > 0 && string(value) != "null"
}

func toJSONUsage(usage chat.Usage) jsonUsage {
	return jsonUsage{
		PromptTokens:     usage.PromptTokens,
		CompletionTokens: usage.CompletionTokens,
		TotalTokens:      usage.Total(),
	}
}

func finishReason(reason chat.FinishReason) *string {
	if reason == "" {
		return nil
	}
	return new(string(reason))
}
