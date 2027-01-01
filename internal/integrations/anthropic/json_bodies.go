package anthropic

import (
	"encoding/json"
	"strings"

	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/infra/providerhttp"
)

// defaultMaxTokens is sent when the request sets no limit, because the
// Messages API requires max_tokens.
const defaultMaxTokens = 16000

// messageRequest is the Messages API request body.
type messageRequest struct {
	Model         string        `json:"model"`
	System        string        `json:"system,omitempty"`
	Messages      []message     `json:"messages"`
	MaxTokens     int           `json:"max_tokens"`
	StopSequences []string      `json:"stop_sequences,omitempty"`
	OutputConfig  *outputConfig `json:"output_config,omitempty"`
	Tools         []tool        `json:"tools,omitempty"`
	ToolChoice    *toolChoice   `json:"tool_choice,omitempty"`
	Stream        bool          `json:"stream,omitempty"`
}

// message is one turn. Content is a string or a list of content blocks.
type message struct {
	Role    string `json:"role"`
	Content any    `json:"content"`
}

// outputConfig carries the effort level, which sets how much the model
// thinks.
type outputConfig struct {
	Effort string `json:"effort"`
}

// messageResponse is the Messages API response body.
type messageResponse struct {
	ID         string            `json:"id"`
	Model      string            `json:"model"`
	Content    []json.RawMessage `json:"content"` // contentBlocks, kept as they came
	StopReason string            `json:"stop_reason"`
	Usage      usage             `json:"usage"`
}

// contentBlock is a block of any type; the type field says which apply.
type contentBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	ID        string          `json:"id,omitempty"`          // tool_use
	Name      string          `json:"name,omitempty"`        // tool_use
	Input     json.RawMessage `json:"input,omitempty"`       // tool_use
	ToolUseID string          `json:"tool_use_id,omitempty"` // tool_result
	Content   string          `json:"content,omitempty"`     // tool_result
}

// usage counts tokens. input_tokens excludes cache writes and reads, so
// all three make up the prompt; output_tokens includes thinking.
type usage struct {
	InputTokens              int `json:"input_tokens"`
	CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
	CacheReadInputTokens     int `json:"cache_read_input_tokens"`
	OutputTokens             int `json:"output_tokens"`
}

// errorResponse is the body of a failed call, and of a stream error event.
type errorResponse struct {
	Error apiError `json:"error"`
}

type apiError struct {
	Type    string `json:"type"`
	Message string `json:"message"`
}

func (e apiError) refusal() providerhttp.Refusal {
	return providerhttp.Refusal{Kind: e.Type, Message: e.Message}
}

// readRefusal reads an error body; one that is not JSON, as from a proxy,
// says nothing.
func readRefusal(body []byte) providerhttp.Refusal {
	var failed errorResponse
	_ = json.Unmarshal(body, &failed)
	return failed.Error.refusal()
}

// toRequestBody translates a request. System messages, wherever they are, are
// joined into the top-level system field. replayed says whether the body
// holds thinking from an earlier answer.
func toRequestBody(request chat.Request, stream bool) (body messageRequest, replayed bool) {
	body = messageRequest{
		Model:         request.Model,
		MaxTokens:     request.MaxTokens,
		StopSequences: request.Stop,
		Tools:         toTools(request.Tools, stream),
		Stream:        stream,
	}
	if body.MaxTokens == 0 {
		body.MaxTokens = defaultMaxTokens
	}
	if len(request.Tools) > 0 && request.ToolChoice == chat.ToolChoiceNone {
		body.ToolChoice = &toolChoice{Type: "none"}
	}
	body.System, body.Messages, replayed = toMessages(request.Messages)
	if effort := toEffort(request.Reasoning); effort != "" {
		body.OutputConfig = &outputConfig{Effort: effort}
	}
	return body, replayed
}

// toMessages splits the conversation into the system prompt and the turns.
// The results of one message's tool calls go back in one user message.
func toMessages(conversation []chat.Message) (system string, messages []message, replayed bool) {
	var prompts []string
	var results []contentBlock
	for index, turn := range conversation {
		switch {
		case turn.Role == chat.RoleSystem:
			prompts = append(prompts, turn.Content)
		case turn.Role == chat.RoleTool:
			results = append(results, contentBlock{Type: blockToolResult, ToolUseID: turn.ToolCallID, Content: turn.Content})
			if index+1 == len(conversation) || conversation[index+1].Role != chat.RoleTool {
				messages = append(messages, message{Role: string(chat.RoleUser), Content: results})
				results = nil
			}
		case len(turn.ToolCalls) > 0:
			content, isReplay := toolCallContent(turn)
			replayed = replayed || isReplay
			messages = append(messages, message{Role: string(turn.Role), Content: content})
		default:
			messages = append(messages, message{Role: string(turn.Role), Content: turn.Content})
		}
	}
	return strings.Join(prompts, "\n\n"), messages, replayed
}

// toEffort maps the reasoning level; Anthropic has no minimal level, so
// minimal becomes low. The default sends nothing and lets the model choose.
func toEffort(reasoning chat.Reasoning) string {
	switch reasoning {
	case chat.ReasoningMinimal, chat.ReasoningLow:
		return "low"
	case chat.ReasoningMedium, chat.ReasoningHigh:
		return string(reasoning)
	case chat.ReasoningDefault:
	}
	return ""
}

// fromResponseBody translates a response; thinking blocks are not answer text.
func fromResponseBody(body messageResponse, requestedModel string) chat.Response {
	response := chat.Response{
		ID:           body.ID,
		Model:        body.Model,
		FinishReason: mapStopReason(body.StopReason),
		Usage:        body.Usage.toChat(),
	}
	if response.Model == "" {
		response.Model = requestedModel
	}
	response.Content, response.ToolCalls = answerOf(body.Content)
	return response
}

// toChat translates token counts. Anthropic does not report thinking
// tokens apart, so ReasoningTokens stays zero.
func (u usage) toChat() chat.Usage {
	return chat.Usage{
		PromptTokens:     u.InputTokens + u.CacheCreationInputTokens + u.CacheReadInputTokens,
		CompletionTokens: u.OutputTokens,
	}
}

// mapStopReason maps stop reasons; unknown ones count as a normal stop.
func mapStopReason(reason string) chat.FinishReason {
	switch reason {
	case "max_tokens", "model_context_window_exceeded":
		return chat.FinishLength
	case "refusal":
		return chat.FinishContentFilter
	case "tool_use":
		return chat.FinishToolCalls
	default:
		return chat.FinishStop
	}
}
