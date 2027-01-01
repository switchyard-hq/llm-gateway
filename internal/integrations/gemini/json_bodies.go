package gemini

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/infra/providerhttp"
)

// Gemini's names for the two conversation roles; system messages go to
// systemInstruction instead.
const (
	roleUser  = "user"
	roleModel = "model"
)

const (
	// skipSignatureCheck stands in for the signature of a call Gemini did not make.
	// Without one Gemini 3 refuses the request (thought signatures docs, 2026-12).
	skipSignatureCheck = "skip_thought_signature_validator"
	// resultKey holds a tool's result, which must be sent as an object.
	resultKey = "output"
)

// errUnusableCall reports an answer Gemini gave up on because the model
// wrote a tool call that cannot be read; trying again may well work.
var errUnusableCall = errors.New("the model wrote an unusable tool call")

const (
	// retryInfoType marks the error detail that says how long to wait.
	retryInfoType = "type.googleapis.com/google.rpc.RetryInfo"
	// reasonInvalidKey is the error detail's reason when the API key is refused.
	reasonInvalidKey = "API_KEY_INVALID"
)

// generateRequest is the generateContent request body.
type generateRequest struct {
	Contents          []content         `json:"contents"`
	SystemInstruction *content          `json:"systemInstruction,omitempty"`
	GenerationConfig  *generationConfig `json:"generationConfig,omitempty"`
	Tools             []toolSet         `json:"tools,omitempty"`
	ToolConfig        *toolConfig       `json:"toolConfig,omitempty"`
}

type toolSet struct {
	FunctionDeclarations []functionDeclaration `json:"functionDeclarations"`
}

type functionDeclaration struct {
	Name                 string          `json:"name"`
	Description          string          `json:"description"`
	ParametersJSONSchema json.RawMessage `json:"parametersJsonSchema"`
}

type toolConfig struct {
	FunctionCallingConfig functionCallingConfig `json:"functionCallingConfig"`
}

type functionCallingConfig struct {
	Mode string `json:"mode"`
}

type content struct {
	Role  string `json:"role,omitempty"`
	Parts []part `json:"parts"`
}

// part holds one of Text, FunctionCall and FunctionResponse. Text is a
// pointer because an empty text must still be sent.
type part struct {
	Text             *string           `json:"text,omitempty"`
	Thought          bool              `json:"thought,omitempty"`
	ThoughtSignature string            `json:"thoughtSignature,omitempty"`
	FunctionCall     *functionCall     `json:"functionCall,omitempty"`
	FunctionResponse *functionResponse `json:"functionResponse,omitempty"`
}

type functionCall struct {
	ID   string          `json:"id,omitempty"`
	Name string          `json:"name"`
	Args json.RawMessage `json:"args,omitempty"`
}

type functionResponse struct {
	ID       string            `json:"id"`
	Name     string            `json:"name"`
	Response map[string]string `json:"response"`
}

// generationConfig holds the sampling options. MaxOutputTokens caps thinking
// and answer tokens together (Gemini thinking docs, 2026-12): a low cap can
// cut the answer short while the thinking is still billed.
type generationConfig struct {
	MaxOutputTokens int             `json:"maxOutputTokens,omitempty"`
	Temperature     *float64        `json:"temperature,omitempty"`
	TopP            *float64        `json:"topP,omitempty"`
	StopSequences   []string        `json:"stopSequences,omitempty"`
	ThinkingConfig  *thinkingConfig `json:"thinkingConfig,omitempty"`
}

type thinkingConfig struct {
	ThinkingLevel string `json:"thinkingLevel"`
}

// generateResponse is the generateContent response body.
type generateResponse struct {
	ResponseID     string          `json:"responseId"`
	ModelVersion   string          `json:"modelVersion"`
	Candidates     []candidate     `json:"candidates"`
	PromptFeedback *promptFeedback `json:"promptFeedback"`
	UsageMetadata  usageMetadata   `json:"usageMetadata"`
}

type candidate struct {
	Content      content `json:"content"`
	FinishReason string  `json:"finishReason"`
}

type promptFeedback struct {
	BlockReason string `json:"blockReason"`
}

type usageMetadata struct {
	PromptTokenCount     int `json:"promptTokenCount"`
	CandidatesTokenCount int `json:"candidatesTokenCount"`
	ThoughtsTokenCount   int `json:"thoughtsTokenCount"`
}

// errorResponse is the google.rpc.Status body of a failed call.
type errorResponse struct {
	Error struct {
		Message string        `json:"message"`
		Status  string        `json:"status"`
		Details []errorDetail `json:"details"`
	} `json:"error"`
}

type errorDetail struct {
	Type       string `json:"@type"`
	RetryDelay string `json:"retryDelay"` // a protobuf Duration such as "17s"
	Reason     string `json:"reason"`
}

// retryDelay returns the wait a RetryInfo detail asks for, zero if none.
func (e errorResponse) retryDelay() time.Duration {
	for _, detail := range e.Error.Details {
		if detail.Type != retryInfoType {
			continue
		}
		if delay, err := time.ParseDuration(detail.RetryDelay); err == nil && delay > 0 {
			return delay
		}
	}
	return 0
}

// keyStatus is 401 for a bad API key, to which Gemini answers 400 as if the
// request were wrong; otherwise zero.
func (e errorResponse) keyStatus() int {
	for _, detail := range e.Error.Details {
		if detail.Reason == reasonInvalidKey {
			return http.StatusUnauthorized
		}
	}
	return 0
}

// readRefusal reads an error body; one that is not JSON, as from a proxy,
// says nothing.
func readRefusal(body []byte) providerhttp.Refusal {
	var failed errorResponse
	_ = json.Unmarshal(body, &failed)
	return providerhttp.Refusal{
		Status: failed.keyStatus(), Kind: failed.Error.Status, Message: failed.Error.Message, RetryAfter: failed.retryDelay(),
	}
}

// toRequestBody translates a chat request into a generateContent body.
func toRequestBody(request chat.Request) generateRequest {
	var body generateRequest
	var system []part
	results := map[string]*part{} // by call ID, where each tool result goes
	for _, message := range request.Messages {
		switch message.Role {
		case chat.RoleSystem:
			system = append(system, textPart(message.Content))
		case chat.RoleUser:
			body.Contents = append(body.Contents, content{Role: roleUser, Parts: []part{textPart(message.Content)}})
		case chat.RoleAssistant:
			body.Contents = append(body.Contents, content{Role: roleModel, Parts: toParts(message)})
			if len(message.ToolCalls) > 0 {
				body.Contents = append(body.Contents, content{Role: roleUser, Parts: resultParts(message.ToolCalls, results)})
			}
		case chat.RoleTool:
			if result, ok := results[message.ToolCallID]; ok {
				result.FunctionResponse.Response = map[string]string{resultKey: message.Content}
			}
		}
	}
	if len(system) > 0 {
		body.SystemInstruction = &content{Parts: system}
	}
	body.GenerationConfig = toGenerationConfig(request)
	body.Tools, body.ToolConfig = toTools(request)
	return body
}

func textPart(text string) part { return part{Text: &text} }

// toParts is an assistant message's text and tool calls. The first call
// needs a signature: its own, or a stand-in if Gemini did not make it.
func toParts(message chat.Message) []part {
	var parts []part
	if message.Content != "" || len(message.ToolCalls) == 0 {
		parts = append(parts, textPart(message.Content))
	}
	for index, call := range message.ToolCalls {
		signature, signed := provider.DecodeState(Type, call.State)
		if !signed && index == 0 {
			signature = []byte(skipSignatureCheck)
		}
		parts = append(parts, part{
			FunctionCall:     &functionCall{ID: call.ID, Name: call.Name, Args: call.ArgumentsObject()},
			ThoughtSignature: string(signature),
		})
	}
	return parts
}

// resultParts makes room for the results of calls, in the order of the
// calls as Gemini wants them, and notes in results where each one goes.
func resultParts(calls []chat.ToolCall, results map[string]*part) []part {
	parts := make([]part, len(calls))
	for index, call := range calls {
		parts[index].FunctionResponse = &functionResponse{ID: call.ID, Name: call.Name}
		results[call.ID] = &parts[index]
	}
	return parts
}

// toTools translates the tools offered and whether they may be called.
// Gemini insists on a description; a tool without one gets its name.
func toTools(request chat.Request) ([]toolSet, *toolConfig) {
	if len(request.Tools) == 0 {
		return nil, nil
	}
	declarations := make([]functionDeclaration, 0, len(request.Tools))
	for _, tool := range request.Tools {
		declarations = append(declarations, functionDeclaration{
			Name: tool.Name, Description: cmp.Or(tool.Description, tool.Name), ParametersJSONSchema: tool.Parameters,
		})
	}
	var config *toolConfig
	if request.ToolChoice == chat.ToolChoiceNone {
		config = &toolConfig{FunctionCallingConfig: functionCallingConfig{Mode: "NONE"}}
	}
	return []toolSet{{FunctionDeclarations: declarations}}, config
}

// toGenerationConfig returns nil when the request sets no option, so Gemini
// applies its own defaults.
func toGenerationConfig(request chat.Request) *generationConfig {
	config := generationConfig{
		MaxOutputTokens: request.MaxTokens,
		Temperature:     request.Temperature,
		TopP:            request.TopP,
		StopSequences:   request.Stop,
	}
	if request.Reasoning != chat.ReasoningDefault {
		config.ThinkingConfig = &thinkingConfig{ThinkingLevel: strings.ToUpper(string(request.Reasoning))}
	}
	if config.MaxOutputTokens == 0 && config.Temperature == nil && config.TopP == nil &&
		len(config.StopSequences) == 0 && config.ThinkingConfig == nil {
		return nil
	}
	return &config
}

// fromResponseBody translates a generateContent response. A prompt Gemini blocked
// arrives with no candidates and becomes an empty content_filter answer.
func fromResponseBody(body generateResponse, requestedModel string) (chat.Response, error) {
	response := chat.Response{
		ID:    body.ResponseID,
		Model: body.ModelVersion,
		Usage: toUsage(body.UsageMetadata),
	}
	if response.Model == "" {
		response.Model = requestedModel
	}
	if len(body.Candidates) == 0 {
		response.FinishReason = chat.FinishContentFilter
		return response, nil
	}
	first := body.Candidates[0]
	response.Content = answerText(first.Content.Parts)
	response.ToolCalls = toolCalls(first.Content.Parts)
	reason, err := mapFinishReason(first.FinishReason, len(response.ToolCalls) > 0)
	response.FinishReason = reason
	return response, err
}

// toUsage counts thinking tokens as output, as Gemini bills them.
func toUsage(usage usageMetadata) chat.Usage {
	return chat.Usage{
		PromptTokens:     usage.PromptTokenCount,
		CompletionTokens: usage.CandidatesTokenCount + usage.ThoughtsTokenCount,
		ReasoningTokens:  usage.ThoughtsTokenCount,
	}
}

// answerText joins the text parts, skipping the model's thoughts.
func answerText(parts []part) string {
	var text strings.Builder
	for _, p := range parts {
		if !p.Thought && p.Text != nil {
			text.WriteString(*p.Text)
		}
	}
	return text.String()
}

// toolCalls reads the calls in parts, each with its signature if it has one.
func toolCalls(parts []part) []chat.ToolCall {
	var calls []chat.ToolCall
	for _, piece := range parts {
		if piece.FunctionCall == nil {
			continue
		}
		call := chat.ToolCall{ID: provider.ToolCallID(piece.FunctionCall.ID), Name: piece.FunctionCall.Name}
		call.Arguments = string(chat.ToolCall{Arguments: string(piece.FunctionCall.Args)}.ArgumentsObject())
		if piece.ThoughtSignature != "" {
			call.State = provider.EncodeState(Type, []byte(piece.ThoughtSignature))
		}
		calls = append(calls, call)
	}
	return calls
}

// mapFinishReason maps Gemini's finish reasons; unknown ones count as a
// normal stop. Gemini has none for "called a tool": called says so.
func mapFinishReason(reason string, called bool) (chat.FinishReason, error) {
	switch reason {
	case "MAX_TOKENS":
		return chat.FinishLength, nil
	case "SAFETY", "RECITATION", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII":
		return chat.FinishContentFilter, nil
	case "MALFORMED_FUNCTION_CALL", "UNEXPECTED_TOOL_CALL":
		return "", fmt.Errorf("%w: %s", errUnusableCall, reason)
	}
	if called {
		return chat.FinishToolCalls, nil
	}
	return chat.FinishStop, nil
}
