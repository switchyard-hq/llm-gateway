// Package chat is the provider-neutral model of a chat completion: the
// request an application sends, the response or stream chunks it gets back,
// and the token usage that budgets are charged for. Provider adapters
// translate to and from these types.
package chat

import (
	"errors"
	"fmt"
)

// The highest values OpenAI's API accepts; the lowest are 0.
const (
	maxTemperature = 2
	maxTopP        = 1
)

// MaxStopSequences is the most stop sequences a request may carry; it is the
// smallest limit among supported providers (OpenAI allows 4).
const MaxStopSequences = 4

// The roles a message can have.
const (
	RoleSystem    Role = "system"
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	RoleTool      Role = "tool"
)

// The reasoning levels, from least to most thinking.
const (
	ReasoningDefault Reasoning = ""
	ReasoningMinimal Reasoning = "minimal"
	ReasoningLow     Reasoning = "low"
	ReasoningMedium  Reasoning = "medium"
	ReasoningHigh    Reasoning = "high"
)

// The finish reasons every provider's own reasons are mapped to.
const (
	FinishStop          FinishReason = "stop"
	FinishLength        FinishReason = "length"
	FinishContentFilter FinishReason = "content_filter"
	FinishToolCalls     FinishReason = "tool_calls"
)

// Validation errors returned by Request.Validate, wrapped with the field they concern.
var (
	ErrNoMessages         = errors.New("at least one message is required")
	ErrInvalidRole        = errors.New("role must be system, user, assistant or tool")
	ErrInvalidMaxTokens   = errors.New("max tokens must not be negative")
	ErrInvalidTemperature = errors.New("temperature must be from 0 to 2")
	ErrInvalidTopP        = errors.New("top_p must be from 0 to 1")
	ErrTooManyStops       = errors.New("too many stop sequences")
	ErrInvalidReasoning   = errors.New("reasoning must be minimal, low, medium or high")
)

// Role says who wrote a message.
type Role string

// Message is one turn of the conversation. An assistant message may call
// tools; the tool messages after it carry their results.
type Message struct {
	Role       Role
	Content    string
	ToolCalls  []ToolCall
	ToolCallID string // on a tool message: the call it answers
}

// Reasoning is how much a model may think before answering. The empty value
// leaves the provider's default.
type Reasoning string

// Request is a chat completion request. Zero MaxTokens and nil Temperature or
// TopP leave the provider's defaults.
type Request struct {
	Model       string
	Messages    []Message
	MaxTokens   int
	Temperature *float64
	TopP        *float64
	Stop        []string
	Reasoning   Reasoning
	Tools       []Tool
	ToolChoice  ToolChoice
}

// FinishReason says why the model stopped generating.
type FinishReason string

// Usage is the token count of one completion. CompletionTokens includes
// ReasoningTokens, because providers bill thinking as output.
type Usage struct {
	PromptTokens     int
	CompletionTokens int
	ReasoningTokens  int
}

// Response is a complete, non-streamed answer: text, tool calls or both.
type Response struct {
	ID           string
	Model        string
	Content      string
	ToolCalls    []ToolCall
	FinishReason FinishReason
	Usage        Usage
}

// Chunk is one piece of a streamed answer. The last chunk carries the
// FinishReason and, when the provider reports it, Usage. A chunk with Err set
// ends the stream with that error.
type Chunk struct {
	Delta        string
	ToolCalls    []ToolCallDelta
	FinishReason FinishReason
	Usage        *Usage
	Err          error
}

// Valid reports whether r is one of the reasoning levels or the default.
func (r Reasoning) Valid() bool {
	switch r {
	case ReasoningDefault, ReasoningMinimal, ReasoningLow, ReasoningMedium, ReasoningHigh:
		return true
	default:
		return false
	}
}

// valid reports whether r is one of the known roles.
func (r Role) valid() bool {
	return r == RoleSystem || r == RoleUser || r == RoleAssistant || r == RoleTool
}

// Validate reports every rule the request breaks, joined into one error;
// each wraps one of the Err* sentinels and names the field.
func (r Request) Validate() error {
	var errs []error
	if len(r.Messages) == 0 {
		errs = append(errs, fmt.Errorf("messages: %w", ErrNoMessages))
	}
	for i, message := range r.Messages {
		if !message.Role.valid() {
			errs = append(errs, fmt.Errorf("messages[%d].role %q: %w", i, message.Role, ErrInvalidRole))
		}
	}
	if r.MaxTokens < 0 {
		errs = append(errs, fmt.Errorf("max_tokens %d: %w", r.MaxTokens, ErrInvalidMaxTokens))
	}
	errs = append(errs, r.validateSampling()...)
	if !r.Reasoning.Valid() {
		errs = append(errs, fmt.Errorf("reasoning %q: %w", r.Reasoning, ErrInvalidReasoning))
	}
	if len(r.Stop) > MaxStopSequences {
		errs = append(errs, fmt.Errorf("stop has %d, at most %d: %w", len(r.Stop), MaxStopSequences, ErrTooManyStops))
	}
	errs = append(errs, r.validateTools()...)
	errs = append(errs, r.validateToolCalls()...)
	return errors.Join(errs...)
}

// validateSampling keeps temperature and top_p in OpenAI's ranges, whichever
// provider answers.
func (r Request) validateSampling() []error {
	var errs []error
	if r.Temperature != nil && (*r.Temperature < 0 || *r.Temperature > maxTemperature) {
		errs = append(errs, fmt.Errorf("temperature %g: %w", *r.Temperature, ErrInvalidTemperature))
	}
	if r.TopP != nil && (*r.TopP < 0 || *r.TopP > maxTopP) {
		errs = append(errs, fmt.Errorf("top_p %g: %w", *r.TopP, ErrInvalidTopP))
	}
	return errs
}

// Total is the number of tokens billed: prompt plus completion.
func (u Usage) Total() int { return u.PromptTokens + u.CompletionTokens }
