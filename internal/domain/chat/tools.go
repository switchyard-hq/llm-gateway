package chat

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
)

// MaxTools is the most tools a request may offer; it is the smallest limit
// among supported providers (OpenAI allows 128).
const MaxTools = 128

const (
	// ToolChoiceAuto lets the model decide whether to call a tool.
	ToolChoiceAuto ToolChoice = ""
	// ToolChoiceNone keeps the model from calling any tool.
	ToolChoiceNone ToolChoice = "none"
)

// invalidArgumentsKey holds arguments that are not a JSON object, for the
// providers that take nothing else.
const invalidArgumentsKey = "INVALID_JSON"

// Tool errors returned by Request.Validate, wrapped with the field they concern.
var (
	ErrTooManyTools      = errors.New("too many tools")
	ErrInvalidToolName   = errors.New("name must be 1 to 64 letters, digits, underscores or dashes")
	ErrDuplicateTool     = errors.New("another tool has this name")
	ErrInvalidParameters = errors.New(`parameters must be a JSON schema of "type": "object"`)
	ErrInvalidToolCallID = errors.New("id must be 1 to 40 letters, digits, underscores or dashes, unique in its message")
	ErrMisplacedToolCall = errors.New("only an assistant message can call tools")
	ErrUnansweredCall    = errors.New("every tool call needs a tool message with its result right after it")
	ErrUnknownToolCallID = errors.New("no call of the assistant message before it is waiting for this result")
)

// Every provider takes names and IDs of these forms; some refuse others.
var (
	toolNamePattern   = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
	toolCallIDPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,40}$`)
)

// Tool is a function the model may ask the application to run. Parameters
// is the JSON schema of its arguments.
type Tool struct {
	Name        string
	Description string
	Parameters  json.RawMessage
}

// ToolChoice says whether the model may call the tools it is offered.
type ToolChoice string

// ToolCall is the model asking for a tool to be run. Arguments is JSON text
// as the model wrote it: it may be cut short or not match the tool's schema.
type ToolCall struct {
	ID        string
	Name      string
	Arguments string
	// State is what the provider that made the call wants back with it,
	// such as its encrypted reasoning. Only that provider's adapter reads
	// it; without it the conversation goes on, minus that reasoning.
	State string
}

// ToolCallDelta is a piece of a streamed tool call. Pieces with the same
// Index are one call: the first names it, and Arguments add up.
type ToolCallDelta struct {
	ToolCall

	Index int
}

// ValidToolCallID reports whether every provider takes id.
func ValidToolCallID(id string) bool { return toolCallIDPattern.MatchString(id) }

// ArgumentsObject is the arguments as a JSON object: empty when there are
// none, and holding the text as it is when it is not an object.
func (c ToolCall) ArgumentsObject() json.RawMessage {
	arguments := bytes.TrimSpace([]byte(c.Arguments))
	if len(arguments) == 0 {
		return json.RawMessage(`{}`)
	}
	if arguments[0] == '{' && json.Valid(arguments) {
		return arguments
	}
	wrapped, err := json.Marshal(map[string]string{invalidArgumentsKey: c.Arguments})
	if err != nil {
		return json.RawMessage(`{}`) // cannot happen: a map of strings always encodes
	}
	return wrapped
}

// validateTools reports what is wrong with the tools the request offers.
func (r Request) validateTools() []error {
	var errs []error
	if len(r.Tools) > MaxTools {
		errs = append(errs, fmt.Errorf("tools has %d, at most %d: %w", len(r.Tools), MaxTools, ErrTooManyTools))
	}
	names := make(map[string]bool, len(r.Tools))
	for index, tool := range r.Tools {
		if err := tool.validate(); err != nil {
			errs = append(errs, fmt.Errorf("tools[%d] %q: %w", index, tool.Name, err))
		}
		if names[tool.Name] {
			errs = append(errs, fmt.Errorf("tools[%d] %q: %w", index, tool.Name, ErrDuplicateTool))
		}
		names[tool.Name] = true
	}
	return errs
}

// validate checks the tool's name and that its parameters are an object's schema.
func (t Tool) validate() error {
	if !toolNamePattern.MatchString(t.Name) {
		return ErrInvalidToolName
	}
	var schema struct {
		Type any `json:"type"`
	}
	if json.Unmarshal(t.Parameters, &schema) != nil || schema.Type != "object" {
		return ErrInvalidParameters
	}
	return nil
}

// validateToolCalls checks that the results of an assistant message's calls
// come right after it, one for each, as some providers insist.
func (r Request) validateToolCalls() []error {
	var errs []error
	waiting := map[string]bool{} // the IDs of the calls with no result yet
	for index, message := range r.Messages {
		if message.Role == RoleTool {
			if !waiting[message.ToolCallID] {
				errs = append(errs, fmt.Errorf("messages[%d].tool_call_id %q: %w",
					index, message.ToolCallID, ErrUnknownToolCallID))
			}
			delete(waiting, message.ToolCallID)
			continue
		}
		if len(waiting) > 0 {
			errs = append(errs, fmt.Errorf("messages[%d]: %w", index, ErrUnansweredCall))
			clear(waiting)
		}
		if err := message.startCalls(waiting); err != nil {
			errs = append(errs, fmt.Errorf("messages[%d].%w", index, err))
		}
	}
	if len(waiting) > 0 {
		errs = append(errs, fmt.Errorf("messages: %w", ErrUnansweredCall))
	}
	return errs
}

// startCalls checks the message's tool calls and adds their IDs to waiting.
// Its error starts with the field at fault.
func (m Message) startCalls(waiting map[string]bool) error {
	if len(m.ToolCalls) > 0 && m.Role != RoleAssistant {
		return fmt.Errorf("tool_calls: %w", ErrMisplacedToolCall)
	}
	for index, call := range m.ToolCalls {
		if !ValidToolCallID(call.ID) || waiting[call.ID] {
			return fmt.Errorf("tool_calls[%d].id: %w", index, ErrInvalidToolCallID)
		}
		if !toolNamePattern.MatchString(call.Name) {
			return fmt.Errorf("tool_calls[%d]: %w", index, ErrInvalidToolName)
		}
		waiting[call.ID] = true
	}
	return nil
}
