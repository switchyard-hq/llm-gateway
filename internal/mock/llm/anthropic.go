package llm

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/switchyard-hq/go-service-kit/httpapi"
)

// The Messages API's content block types the mock knows.
const (
	blockText       = "text"
	blockThinking   = "thinking"
	blockToolUse    = "tool_use"
	blockToolResult = "tool_result"
)

// Reasons the Messages API refuses a conversation.
var (
	errThinkingChanged  = errors.New("thinking blocks must stay as they were, after an unchanged conversation")
	errToolUseNoResults = errors.New("each tool_use block must have a tool_result block in the next message")
)

// anthropicRequest is the part of a Messages body the mock reads.
type anthropicRequest struct {
	Model    string             `json:"model"`
	System   string             `json:"system"`
	Messages []anthropicMessage `json:"messages"`
	Tools    []struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		InputSchema json.RawMessage `json:"input_schema"`
	} `json:"tools"`
	ToolChoice struct {
		Type string `json:"type"`
	} `json:"tool_choice"`
	Stream bool `json:"stream"`
}

type anthropicMessage struct {
	Role    string          `json:"role"`
	Content anthropicBlocks `json:"content"`
}

// anthropicBlocks is a message's content; a string counts as one text block.
type anthropicBlocks []anthropicBlock

type anthropicBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	Thinking  string          `json:"thinking,omitempty"`
	Signature string          `json:"signature,omitempty"`
	ID        string          `json:"id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	ToolUseID string          `json:"tool_use_id,omitempty"`
	Content   string          `json:"content,omitempty"`
}

type anthropicResponse struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	Role       string          `json:"role"`
	Model      string          `json:"model"`
	Content    anthropicBlocks `json:"content"`
	StopReason string          `json:"stop_reason,omitempty"`
	Usage      anthropicUsage  `json:"usage"`
}

type anthropicUsage struct {
	InputTokens  int `json:"input_tokens"`
	OutputTokens int `json:"output_tokens"`
}

// anthropicEvent is one stream event; its type says which fields apply.
type anthropicEvent struct {
	Type         string             `json:"type"`
	Index        int                `json:"index"`
	Message      *anthropicResponse `json:"message,omitempty"`
	ContentBlock *anthropicBlock    `json:"content_block,omitempty"`
	Delta        *anthropicDelta    `json:"delta,omitempty"`
	Usage        *anthropicUsage    `json:"usage,omitempty"`
}

type anthropicDelta struct {
	Type        string `json:"type,omitempty"`
	Text        string `json:"text,omitempty"`
	PartialJSON string `json:"partial_json,omitempty"`
	Signature   string `json:"signature,omitempty"`
	StopReason  string `json:"stop_reason,omitempty"`
}

// UnmarshalJSON reads a string or a list of blocks.
func (b *anthropicBlocks) UnmarshalJSON(data []byte) error {
	var text string
	if json.Unmarshal(data, &text) == nil {
		*b = anthropicBlocks{{Type: blockText, Text: text}}
		return nil
	}
	var blocks []anthropicBlock
	if err := json.Unmarshal(data, &blocks); err != nil {
		return fmt.Errorf("content: %w", err)
	}
	*b = blocks
	return nil
}

// handleAnthropic serves POST /v1/messages.
func (s *Server) handleAnthropic(w http.ResponseWriter, r *http.Request) {
	var body anthropicRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid json: "+err.Error(), http.StatusBadRequest)
		return
	}
	admitted := s.admit(w, r, body.Model, writeAnthropicError)
	if !admitted.proceed {
		return
	}
	if err := body.check(); err != nil {
		writeAnthropicErrorMessage(w, http.StatusBadRequest, err.Error())
		return
	}
	asked := body.conversation()
	reply := s.answerTo(asked, admitted.sequence)
	response := anthropicResponse{
		ID: fmt.Sprintf("msg_mock_%d", admitted.sequence), Type: "message", Role: roleAssistant, Model: body.Model,
		Content: body.blocks(reply), StopReason: "end_turn",
		Usage: anthropicUsage{InputTokens: tokens(asked.prompt), OutputTokens: reply.tokens()},
	}
	if len(reply.calls) > 0 {
		response.StopReason = blockToolUse
	}
	if body.Stream {
		s.streamEvents(w, r, admitted.fault, anthropicEvents(response), false)
		return
	}
	httpapi.WriteJSON(w, http.StatusOK, response)
}

// check refuses what the real API refuses: tool calls without results, and
// thinking sent back altered or after an altered conversation.
func (r anthropicRequest) check() error {
	var waiting []string // the IDs of the calls the next message must answer
	for index, message := range r.Messages {
		if !message.answers(waiting) {
			return errToolUseNoResults
		}
		signature := r.signature(index)
		waiting = nil
		for _, block := range message.Content {
			if block.Type == blockThinking && block.Signature != signature {
				return errThinkingChanged
			}
			if block.Type == blockToolUse {
				waiting = append(waiting, block.ID)
			}
		}
	}
	if len(waiting) > 0 {
		return errToolUseNoResults
	}
	return nil
}

// answers reports whether the message starts with the result of each call,
// in any order.
func (m anthropicMessage) answers(calls []string) bool {
	if len(m.Content) < len(calls) {
		return false
	}
	results := m.Content[:len(calls)]
	for _, id := range calls {
		if !slices.ContainsFunc(results, func(block anthropicBlock) bool { return block.ToolUseID == id }) {
			return false
		}
	}
	return true
}

// signature ties thinking to everything before it: the system prompt, the
// tools and the first messages.
func (r anthropicRequest) signature(messages int) string {
	before, err := json.Marshal([]any{r.System, r.Tools, r.Messages[:messages]})
	if err != nil {
		return "" // what was decoded always encodes
	}
	sum := sha256.Sum256(before)
	return hex.EncodeToString(sum[:])
}

func (r anthropicRequest) conversation() conversation {
	var asked conversation
	prompt := []string{r.System}
	for _, message := range r.Messages {
		asked.toolResults = nil
		for _, block := range message.Content {
			prompt = append(prompt, block.Text, block.Content)
			switch {
			case block.Type == blockToolResult:
				asked.toolResults = append(asked.toolResults, block.Content)
			case message.Role == roleUser:
				asked.question = block.Text
			}
		}
	}
	asked.prompt = strings.Join(prompt, "")
	if r.ToolChoice.Type != choiceNone {
		for _, tool := range r.Tools {
			asked.toolNames = append(asked.toolNames, tool.Name)
		}
	}
	return asked
}

// blocks is the reply as content; the mock thinks before it calls tools.
func (r anthropicRequest) blocks(reply answer) anthropicBlocks {
	if len(reply.calls) == 0 {
		return anthropicBlocks{{Type: blockText, Text: reply.text}}
	}
	blocks := anthropicBlocks{{Type: blockThinking, Signature: r.signature(len(r.Messages))}}
	for _, call := range reply.calls {
		blocks = append(blocks, anthropicBlock{
			Type: blockToolUse, ID: call.id, Name: call.name, Input: json.RawMessage(call.arguments),
		})
	}
	return blocks
}

// anthropicEvents is response as stream events.
func anthropicEvents(response anthropicResponse) []any {
	started := response
	started.Content, started.StopReason, started.Usage.OutputTokens = anthropicBlocks{}, "", 0
	events := []any{anthropicEvent{Type: "message_start", Message: &started}}
	for index, block := range response.Content {
		opened, deltas := block.stream()
		events = append(events, anthropicEvent{Type: "content_block_start", Index: index, ContentBlock: &opened})
		for _, delta := range deltas {
			events = append(events, anthropicEvent{Type: "content_block_delta", Index: index, Delta: &delta})
		}
		events = append(events, anthropicEvent{Type: "content_block_stop", Index: index})
	}
	return append(events,
		anthropicEvent{
			Type: "message_delta", Delta: &anthropicDelta{StopReason: response.StopReason}, Usage: &response.Usage,
		},
		anthropicEvent{Type: "message_stop"})
}

// stream is the block as it opens, and the deltas that fill it.
func (b anthropicBlock) stream() (anthropicBlock, []anthropicDelta) {
	opened := anthropicBlock{Type: b.Type}
	var deltas []anthropicDelta
	switch b.Type {
	case blockText:
		for _, word := range pieces(b.Text) {
			deltas = append(deltas, anthropicDelta{Type: "text_delta", Text: word})
		}
	case blockThinking:
		deltas = append(deltas, anthropicDelta{Type: "signature_delta", Signature: b.Signature})
	case blockToolUse:
		opened.ID, opened.Name, opened.Input = b.ID, b.Name, json.RawMessage(`{}`)
		for _, piece := range pieces(string(b.Input)) {
			deltas = append(deltas, anthropicDelta{Type: "input_json_delta", PartialJSON: piece})
		}
	}
	return opened, deltas
}
