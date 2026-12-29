package anthropic

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/infra/sse"
)

// streamEvent holds the fields of every stream event type this adapter
// reads; the type field says which apply.
type streamEvent struct {
	Type         string           `json:"type"`
	Message      *messageResponse `json:"message"`       // message_start
	ContentBlock map[string]any   `json:"content_block"` // content_block_start
	Delta        streamDelta      `json:"delta"`         // content_block_delta, message_delta
	Usage        *usage           `json:"usage"`         // message_delta
	Error        apiError         `json:"error"`         // error
}

type streamDelta struct {
	Type        string `json:"type"` // text_delta, input_json_delta, thinking_delta, signature_delta
	Text        string `json:"text"`
	PartialJSON string `json:"partial_json"`
	Thinking    string `json:"thinking"`
	Signature   string `json:"signature"`
	StopReason  string `json:"stop_reason"` // message_delta
}

// Stream calls the Messages API with stream: true and sends the answer as
// it arrives. The config timeout bounds the wait for Anthropic to start
// answering, not the whole answer. An error before the stream starts is
// returned; one during it, including an error event, arrives as a final
// chunk with Err set. The channel closes when the answer finishes, fails
// or ctx is cancelled.
func (c *Client) Stream(ctx context.Context, request chat.Request) (<-chan chat.Chunk, error) {
	ctx, cancel := context.WithCancel(ctx)
	response, err := provider.StartStream(c.name, c.timeout, cancel, func() (*http.Response, error) {
		return c.send(ctx, request, true)
	})
	if err != nil {
		cancel()
		return nil, err
	}
	if response.StatusCode != http.StatusOK {
		defer cancel()
		defer func() { _ = response.Body.Close() }() // nothing to do if closing a read body fails
		return nil, c.statusError(response)
	}
	decoder := &streamDecoder{name: c.name, reader: sse.NewReader(response.Body)}
	stop := func() {
		_ = response.Body.Close() // nothing to do if closing a read body fails
		cancel()
	}
	return provider.Relay(ctx, c.name, decoder.next, stop), nil
}

// streamDecoder turns Anthropic events into chunks. The prompt's usage
// arrives in message_start and the stop reason with the output tokens in
// message_delta, which becomes the finishing chunk. The content is also put
// together again, to send back with the tool calls it holds.
type streamDecoder struct {
	name    string
	reader  *sse.Reader
	prompt  int
	content contentBuilder
}

func (d *streamDecoder) next() (chat.Chunk, bool, error) {
	raw, err := d.reader.Next()
	if err != nil {
		return chat.Chunk{}, false, err
	}
	var event streamEvent
	if err := json.Unmarshal([]byte(raw.Data), &event); err != nil {
		return chat.Chunk{}, false, fmt.Errorf("decode event: %w", err)
	}
	switch event.Type {
	case "message_start":
		if event.Message != nil {
			d.prompt = event.Message.Usage.toChat().PromptTokens
		}
	case "content_block_start":
		chunk, ok := d.content.start(event.ContentBlock)
		return chunk, ok, nil
	case "content_block_delta":
		chunk, ok := d.content.add(event.Delta)
		return chunk, ok, nil
	case "content_block_stop":
		chunk, ok := d.content.stop()
		return chunk, ok, nil
	case "message_delta":
		return d.finish(event)
	case "error":
		return chat.Chunk{}, false, d.eventError(event.Error)
	}
	return chat.Chunk{}, false, nil // pings, message_stop
}

// finish builds the finishing chunk from a message_delta. A message_delta
// without a stop reason sends nothing.
func (d *streamDecoder) finish(event streamEvent) (chat.Chunk, bool, error) {
	if event.Delta.StopReason == "" {
		return chat.Chunk{}, false, nil
	}
	usage := chat.Usage{PromptTokens: d.prompt}
	if event.Usage != nil {
		usage.CompletionTokens = event.Usage.OutputTokens
	}
	return chat.Chunk{
		ToolCalls: d.content.state(), FinishReason: mapStopReason(event.Delta.StopReason), Usage: &usage,
	}, true, nil
}

// eventError turns an error event into a *provider.Error. An event has no
// HTTP status, so retryability comes from the error type: overload,
// server and rate-limit errors are worth retrying elsewhere.
func (d *streamDecoder) eventError(apiErr apiError) error {
	retryable := false
	switch apiErr.Type {
	case "overloaded_error", "api_error", "rate_limit_error":
		retryable = true
	}
	return &provider.Error{
		Provider:  d.name,
		Retryable: retryable,
		Err:       fmt.Errorf("%w: %s", errAPI, apiErr.detail("stream error")),
	}
}

// contentBuilder puts streamed content blocks together again. Blocks stream
// one after the other, so only the last one grows.
type contentBuilder struct {
	blocks []map[string]any
	input  strings.Builder // the open tool_use block's arguments so far
	calls  int             // tool_use blocks so far
}

// start opens a block; a tool_use block starts a tool call.
func (b *contentBuilder) start(block map[string]any) (chat.Chunk, bool) {
	b.blocks = append(b.blocks, block)
	b.input.Reset()
	if block["type"] != blockToolUse {
		return chat.Chunk{}, false
	}
	b.calls++
	id, _ := block["id"].(string)
	name, _ := block["name"].(string)
	return b.toolCall(chat.ToolCall{ID: id, Name: name}), true
}

// add grows the open block. Thinking is kept but sends nothing.
func (b *contentBuilder) add(delta streamDelta) (chat.Chunk, bool) {
	switch delta.Type {
	case "text_delta":
		b.grow("text", delta.Text)
		return chat.Chunk{Delta: delta.Text}, delta.Text != ""
	case "input_json_delta":
		b.input.WriteString(delta.PartialJSON)
		return b.toolCall(chat.ToolCall{Arguments: delta.PartialJSON}), delta.PartialJSON != ""
	case "thinking_delta":
		b.grow("thinking", delta.Thinking)
	case "signature_delta":
		b.grow("signature", delta.Signature)
	}
	return chat.Chunk{}, false
}

// stop closes the open block. A tool called with no arguments has streamed
// none; its call gets an empty object, so arguments are always JSON.
func (b *contentBuilder) stop() (chat.Chunk, bool) {
	if len(b.blocks) == 0 || b.blocks[len(b.blocks)-1]["type"] != blockToolUse {
		return chat.Chunk{}, false
	}
	const none = "{}"
	arguments, empty := b.input.String(), b.input.Len() == 0
	if empty {
		arguments = none
	}
	b.blocks[len(b.blocks)-1]["input"] = json.RawMessage(arguments)
	return b.toolCall(chat.ToolCall{Arguments: none}), empty
}

// grow appends text to a field of the open block.
func (b *contentBuilder) grow(field, text string) {
	if len(b.blocks) == 0 {
		return
	}
	open := b.blocks[len(b.blocks)-1]
	before, _ := open[field].(string)
	open[field] = before + text
}

// toolCall is a chunk with a piece of the open call.
func (b *contentBuilder) toolCall(piece chat.ToolCall) chat.Chunk {
	return chat.Chunk{ToolCalls: []chat.ToolCallDelta{{Index: b.calls - 1, ToolCall: piece}}}
}

// state is the last piece of the first call: the state to send back with
// it, if there is any. Arguments cut short are not JSON and leave none.
func (b *contentBuilder) state() []chat.ToolCallDelta {
	encoded, err := json.Marshal(b.blocks)
	if err != nil {
		return nil
	}
	var blocks []json.RawMessage
	if json.Unmarshal(encoded, &blocks) != nil {
		return nil
	}
	_, calls := answerOf(blocks)
	if len(calls) == 0 || calls[0].State == "" {
		return nil
	}
	return []chat.ToolCallDelta{{State: calls[0].State}}
}
