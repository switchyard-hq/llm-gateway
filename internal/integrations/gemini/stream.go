package gemini

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/infra/sse"
)

// streamCall is the streaming method, asking for server-sent events.
const streamCall = "streamGenerateContent?alt=sse"

// Stream calls streamGenerateContent and sends the answer as it arrives.
// The config timeout bounds the wait for Gemini to start answering, not
// the whole answer. An error before the stream starts is returned; one
// during it arrives as a final chunk with Err set. The channel closes when
// the answer finishes, fails or ctx is cancelled.
func (c *Client) Stream(ctx context.Context, request chat.Request) (<-chan chat.Chunk, error) {
	ctx, cancel := context.WithCancel(ctx)
	response, err := provider.StartStream(c.name, c.timeout, cancel, func() (*http.Response, error) {
		return c.post(ctx, request.Model, streamCall, toWire(request))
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
	decoder := &streamDecoder{client: c, reader: sse.NewReader(response.Body)}
	stop := func() {
		_ = response.Body.Close() // nothing to do if closing a read body fails
		cancel()
	}
	return provider.Relay(ctx, c.name, decoder.next, stop), nil
}

// streamDecoder turns Gemini events into chunks, numbering the tool calls.
type streamDecoder struct {
	client *Client
	reader *sse.Reader
	calls  int // tool calls so far
}

// next reads and translates the next event.
func (d *streamDecoder) next() (chat.Chunk, bool, error) {
	event, err := d.reader.Next()
	if err != nil {
		return chat.Chunk{}, false, err
	}
	var wire generateResponse
	if err := json.Unmarshal([]byte(event.Data), &wire); err != nil {
		return chat.Chunk{}, false, fmt.Errorf("decode event: %w", err)
	}
	return d.chunk(wire)
}

// chunk translates one streamed event. Events with no answer and no finish
// reason (thoughts, usage-only updates) give no chunk. Tool calls arrive
// whole. Usage rides on the finishing chunk; a blocked prompt finishes at
// once with content_filter.
func (d *streamDecoder) chunk(wire generateResponse) (chat.Chunk, bool, error) {
	if wire.PromptFeedback != nil && wire.PromptFeedback.BlockReason != "" {
		usage := toUsage(wire.UsageMetadata)
		return chat.Chunk{FinishReason: chat.FinishContentFilter, Usage: &usage}, true, nil
	}
	if len(wire.Candidates) == 0 {
		return chat.Chunk{}, false, nil
	}
	first := wire.Candidates[0]
	chunk := chat.Chunk{Delta: answerText(first.Content.Parts)}
	for _, call := range toolCalls(first.Content.Parts) {
		chunk.ToolCalls = append(chunk.ToolCalls, chat.ToolCallDelta{Index: d.calls, ToolCall: call})
		d.calls++
	}
	if first.FinishReason != "" {
		reason, err := mapFinishReason(first.FinishReason, d.calls > 0)
		if err != nil {
			return chat.Chunk{}, false, d.client.unusable(err)
		}
		usage := toUsage(wire.UsageMetadata)
		chunk.FinishReason, chunk.Usage = reason, &usage
	}
	return chunk, chunk.Delta != "" || len(chunk.ToolCalls) > 0 || chunk.FinishReason != "", nil
}
