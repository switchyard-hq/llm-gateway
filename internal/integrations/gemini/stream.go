package gemini

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/infra/providerhttp"
	"github.com/switchyard-hq/llm-gateway/internal/infra/sse"
)

// streamMethod is the streaming method, asking for server-sent events.
const streamMethod = "streamGenerateContent?alt=sse"

// Stream calls streamGenerateContent and sends the answer as it arrives.
func (c *Client) Stream(ctx context.Context, request chat.Request) (<-chan chat.Chunk, error) {
	return c.api.Stream(ctx, c.call(request, streamMethod), func(events *sse.Reader) providerhttp.NextChunk {
		return (&streamDecoder{client: c, reader: events}).next
	})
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
	var response generateResponse
	if err := json.Unmarshal([]byte(event.Data), &response); err != nil {
		return chat.Chunk{}, false, fmt.Errorf("decode event: %w", err)
	}
	return d.chunk(response)
}

// chunk translates one streamed event. Events with no answer and no finish
// reason (thoughts, usage-only updates) give no chunk. Tool calls arrive
// whole. Usage rides on the finishing chunk; a blocked prompt finishes at
// once with content_filter.
func (d *streamDecoder) chunk(response generateResponse) (chat.Chunk, bool, error) {
	if response.PromptFeedback != nil && response.PromptFeedback.BlockReason != "" {
		usage := toUsage(response.UsageMetadata)
		return chat.Chunk{FinishReason: chat.FinishContentFilter, Usage: &usage}, true, nil
	}
	if len(response.Candidates) == 0 {
		return chat.Chunk{}, false, nil
	}
	first := response.Candidates[0]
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
		usage := toUsage(response.UsageMetadata)
		chunk.FinishReason, chunk.Usage = reason, &usage
	}
	return chunk, chunk.Delta != "" || len(chunk.ToolCalls) > 0 || chunk.FinishReason != "", nil
}
