package openaicompat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/infra/sse"
)

// doneData marks the end of an OpenAI stream.
const doneData = "[DONE]"

// Stream asks for a streamed chat completion, with usage, and sends the
// answer as it arrives. The config timeout bounds the wait for the server
// to start answering, not the whole answer. An error before the stream
// starts is returned; one during it arrives as a final chunk with Err set.
// The channel closes when the answer finishes, fails or ctx is cancelled.
func (c *Client) Stream(ctx context.Context, request chat.Request) (<-chan chat.Chunk, error) {
	body := toWire(request, c.openAI)
	body.Stream = true
	body.StreamOptions = &streamOptions{IncludeUsage: true}
	ctx, cancel := context.WithCancel(ctx)
	response, err := provider.StartStream(c.name, c.timeout, cancel, func() (*http.Response, error) {
		return c.send(ctx, body)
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
	decoder := &streamDecoder{reader: sse.NewReader(response.Body)}
	stop := func() {
		_ = response.Body.Close() // nothing to do if closing a read body fails
		cancel()
	}
	return provider.Relay(ctx, c.name, decoder.next, stop), nil
}

// streamDecoder turns OpenAI events into chunks. OpenAI sends the finish
// reason, then a usage-only chunk, then [DONE]; the decoder holds the
// finish reason so one final chunk carries both. A server that sends no
// usage, or ends without [DONE] after finishing, still finishes cleanly.
type streamDecoder struct {
	reader *sse.Reader
	finish string
	usage  *chat.Usage
	calls  []streamedCall
}

// streamedCall is a tool call the stream has started.
type streamedCall struct {
	wireIndex    int // the server's number for it
	hasArguments bool
}

func (d *streamDecoder) next() (chat.Chunk, bool, error) {
	event, err := d.reader.Next()
	if errors.Is(err, io.EOF) && d.finish != "" || err == nil && event.Data == doneData {
		return d.final()
	}
	if err != nil {
		return chat.Chunk{}, false, err
	}
	var wire streamChunk
	if err := json.Unmarshal([]byte(event.Data), &wire); err != nil {
		return chat.Chunk{}, false, fmt.Errorf("decode event: %w", err)
	}
	chunk, ok := d.chunk(wire)
	return chunk, ok, nil
}

// chunk translates one event, keeping its usage and finish reason for later.
func (d *streamDecoder) chunk(wire streamChunk) (chat.Chunk, bool) {
	if wire.Usage != nil {
		usage := toUsage(*wire.Usage)
		d.usage = &usage
	}
	if len(wire.Choices) == 0 {
		return chat.Chunk{}, false
	}
	choice := wire.Choices[0]
	if choice.FinishReason != "" {
		d.finish = choice.FinishReason
	}
	chunk := chat.Chunk{Delta: choice.Delta.Content, ToolCalls: d.toolCalls(choice.Delta.ToolCalls)}
	return chunk, chunk.Delta != "" || len(chunk.ToolCalls) > 0
}

// toolCalls translates pieces of tool calls, numbering the calls from zero.
func (d *streamDecoder) toolCalls(wire []toolCall) []chat.ToolCallDelta {
	if len(wire) == 0 {
		return nil
	}
	pieces := make([]chat.ToolCallDelta, 0, len(wire))
	for _, call := range wire {
		index, started := d.callOf(call)
		piece := chat.ToolCallDelta{Index: index, Name: call.Function.Name, Arguments: call.Function.Arguments}
		if started {
			piece.ID = provider.ToolCallID(call.ID)
		}
		if piece.Arguments != "" {
			d.calls[index].hasArguments = true
		}
		pieces = append(pieces, piece)
	}
	return pieces
}

// callOf finds the call a piece belongs to, or starts it: when its index is
// new or, from servers that send no index, when it has a name.
func (d *streamDecoder) callOf(piece toolCall) (index int, started bool) {
	if piece.Index == nil {
		started = piece.Function.Name != "" || len(d.calls) == 0
	} else {
		index = slices.IndexFunc(d.calls, func(call streamedCall) bool { return call.wireIndex == *piece.Index })
		started = index < 0
	}
	if started {
		call := streamedCall{wireIndex: len(d.calls)}
		if piece.Index != nil {
			call.wireIndex = *piece.Index
		}
		d.calls = append(d.calls, call)
	}
	if started || piece.Index == nil {
		index = len(d.calls) - 1
	}
	return index, started
}

// final is the finishing chunk, or an error if no finish reason came.
func (d *streamDecoder) final() (chat.Chunk, bool, error) {
	if d.finish == "" {
		return chat.Chunk{}, false, fmt.Errorf("stream ended before the answer finished: %w", io.ErrUnexpectedEOF)
	}
	chunk := chat.Chunk{FinishReason: mapFinishReason(d.finish, len(d.calls) > 0), Usage: d.usage}
	for index, call := range d.calls {
		if !call.hasArguments { // so arguments are always JSON
			chunk.ToolCalls = append(chunk.ToolCalls, chat.ToolCallDelta{Index: index, Arguments: noArguments})
		}
	}
	return chunk, true, nil
}
