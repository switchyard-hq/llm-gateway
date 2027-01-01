package providerhttp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/infra/sse"
)

// NextChunk yields a stream's next chunk. ok is false for an event with nothing
// to send (a keep-alive, a usage-only update). At the end of the stream it
// returns io.EOF.
type NextChunk func() (chunk chat.Chunk, ok bool, err error)

// Stream sends the answer to send as it arrives, decoded by the NextChunk that
// decode returns. The timeout bounds only the wait for the answer to start.
// An error before that is returned; a later one is the last chunk's Err. The
// channel closes when the answer finishes, fails or ctx is cancelled.
func (c *Client) Stream(ctx context.Context, send Send, decode func(*sse.Reader) NextChunk) (<-chan chat.Chunk, error) {
	ctx, cancel := context.WithCancel(ctx)
	response, err := c.start(ctx, cancel, send)
	if err != nil {
		cancel()
		return nil, err
	}
	stop := func() {
		_ = response.Body.Close() // nothing to do if closing a read body fails
		cancel()
	}
	if response.StatusCode != http.StatusOK {
		defer stop()
		return nil, c.refused(response)
	}
	return relay(ctx, c.Name, decode(sse.NewReader(response.Body)), stop), nil
}

// start waits for the answer to start, and calls cancel when that takes
// longer than the timeout.
func (c *Client) start(ctx context.Context, cancel context.CancelFunc, send Send) (*http.Response, error) {
	var timedOut atomic.Bool
	if c.Timeout > 0 {
		timer := time.AfterFunc(c.Timeout, func() {
			timedOut.Store(true)
			cancel()
		})
		defer timer.Stop()
	}
	response, err := send(ctx)
	if err != nil && timedOut.Load() {
		return nil, &provider.Error{
			Provider:  c.Name,
			Retryable: true,
			Err:       fmt.Errorf("no answer within %s: %w", c.Timeout, context.DeadlineExceeded),
		}
	}
	return response, err
}

// relay sends the chunks next yields until one carries a finish reason.
// A failure, or an end before any finish reason (the answer may be
// incomplete), is sent as a last chunk with Err. It then calls stop and
// closes the channel, as it does when ctx is done.
func relay(ctx context.Context, name string, next NextChunk, stop func()) <-chan chat.Chunk {
	chunks := make(chan chat.Chunk)
	go func() {
		defer close(chunks)
		defer stop()
		for {
			chunk, hasChunk, err := next()
			if errors.Is(err, io.EOF) {
				err = fmt.Errorf("stream ended before the answer finished: %w", io.ErrUnexpectedEOF)
			}
			if err != nil {
				send(ctx, chunks, chat.Chunk{Err: provider.Classify(name, err)})
				return
			}
			if !hasChunk {
				continue
			}
			if !send(ctx, chunks, chunk) || chunk.FinishReason != "" {
				return
			}
		}
	}()
	return chunks
}

// send delivers chunk unless ctx is done first. The check before select
// matters: once ctx is done, select would still pick a ready receiver half
// the time.
func send(ctx context.Context, chunks chan<- chat.Chunk, chunk chat.Chunk) bool {
	if ctx.Err() != nil {
		return false
	}
	select {
	case chunks <- chunk:
		return true
	case <-ctx.Done():
		return false
	}
}
