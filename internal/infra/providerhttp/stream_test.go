package providerhttp

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
)

const (
	waitFor = 2 * time.Second
	tick    = 10 * time.Millisecond
)

// step is one result of a scripted NextChunk.
type step struct {
	chunk chat.Chunk
	ok    bool
	err   error
}

// script yields steps in order, then blocks until release is closed.
func script(release <-chan struct{}, steps ...step) NextChunk {
	return func() (chat.Chunk, bool, error) {
		if len(steps) == 0 {
			<-release
			return chat.Chunk{}, false, io.EOF
		}
		next := steps[0]
		steps = steps[1:]
		return next.chunk, next.ok, next.err
	}
}

// drain reads chunks until the channel closes.
func drain(t *testing.T, chunks <-chan chat.Chunk) []chat.Chunk {
	t.Helper()
	var got []chat.Chunk
	timeout := time.After(waitFor)
	for {
		select {
		case chunk, open := <-chunks:
			if !open {
				return got
			}
			got = append(got, chunk)
		case <-timeout:
			t.Fatal("the channel did not close")
		}
	}
}

func TestRelay_SendsUntilFinish(t *testing.T) {
	t.Parallel()
	stopped := make(chan struct{})
	next := script(nil,
		step{chunk: chat.Chunk{Delta: "Hel"}, ok: true},
		step{ok: false},
		step{chunk: chat.Chunk{Delta: "lo", FinishReason: chat.FinishStop}, ok: true},
		step{chunk: chat.Chunk{Delta: "never sent"}, ok: true},
	)

	got := drain(t, relay(t.Context(), "p", next, func() { close(stopped) }))

	assert.Equal(t, []chat.Chunk{{Delta: "Hel"}, {Delta: "lo", FinishReason: chat.FinishStop}}, got)
	assert.Eventually(t, func() bool { return isClosed(stopped) }, waitFor, tick)
}

func TestRelay_EndBeforeFinishIsRetryable(t *testing.T) {
	t.Parallel()
	next := script(nil, step{chunk: chat.Chunk{Delta: "Hel"}, ok: true}, step{err: io.EOF})

	got := drain(t, relay(t.Context(), "p", next, func() {}))

	require.Len(t, got, 2)
	require.ErrorIs(t, got[1].Err, io.ErrUnexpectedEOF)
	providerErr, ok := errors.AsType[*provider.Error](got[1].Err)
	require.True(t, ok)
	assert.True(t, providerErr.Retryable)
	assert.Equal(t, "p", providerErr.Provider)
}

func TestRelay_ClassifiesErrors(t *testing.T) {
	t.Parallel()
	errBad := errors.New("bad event")

	got := drain(t, relay(t.Context(), "p", script(nil, step{err: errBad}), func() {}))

	require.Len(t, got, 1)
	require.ErrorIs(t, got[0].Err, errBad)
	providerErr, ok := errors.AsType[*provider.Error](got[0].Err)
	require.True(t, ok)
	assert.False(t, providerErr.Retryable)
}

func TestRelay_StopsWhenContextEnds(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	stopped := make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	next := script(release, step{chunk: chat.Chunk{Delta: "Hel"}, ok: true})

	chunks := relay(ctx, "p", next, func() { close(stopped) })
	assert.Equal(t, "Hel", (<-chunks).Delta)
	cancel()
	close(release) // the blocked read fails, as a cancelled request's body does

	assert.Empty(t, drain(t, chunks), "nothing is sent after cancel")
	assert.True(t, isClosed(stopped))
}

func TestRelay_StopsWhenNobodyReads(t *testing.T) {
	t.Parallel()
	stopped := make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	next := script(nil, step{chunk: chat.Chunk{Delta: "Hel"}, ok: true})

	chunks := relay(ctx, "p", next, func() { close(stopped) })
	cancel() // the client left without reading; the blocked send must give up

	assert.Eventually(t, func() bool { return isClosed(stopped) }, waitFor, tick)
	assert.Empty(t, drain(t, chunks))
}

func isClosed(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}
