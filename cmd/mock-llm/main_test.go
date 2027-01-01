package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/llm-gateway/internal/mock/llm"
)

func TestParseOptions(t *testing.T) {
	t.Parallel()

	parsed, err := parseOptions(nil, io.Discard)
	require.NoError(t, err)
	assert.Equal(t, defaultPort, parsed.port)
	assert.Equal(t, llm.DefaultReply, parsed.config.Reply)

	parsed, err = parseOptions([]string{"-port", "9000", "-reply", "pong", "-chunk-delay", "10ms"}, io.Discard)
	require.NoError(t, err)
	assert.Equal(t, 9000, parsed.port)
	assert.Equal(t, "pong", parsed.config.Reply)
	assert.Equal(t, 10*time.Millisecond, parsed.config.ChunkDelay)

	_, err = parseOptions([]string{"extra"}, io.Discard)
	require.ErrorIs(t, err, errUnexpectedArgs)

	_, err = parseOptions([]string{"-port", "x"}, io.Discard)
	require.Error(t, err)
}

func TestServe_AnswersGeminiAndStopsWithItsContext(t *testing.T) {
	t.Parallel()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- serve(ctx, listener, llm.Config{Reply: "pong"}) }()

	url := "http://" + listener.Addr().String() + "/v1beta/models/gemini-test:generateContent"
	body := strings.NewReader(`{"contents":[{"role":"user","parts":[{"text":"ping"}]}]}`)
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, body)
	require.NoError(t, err)
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	answer, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	assert.Equal(t, http.StatusOK, response.StatusCode)
	assert.Contains(t, string(answer), "pong")

	cancel()
	require.NoError(t, <-stopped)
}

func TestRun_RefusesBadFlagsAndABusyPort(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.DiscardHandler)

	require.ErrorIs(t, run(t.Context(), []string{"extra"}, logger), errUnexpectedArgs)

	busy, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", ":0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = busy.Close() })
	address, ok := busy.Addr().(*net.TCPAddr)
	require.True(t, ok)
	port := address.Port
	require.ErrorContains(t, run(t.Context(), []string{"-port", strconv.Itoa(port)}, logger), "listen")
}

func TestRun_ServesUntilItsContextEnds(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	require.NoError(t, run(ctx, []string{"-port", "0"}, slog.New(slog.DiscardHandler)))
}
