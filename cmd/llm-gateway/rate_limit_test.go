//go:build e2e

package main_test

// Rate limits end to end: each team held to its own rate and burst, with
// the buckets shared through Valkey.

import (
	"net/http"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/llm-gateway/internal/infra/valkey/valkeytest"
)

// TestE2E_RateLimitHoldsATeamToItsBurst: a team allowed 1 request a second
// with a burst of 3 gets 3 answers (the key check above took one token),
// then 429 with Retry-After; its bucket lives in Valkey, shared by every
// replica, and expires when idle.
func TestE2E_RateLimitHoldsATeamToItsBurst(t *testing.T) {
	t.Parallel()
	teamID, key := newTeamKey(t, teamLimits{rps: 1, burst: 3})

	codes := make([]int, 0, 3)
	for range 3 {
		codes = append(codes, doAs(t, key, http.MethodPost, serviceURL+"/v1/chat/completions", chatRequest).code)
	}
	limited := doAs(t, key, http.MethodPost, serviceURL+"/v1/chat/completions", chatRequest)
	assert.Equal(t, []int{http.StatusOK, http.StatusOK, http.StatusTooManyRequests}, codes,
		"the key check took one of the 3 tokens")
	assert.Equal(t, http.StatusTooManyRequests, limited.code, limited.body)
	assert.Equal(t, "1", limited.header.Get("Retry-After"))
	assert.Contains(t, limited.body, `"code":"rate_limit_exceeded"`)

	store := redis.NewClient(&redis.Options{Addr: valkeyAddr, Username: valkeytest.User, Password: testValkeyPassword})
	t.Cleanup(func() { _ = store.Close() })
	ttl, err := store.PTTL(t.Context(), "ratelimit:{"+teamID+"}").Result()
	require.NoError(t, err)
	assert.Positive(t, ttl, "an idle bucket expires")
}

// TestScenario_S3_NoisyNeighbourIsolated: one team flooding the gateway is
// held to its own rate limit, while another team's calls in the same moment
// all get answers.
func TestScenario_S3_NoisyNeighbourIsolated(t *testing.T) {
	t.Parallel()
	_, noisy := newTeamKey(t, teamLimits{rps: 1, burst: 2})
	_, quiet := newTeamKey(t, teamLimits{rps: 50, burst: 50})

	limited, quietCodes := make([]int, 0, 10), make([]int, 0, 10)
	for range 10 {
		limited = append(limited, doAs(t, noisy, http.MethodPost, serviceURL+"/v1/chat/completions", chatRequest).code)
		quietCodes = append(quietCodes, doAs(t, quiet, http.MethodPost, serviceURL+"/v1/chat/completions", chatRequest).code)
	}
	assert.Contains(t, limited, http.StatusTooManyRequests, "the noisy team is limited")
	for _, code := range quietCodes {
		assert.Equal(t, http.StatusOK, code, "the quiet team is not: %v", quietCodes)
	}
}
