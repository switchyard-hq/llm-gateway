// Package valkey keeps the gateway's shared, fast-changing state in Valkey:
// the per-team rate limit buckets and, later, the monthly spend counters.
// Every replica uses the same keys, so limits hold across replicas.
package valkey

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/switchyard-hq/llm-gateway/internal/domain/tenancy"
)

//go:embed token_bucket.lua
var tokenBucketSource string

// tokenBucketScript is the rate limit script; go-redis runs it by its SHA and
// loads it on first use.
var tokenBucketScript = redis.NewScript(tokenBucketSource) //nolint:gochecknoglobals // a compiled constant

// errUnexpectedReply means a script answered in an unexpected shape.
var errUnexpectedReply = errors.New("unexpected reply from a Valkey script")

// RateLimiter is a token bucket per team, in Valkey.
type RateLimiter struct {
	client redis.Scripter
	now    func() time.Time
}

// NewRateLimiter returns a limiter on client. now is the clock the buckets
// refill by; replicas should keep their clocks in sync (NTP).
func NewRateLimiter(client redis.Scripter, now func() time.Time) *RateLimiter {
	return &RateLimiter{client: client, now: now}
}

// Allow takes a token from teamID's bucket. When none is left it reports
// false and how long until one is.
func (l *RateLimiter) Allow(ctx context.Context, teamID string, limits tenancy.Limits) (bool, time.Duration, error) {
	reply, err := tokenBucketScript.Run(ctx, l.client, []string{"ratelimit:{" + teamID + "}"},
		limits.RPS, limits.Burst, l.now().UnixMilli()).Int64Slice()
	if err != nil {
		return false, 0, fmt.Errorf("rate limit team %s: %w", teamID, err)
	}
	if len(reply) != 2 { //nolint:mnd // {allowed, wait}
		return false, 0, fmt.Errorf("rate limit team %s: %w", teamID, errUnexpectedReply)
	}
	return reply[0] == 1, time.Duration(reply[1]) * time.Millisecond, nil
}
