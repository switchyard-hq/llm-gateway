package routing_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/switchyard-hq/llm-gateway/internal/app/routing"
)

const cooldown = 30 * time.Second

// clock is a fake clock that only moves when told to.
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func newClock() *clock { return &clock{now: time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)} }

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) Advance(duration time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(duration)
}

// tripped returns a breaker that has just opened.
func tripped(t *testing.T, testClock *clock) *routing.Breaker {
	t.Helper()
	breaker := routing.NewBreaker(2, cooldown, testClock.Now)
	breaker.RecordFailure()
	breaker.RecordFailure()
	assert.Equal(t, routing.Open, breaker.State())
	return breaker
}

func TestBreaker_OpensAfterNFailures(t *testing.T) {
	t.Parallel()
	breaker := routing.NewBreaker(3, cooldown, newClock().Now)

	assert.False(t, breaker.RecordFailure())
	assert.False(t, breaker.RecordFailure())
	assert.Equal(t, routing.Closed, breaker.State())
	assert.True(t, breaker.Allow())

	assert.True(t, breaker.RecordFailure(), "the failure that opens it says so, to be logged")
	assert.Equal(t, routing.Open, breaker.State())
	assert.False(t, breaker.Allow())
	assert.False(t, breaker.RecordFailure(), "an already open breaker is not opened again")
	assert.True(t, breaker.RecordSuccess(), "closing an open breaker is a recovery")
	assert.False(t, breaker.RecordSuccess(), "a closed breaker does not recover")
}

func TestBreaker_SuccessResetsCount(t *testing.T) {
	t.Parallel()
	breaker := routing.NewBreaker(3, cooldown, newClock().Now)

	breaker.RecordFailure()
	breaker.RecordFailure()
	breaker.RecordSuccess()
	breaker.RecordFailure()
	breaker.RecordFailure()

	assert.Equal(t, routing.Closed, breaker.State(), "only consecutive failures count")
}

func TestBreaker_HalfOpenAfterCooldown(t *testing.T) {
	t.Parallel()
	testClock := newClock()
	breaker := tripped(t, testClock)

	testClock.Advance(cooldown - time.Second)
	assert.False(t, breaker.Allow(), "still cooling down")

	testClock.Advance(time.Second)
	assert.True(t, breaker.Allow(), "one trial after the cooldown")
	assert.Equal(t, routing.HalfOpen, breaker.State())
	assert.False(t, breaker.Allow(), "exactly one trial at a time")
}

func TestBreaker_HalfOpenSuccessCloses(t *testing.T) {
	t.Parallel()
	testClock := newClock()
	breaker := tripped(t, testClock)
	testClock.Advance(cooldown)
	assert.True(t, breaker.Allow())

	breaker.RecordSuccess()

	assert.Equal(t, routing.Closed, breaker.State())
	assert.True(t, breaker.Allow())
}

func TestBreaker_HalfOpenFailureReopens(t *testing.T) {
	t.Parallel()
	testClock := newClock()
	breaker := tripped(t, testClock)
	testClock.Advance(cooldown)
	assert.True(t, breaker.Allow())

	breaker.RecordFailure()

	assert.Equal(t, routing.Open, breaker.State())
	assert.False(t, breaker.Allow(), "a new cooldown starts")
	testClock.Advance(cooldown)
	assert.True(t, breaker.Allow())
}

func TestBreaker_UnreportedTrialFreesTheSlot(t *testing.T) {
	t.Parallel()
	testClock := newClock()
	breaker := tripped(t, testClock)
	testClock.Advance(cooldown)
	assert.True(t, breaker.Allow()) // a trial whose caller went away without reporting

	assert.False(t, breaker.Allow())
	testClock.Advance(cooldown)
	assert.True(t, breaker.Allow(), "otherwise the breaker would stay half-open forever")
}

func TestBreaker_Concurrent(t *testing.T) {
	t.Parallel()
	testClock := newClock()
	breaker := tripped(t, testClock)
	testClock.Advance(cooldown)

	var wg sync.WaitGroup
	allowed := make(chan bool, 100)
	for range 100 {
		wg.Go(func() {
			ok := breaker.Allow()
			allowed <- ok
			breaker.RecordFailure()
			breaker.RecordSuccess()
			_ = breaker.State()
		})
	}
	wg.Wait()
	close(allowed)

	trials := 0
	for ok := range allowed {
		if ok {
			trials++
		}
	}
	assert.GreaterOrEqual(t, trials, 1, "the half-open breaker let a trial through")
}
