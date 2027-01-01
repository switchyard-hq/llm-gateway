// Package routing sends a request along a route's chain of provider
// entries: retrying, falling back and skipping providers whose circuit
// breaker is open.
package routing

import (
	"sync"
	"time"
)

// Breaker states.
const (
	// Closed lets every request through and counts consecutive failures.
	Closed State = iota
	// Open refuses requests until the cooldown passes.
	Open
	// HalfOpen lets one trial request through to test recovery.
	HalfOpen
)

// State is a circuit breaker's state.
type State int

// Breaker stops sending requests to a provider after consecutive
// retryable failures, then tests it with one trial after a cooldown. It
// is safe for concurrent use.
type Breaker struct {
	mu        sync.Mutex
	threshold int
	cooldown  time.Duration
	now       func() time.Time
	state     State
	failures  int
	since     time.Time // when the breaker opened, or when the trial started
}

// String is the state's name, as shown in metrics and the API.
func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	case HalfOpen:
		return "half_open"
	default:
		return "unknown"
	}
}

// NewBreaker opens after failures consecutive failures and tries again
// after cooldown. now is the clock, time.Now outside tests.
func NewBreaker(failures int, cooldown time.Duration, now func() time.Time) *Breaker {
	return &Breaker{threshold: failures, cooldown: cooldown, now: now}
}

// Allow reports whether a request may go through. An open breaker refuses
// until the cooldown passes, then turns half-open and allows one trial. A
// trial that reports no outcome within another cooldown (its caller went
// away) frees the slot for a new trial.
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case Open, HalfOpen:
		if b.now().Sub(b.since) < b.cooldown {
			return false
		}
		b.state, b.since = HalfOpen, b.now()
		return true
	case Closed:
	}
	return true
}

// RecordSuccess closes the breaker and resets the failure count; recovered is
// true when the breaker was not already closed.
func (b *Breaker) RecordSuccess() (recovered bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	recovered = b.state != Closed
	b.state, b.failures = Closed, 0
	return recovered
}

// RecordFailure counts a retryable failure. It opens a closed breaker at the
// threshold and reopens a half-open one at once; opened is true when this
// failure opened it.
func (b *Breaker) RecordFailure() (opened bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures++
	if b.state == HalfOpen || b.failures >= b.threshold {
		opened = b.state != Open
		b.state, b.since = Open, b.now()
	}
	return opened
}

// State is the current state.
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}
