package payment

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"
)

// Backoff returns a "full jitter" delay for attempt n (0-based):
// uniform in [0, min(max, base*2^n)). Full jitter spreads retries from many
// clients so they do not arrive in synchronized waves.
func Backoff(n int, base, max time.Duration) time.Duration {
	if n > 30 {
		n = 30
	}
	ceil := base << n
	if ceil <= 0 || ceil > max {
		ceil = max
	}
	return time.Duration(rand.Int64N(int64(ceil)))
}

// BreakerState of a circuit breaker.
type BreakerState int

const (
	Closed BreakerState = iota
	Open
	HalfOpen
)

func (s BreakerState) String() string {
	return [...]string{"closed", "open", "half-open"}[s]
}

// Breaker is a consecutive-failure circuit breaker with a half-open probe.
type Breaker struct {
	Threshold int           // consecutive failures that open the breaker
	Cooldown  time.Duration // how long it stays open before one probe
	Now       func() time.Time

	mu       sync.Mutex
	state    BreakerState
	failures int
	openedAt time.Time
	probing  bool
}

func (b *Breaker) now() time.Time {
	if b.Now != nil {
		return b.Now()
	}
	return time.Now()
}

// Allow reports whether a call may go through.
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case Open:
		if b.now().Sub(b.openedAt) < b.Cooldown {
			return false
		}
		b.state, b.probing = HalfOpen, true
		return true
	case HalfOpen:
		if b.probing {
			return false // one probe at a time
		}
		b.probing = true
		return true
	}
	return true
}

// Success records a good call.
func (b *Breaker) Success() {
	b.mu.Lock()
	b.state, b.failures, b.probing = Closed, 0, false
	b.mu.Unlock()
}

// Failure records a failed call (timeouts, 5xx, 429; not declines).
func (b *Breaker) Failure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures++
	th := b.Threshold
	if th <= 0 {
		th = 5
	}
	if b.state == HalfOpen || b.failures >= th {
		b.state, b.openedAt, b.probing = Open, b.now(), false
	}
}

// Blocked reports whether the breaker is open and still cooling down. It does
// not consume the half-open probe.
func (b *Breaker) Blocked() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state == Open && b.now().Sub(b.openedAt) < b.Cooldown
}

// State returns the current state.
func (b *Breaker) State() BreakerState {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Limiter is a token bucket shared by all payment workers so that together
// they stay under the PSP's contractual rate (we run at ~90% of it).
type Limiter struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

// NewLimiter allows rate events/s with the given burst.
func NewLimiter(rate, burst int) *Limiter {
	return &Limiter{rate: float64(rate), burst: float64(burst), tokens: float64(burst), last: time.Now()}
}

// Wait blocks until a token is available or ctx ends.
func (l *Limiter) Wait(ctx context.Context) error {
	for {
		l.mu.Lock()
		now := time.Now()
		l.tokens += now.Sub(l.last).Seconds() * l.rate
		if l.tokens > l.burst {
			l.tokens = l.burst
		}
		l.last = now
		if l.tokens >= 1 {
			l.tokens--
			l.mu.Unlock()
			return nil
		}
		wait := time.Duration((1 - l.tokens) / l.rate * float64(time.Second))
		l.mu.Unlock()
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
