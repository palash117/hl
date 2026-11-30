package payment

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// PSP errors. ErrTimeout is the dangerous one: the charge may or may not
// have happened.
var (
	ErrTimeout     = errors.New("psp: timeout")
	ErrRateLimited = errors.New("psp: 429 rate limited")
	ErrUnavailable = errors.New("psp: 503 unavailable")
	ErrDeclined    = errors.New("psp: card declined")
	ErrNoCharge    = errors.New("psp: no such charge")
)

// Charge as the PSP sees it.
type Charge struct {
	ID             string
	IdempotencyKey string
	Amount         int64
	Declined       bool
	Refunded       bool
	At             time.Time
}

// FakePSP behaves like a third-party PSP: it has a rate limit, it times out,
// it sometimes charges and then loses the response, and it deduplicates on
// the Idempotency-Key header.
type FakePSP struct {
	Latency        time.Duration
	RatePerSec     int     // 0 = unlimited
	TimeoutRate    float64 // request times out before charging
	LostReplyRate  float64 // charge happens, reply is lost (client sees timeout)
	DeclineRate    float64
	Down           atomic.Bool // every call returns ErrUnavailable
	DisableIdemKey bool        // only for the test that shows why the key matters

	mu       sync.Mutex
	rng      *rand.Rand
	byKey    map[string]*Charge
	all      []*Charge
	window   time.Time
	inWindow int
	calls    atomic.Int64
}

// NewFakePSP returns a PSP with deterministic randomness.
func NewFakePSP(seed uint64) *FakePSP {
	return &FakePSP{rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)), byKey: make(map[string]*Charge)}
}

func (p *FakePSP) roll() float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.rng.Float64()
}

func (p *FakePSP) admit(now time.Time) bool {
	if p.RatePerSec <= 0 {
		return true
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if now.Sub(p.window) >= time.Second {
		p.window, p.inWindow = now, 0
	}
	if p.inWindow >= p.RatePerSec {
		return false
	}
	p.inWindow++
	return true
}

// Charge creates (or, for a known key, returns) a charge.
func (p *FakePSP) Charge(ctx context.Context, key string, amount int64) (Charge, error) {
	p.calls.Add(1)
	if p.Down.Load() {
		return Charge{}, ErrUnavailable
	}
	if !p.admit(time.Now()) {
		return Charge{}, ErrRateLimited
	}
	if p.Latency > 0 {
		select {
		case <-time.After(p.Latency):
		case <-ctx.Done():
			return Charge{}, ErrTimeout
		}
	}
	if p.roll() < p.TimeoutRate {
		return Charge{}, ErrTimeout
	}
	p.mu.Lock()
	c, seen := p.byKey[key]
	if !seen || p.DisableIdemKey {
		c = &Charge{
			ID:             fmt.Sprintf("ch_%06d", len(p.all)+1),
			IdempotencyKey: key,
			Amount:         amount,
			Declined:       p.rng.Float64() < p.DeclineRate,
			At:             time.Now(),
		}
		p.byKey[key] = c
		p.all = append(p.all, c)
	}
	out := *c
	p.mu.Unlock()
	if p.roll() < p.LostReplyRate {
		return Charge{}, ErrTimeout
	}
	if out.Declined {
		return out, ErrDeclined
	}
	return out, nil
}

// Lookup asks the PSP what happened for an idempotency key.
func (p *FakePSP) Lookup(_ context.Context, key string) (Charge, error) {
	p.calls.Add(1)
	if p.Down.Load() {
		return Charge{}, ErrUnavailable
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	c, ok := p.byKey[key]
	if !ok {
		return Charge{}, ErrNoCharge
	}
	return *c, nil
}

// Refund is idempotent.
func (p *FakePSP) Refund(_ context.Context, chargeID string) error {
	p.calls.Add(1)
	if p.Down.Load() {
		return ErrUnavailable
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.all {
		if c.ID == chargeID {
			c.Refunded = true
			return nil
		}
	}
	return ErrNoCharge
}

// Charges lists every charge the PSP made, by id.
func (p *FakePSP) Charges() []Charge {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]Charge, len(p.all))
	for i, c := range p.all {
		out[i] = *c
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Calls is the number of API calls received.
func (p *FakePSP) Calls() int64 { return p.calls.Load() }

// PSP is what the worker and reconciler depend on.
type PSP interface {
	Charge(ctx context.Context, key string, amount int64) (Charge, error)
	Lookup(ctx context.Context, key string) (Charge, error)
	Refund(ctx context.Context, chargeID string) error
}
