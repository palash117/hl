package seats

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type clock struct{ ns atomic.Int64 }

func newClock() *clock {
	c := &clock{}
	c.ns.Store(time.Date(2026, 11, 27, 18, 0, 0, 0, time.UTC).UnixNano())
	return c
}
func (c *clock) Now() time.Time          { return time.Unix(0, c.ns.Load()) }
func (c *clock) Advance(d time.Duration) { c.ns.Add(int64(d)) }

// 50K seats, 200 sections, 4 tiers, 2x more users than seats, all at once.
func TestNoSeatHeldTwiceUnderContention(t *testing.T) {
	s := New(Config{}, Venue(200, 250, "A", "B", "C", "D"))
	const users, workers = 100_000, 256
	var (
		mu      sync.Mutex
		owner   = make(map[string]string, 50_000)
		dupes   []string
		held    atomic.Int64
		soldOut atomic.Int64
		next    atomic.Int64
		wg      sync.WaitGroup
	)
	tiers := []string{"A", "A", "A", "B", "B", "C", "D"} // tier A is the hot one
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := next.Add(1)
				if i > users {
					return
				}
				h, err := s.Hold(fmt.Sprintf("u%d", i), tiers[rand.IntN(len(tiers))], 1+rand.IntN(4))
				if errors.Is(err, ErrSoldOut) {
					soldOut.Add(1)
					continue
				}
				if err != nil {
					t.Errorf("hold: %v", err)
					return
				}
				held.Add(int64(len(h.Seats)))
				mu.Lock()
				for _, seat := range h.Seats {
					if _, dup := owner[seat]; dup {
						dupes = append(dupes, seat)
					}
					owner[seat] = h.ID
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(dupes) > 0 {
		t.Fatalf("%d seats held twice, e.g. %s", len(dupes), dupes[0])
	}
	if err := s.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
	st := s.Stats()
	if st.Held != int(held.Load()) || st.Held+st.Free != st.Total || st.Total != 50_000 {
		t.Fatalf("stats %+v, held by callers %d", st, held.Load())
	}
	// Leftovers are only the fragments a full-size request cannot fit into.
	if st.Free > 200*3 {
		t.Fatalf("%d seats left free after %d sold-out answers", st.Free, soldOut.Load())
	}
}

func TestStrictExpiryAndChargeWindow(t *testing.T) {
	c := newClock()
	s := New(Config{Now: c.Now}, Venue(1, 10, "A"))
	h, err := s.Hold("alice", "A", 2)
	if err != nil {
		t.Fatal(err)
	}
	c.Advance(8*time.Minute + 31*time.Second) // 89 s left
	if err := s.StartCharge(h.ID, 90*time.Second); !errors.Is(err, ErrTooLate) {
		t.Fatalf("want ErrTooLate, got %v", err)
	}
	h2, _ := s.Hold("bob", "A", 2)
	c.Advance(time.Second)
	if err := s.StartCharge(h2.ID, 90*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := s.StartCharge(h2.ID, 90*time.Second); err != nil {
		t.Fatalf("StartCharge must be idempotent: %v", err)
	}
	c.Advance(10 * time.Minute) // both expired
	if err := s.Confirm(h2.ID); !errors.Is(err, ErrExpired) {
		t.Fatalf("confirm after expiry: want ErrExpired, got %v", err)
	}
	if got := len(s.Expired(c.Now())); got != 2 {
		t.Fatalf("want 2 expired holds, got %d", got)
	}
	for _, x := range s.Expired(c.Now()) {
		if err := s.Release(x.ID); err != nil {
			t.Fatal(err)
		}
	}
	if st := s.Stats(); st.Free != 10 {
		t.Fatalf("seats not returned: %+v", st)
	}
	if err := s.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

func TestOneActiveHoldPerUser(t *testing.T) {
	c := newClock()
	s := New(Config{Now: c.Now}, Venue(2, 10, "A"))
	h, err := s.Hold("alice", "A", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Hold("alice", "A", 1); !errors.Is(err, ErrUserHasHold) {
		t.Fatalf("second hold: want ErrUserHasHold, got %v", err)
	}
	if err := s.Release(h.ID); err != nil {
		t.Fatal(err)
	}
	h, err = s.Hold("alice", "A", 4)
	if err != nil {
		t.Fatalf("hold after release: %v", err)
	}
	if err := s.StartCharge(h.ID, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Confirm(h.ID); err != nil {
		t.Fatal(err)
	}
	c.Advance(time.Hour)
	if _, err := s.Hold("alice", "A", 1); !errors.Is(err, ErrUserHasHold) {
		t.Fatalf("after purchase: want ErrUserHasHold, got %v", err)
	}
	if _, err := s.Hold("bob", "A", 5); !errors.Is(err, ErrBadQty) {
		t.Fatalf("qty 5: want ErrBadQty, got %v", err)
	}
}

// Confirm (payment worker) and Release (sweeper) racing at the expiry
// instant: exactly one wins, seats are never both sold and free.
func TestConfirmVersusExpiryRace(t *testing.T) {
	for i := 0; i < 500; i++ {
		c := newClock()
		s := New(Config{Now: c.Now, HoldTTL: time.Minute}, Venue(1, 4, "A"))
		h, _ := s.Hold("u", "A", 4)
		_ = s.StartCharge(h.ID, 0)
		c.Advance(time.Minute - time.Nanosecond)
		var wg sync.WaitGroup
		var confirmErr error
		wg.Add(3)
		go func() { defer wg.Done(); confirmErr = s.Confirm(h.ID) }()
		go func() { defer wg.Done(); c.Advance(time.Nanosecond) }()
		go func() {
			defer wg.Done()
			for _, x := range s.Expired(c.Now()) {
				_ = s.Release(x.ID)
			}
		}()
		wg.Wait()
		for _, x := range s.Expired(c.Now()) { // sweeper's next tick
			_ = s.Release(x.ID)
		}
		got, _ := s.Get(h.ID)
		st := s.Stats()
		switch {
		case confirmErr == nil && (got.State != Sold || st.Sold != 4 || st.Free != 0):
			t.Fatalf("confirm won but state=%s stats=%+v", got.State, st)
		case confirmErr != nil && (got.State != Released || st.Free != 4):
			t.Fatalf("confirm lost (%v) but state=%s stats=%+v", confirmErr, got.State, st)
		}
		if err := s.CheckInvariants(); err != nil {
			t.Fatal(err)
		}
	}
}

// The router must spread one hot tier across its sections (Redis slots).
func TestHotTierIsSpreadAcrossSections(t *testing.T) {
	s := New(Config{}, Venue(50, 1000, "A"))
	per := map[string]int{}
	for i := 0; i < 20_000; i++ {
		h, err := s.Hold(fmt.Sprintf("u%d", i), "A", 1)
		if err != nil {
			t.Fatal(err)
		}
		per[h.Section]++
	}
	lo, hi := 1<<30, 0
	for _, n := range per {
		lo, hi = min(lo, n), max(hi, n)
	}
	if len(per) != 50 || hi > 2*lo {
		t.Fatalf("uneven spread over %d sections: min %d max %d", len(per), lo, hi)
	}
}

func BenchmarkHold(b *testing.B) {
	s := New(Config{}, Venue(200, 250, "A", "B", "C", "D"))
	var n atomic.Int64
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			i := n.Add(1)
			h, err := s.Hold(fmt.Sprintf("u%d", i), "A", 2)
			if err == nil {
				_ = s.Release(h.ID) // keep stock available so we measure the hot path
			}
		}
	})
}
