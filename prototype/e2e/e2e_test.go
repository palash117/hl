// End-to-end tests of the reservation + payment saga, including the partial
// failures listed in the brief: payment succeeded but order write failed,
// reservation expired mid-payment, consumer crash, PSP timeouts and outages.
package e2e

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"flashsale/checkout"
	"flashsale/eventlog"
	"flashsale/order"
	"flashsale/order/gormstore"
	"flashsale/payment"
	"flashsale/recon"
	"flashsale/seats"
)

type clock struct{ ns atomic.Int64 }

func newClock() *clock {
	c := &clock{}
	c.ns.Store(time.Date(2026, 11, 27, 18, 0, 0, 0, time.UTC).UnixNano())
	return c
}
func (c *clock) Now() time.Time          { return time.Unix(0, c.ns.Load()) }
func (c *clock) Advance(d time.Duration) { c.ns.Add(int64(d)) }

type rig struct {
	clk   *clock
	seats *seats.Store
	db    order.Store
	log   *eventlog.Log
	svc   *checkout.Service
	psp   *payment.FakePSP
	w     *payment.Worker
	rec   *recon.Reconciler
}

// storeKind selects the order store: FLASHSALE_E2E_STORE=sqlite runs the
// same saga on the GORM store (SQLite file, real unique index and
// transactions); the default is the in-memory store.
var storeKind = os.Getenv("FLASHSALE_E2E_STORE")

var tmpRoot string

func TestMain(m *testing.M) {
	var err error
	if tmpRoot, err = os.MkdirTemp("", "flashsale-e2e-"); err != nil {
		panic(err)
	}
	code := m.Run()
	_ = os.RemoveAll(tmpRoot)
	os.Exit(code)
}

var dbSeq atomic.Int64

func newStore(now func() time.Time) order.Store {
	switch storeKind {
	case "", "memory":
		return order.New(now)
	case "sqlite":
		s, err := gormstore.Open(gormstore.Config{Driver: "sqlite", AutoMigrate: true, Now: now,
			DSN: filepath.Join(tmpRoot, fmt.Sprintf("e2e-%d.db", dbSeq.Add(1)))})
		if err != nil {
			panic(err)
		}
		return s
	default:
		panic("unknown FLASHSALE_E2E_STORE " + storeKind)
	}
}

func (r *rig) counts(t *testing.T) map[order.Status]int {
	t.Helper()
	c, err := r.db.CountByStatus()
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func (r *rig) all(t *testing.T) []order.Order {
	t.Helper()
	all, err := r.db.All()
	if err != nil {
		t.Fatal(err)
	}
	return all
}

func (r *rig) pending(t *testing.T) []order.Event {
	t.Helper()
	evs, err := r.db.PendingOutbox(1)
	if err != nil {
		t.Fatal(err)
	}
	return evs
}

// newRig builds the whole saga. With a nil clock it runs on real time.
func newRig(sections, size int, clk *clock) *rig {
	var now func() time.Time
	if clk != nil {
		now = clk.Now
	}
	r := &rig{clk: clk}
	r.seats = seats.New(seats.Config{Now: now}, seats.Venue(sections, size, "A", "B"))
	r.db = newStore(now)
	r.log = eventlog.New(8)
	r.svc = &checkout.Service{Seats: r.seats, DB: r.db, Log: r.log, Now: now,
		Price: map[string]int64{"A": 15000, "B": 9000}}
	r.psp = payment.NewFakePSP(42)
	r.w = &payment.Worker{Seats: r.seats, DB: r.db, Log: r.log, PSP: r.psp,
		Breaker:     &payment.Breaker{Threshold: 3, Cooldown: 5 * time.Second, Now: now},
		BackoffBase: time.Millisecond, BackoffMax: 20 * time.Millisecond}
	r.rec = &recon.Reconciler{Seats: r.seats, DB: r.db, PSP: r.psp, Charges: r.psp, Checkout: r.svc, Now: now,
		InFlightGrace: time.Nanosecond}
	return r
}

// step relays the outbox and handles at most one pending message per
// partition. It returns how many were acked.
func (r *rig) step(t *testing.T) int {
	t.Helper()
	r.svc.RelayOutbox(1000)
	acked := 0
	for p := 0; p < r.log.Partitions(); p++ {
		for {
			m, ok := r.log.Next(p)
			if !ok {
				break
			}
			ack, _ := r.w.Handle(context.Background(), m)
			if !ack {
				break
			}
			r.log.Commit(p, m.Offset)
			acked++
		}
	}
	return acked
}

// chargeMsg relays the outbox and returns the ChargeRequested message for
// id, committing the events before it.
func (r *rig) chargeMsg(t *testing.T, id string) eventlog.Message {
	t.Helper()
	r.svc.RelayOutbox(1000)
	p := r.log.PartitionFor(id)
	for {
		m, ok := r.log.Next(p)
		if !ok {
			t.Fatalf("no ChargeRequested for %s", id)
		}
		if m.Key == id && m.Type == order.EvChargeRequested {
			return m
		}
		r.log.Commit(p, m.Offset)
	}
}

func (r *rig) mustOrder(t *testing.T, id string) order.Order {
	t.Helper()
	o, err := r.db.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func (r *rig) livecharges() []payment.Charge {
	var out []payment.Charge
	for _, c := range r.psp.Charges() {
		if !c.Declined && !c.Refunded {
			out = append(out, c)
		}
	}
	return out
}

// A whole drop on real time: 10K users, 2K seats, a flaky PSP, concurrent
// workers. At the end money and seats must agree exactly.
func TestDropEndToEndWithFlakyPSP(t *testing.T) {
	r := newRig(20, 100, nil)
	r.psp.TimeoutRate, r.psp.LostReplyRate, r.psp.DeclineRate = 0.10, 0.05, 0.03
	r.w.Breaker.Threshold = 50

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.svc.RunBackground(ctx, 50*time.Millisecond, 2*time.Millisecond)
	parts := make([]int, r.log.Partitions())
	for i := range parts {
		parts[i] = i
	}
	go r.w.Run(ctx, parts)

	var wg sync.WaitGroup
	var next atomic.Int64
	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := next.Add(1); i <= 10_000; i = next.Add(1) {
				o, err := r.svc.Reserve(fmt.Sprintf("u%d", i), []string{"A", "B"}[i%2], 1+rand.IntN(4))
				if err != nil {
					continue
				}
				if rand.Float64() < 0.6 {
					if _, err := r.svc.StartPayment(o.ID); err != nil {
						t.Errorf("start payment: %v", err)
					}
				}
			}
		}()
	}
	wg.Wait()

	deadline := time.Now().Add(30 * time.Second)
	for {
		lag, _ := r.log.Lag(time.Now())
		if lag == 0 && r.counts(t)[order.PaymentPending] == 0 && len(r.pending(t)) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("pipeline did not drain: lag=%d statuses=%v", lag, r.counts(t))
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()

	rep := r.rec.Run(context.Background())
	if !rep.Clean() || rep.SoldNotPaid != 0 {
		t.Fatalf("reconciliation alarms: %+v", rep)
	}
	counts := r.counts(t)
	paidSeats := 0
	for _, o := range r.all(t) {
		if o.Status == order.Paid {
			paidSeats += len(o.Seats)
		}
	}
	live := r.livecharges()
	if len(live) != counts[order.Paid] {
		t.Fatalf("%d live charges for %d paid orders", len(live), counts[order.Paid])
	}
	seen := map[string]bool{}
	for _, c := range live {
		if seen[c.IdempotencyKey] {
			t.Fatalf("order %s charged twice", c.IdempotencyKey)
		}
		seen[c.IdempotencyKey] = true
	}
	if st := r.seats.Stats(); st.Sold != paidSeats {
		t.Fatalf("redis sold %d seats, DB has %d paid seats", st.Sold, paidSeats)
	}
	if err := r.seats.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
}

// Reservation expired mid-payment: the PSP answers after the hold ran out.
// Seats must not be sold, money must go back.
func TestChargeLandsAfterExpiryIsRefunded(t *testing.T) {
	clk := newClock()
	r := newRig(1, 4, clk)
	o, err := r.svc.Reserve("alice", "A", 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.svc.StartPayment(o.ID); err != nil {
		t.Fatal(err)
	}
	r.w.PSP = slowPSP{PSP: r.psp, during: func() { clk.Advance(11 * time.Minute) }}
	r.step(t)

	got := r.mustOrder(t, o.ID)
	if got.Status != order.Refunded || got.Payment != order.PayRefunded {
		t.Fatalf("order %s/%s, want REFUNDED", got.Status, got.Payment)
	}
	if len(r.livecharges()) != 0 || len(r.psp.Charges()) != 1 {
		t.Fatalf("charges: %+v", r.psp.Charges())
	}
	if st := r.seats.Stats(); st.Free != 4 {
		t.Fatalf("seats not returned: %+v", st)
	}
}

type slowPSP struct {
	payment.PSP
	during func()
}

func (s slowPSP) Charge(ctx context.Context, key string, amount int64) (payment.Charge, error) {
	c, err := s.PSP.Charge(ctx, key, amount)
	s.during()
	return c, err
}

// The PSP charged but the reply was lost (client saw a timeout). The retry
// must find the charge instead of charging again.
func TestLostReplyThenRetryChargesOnce(t *testing.T) {
	r := newRig(1, 4, newClock())
	o, _ := r.svc.Reserve("alice", "A", 1)
	_, _ = r.svc.StartPayment(o.ID)
	r.psp.LostReplyRate = 1
	r.step(t)
	if got := r.mustOrder(t, o.ID); got.Payment != order.PayUnknown {
		t.Fatalf("after lost reply: %s/%s", got.Status, got.Payment)
	}
	r.psp.LostReplyRate = 0
	r.step(t)
	if got := r.mustOrder(t, o.ID); got.Status != order.Paid {
		t.Fatalf("after retry: %s", got.Status)
	}
	if n := len(r.psp.Charges()); n != 1 {
		t.Fatalf("PSP made %d charges, want 1", n)
	}
}

// Payment succeeded but the order write failed (DB down after the charge).
// The redelivered message completes the order with the same charge.
func TestChargeOkButOrderWriteFails(t *testing.T) {
	r := newRig(1, 4, newClock())
	o, _ := r.svc.Reserve("alice", "A", 1)
	_, _ = r.svc.StartPayment(o.ID)
	m := r.chargeMsg(t, o.ID)

	r.w.PSP = slowPSP{PSP: r.psp, during: func() { r.db.SetFailWrites(true) }}
	if ack, _ := r.w.Handle(context.Background(), m); ack {
		t.Fatal("must not ack when the result could not be stored")
	}
	r.db.SetFailWrites(false)
	r.w.PSP = r.psp
	if ack, err := r.w.Handle(context.Background(), m); !ack {
		t.Fatalf("redelivery: %v", err)
	}
	if got := r.mustOrder(t, o.ID); got.Status != order.Paid {
		t.Fatalf("status %s", got.Status)
	}
	if n := len(r.psp.Charges()); n != 1 {
		t.Fatalf("PSP made %d charges, want 1", n)
	}
}

// Consumer crashed after doing the work but before committing the offset.
func TestConsumerCrashRedelivery(t *testing.T) {
	r := newRig(1, 4, newClock())
	o, _ := r.svc.Reserve("alice", "A", 1)
	_, _ = r.svc.StartPayment(o.ID)
	p := r.log.PartitionFor(o.ID)
	m := r.chargeMsg(t, o.ID)
	if ack, _ := r.w.Handle(context.Background(), m); !ack {
		t.Fatal("first delivery")
	}
	// crash: no Commit. Same message again.
	m2, _ := r.log.Next(p)
	if m2.Offset != m.Offset {
		t.Fatal("expected redelivery of the same offset")
	}
	if ack, _ := r.w.Handle(context.Background(), m2); !ack {
		t.Fatal("redelivery must ack")
	}
	if r.w.M.Paid.Load() != 1 || len(r.psp.Charges()) != 1 || r.mustOrder(t, o.ID).Status != order.Paid {
		t.Fatalf("paid=%d charges=%d", r.w.M.Paid.Load(), len(r.psp.Charges()))
	}
}

// PSP outage: the breaker opens, charges wait. When the PSP comes back
// with less than 90 s left on the hold, the order is cancelled without
// charging and the seats go back.
func TestPSPOutageBreakerThenCancelWithoutCharge(t *testing.T) {
	clk := newClock()
	r := newRig(1, 4, clk)
	o, _ := r.svc.Reserve("alice", "A", 2)
	_, _ = r.svc.StartPayment(o.ID)
	r.psp.Down.Store(true)
	for i := 0; i < 5; i++ {
		r.step(t)
	}
	if st := r.w.Breaker.State(); st != payment.Open {
		t.Fatalf("breaker %s, want open", st)
	}
	if r.w.M.BreakerRejects.Load() == 0 {
		t.Fatal("open breaker should reject calls")
	}
	clk.Advance(9 * time.Minute) // 60 s left: below the 90 s window; cooldown passed
	r.psp.Down.Store(false)
	r.step(t)
	got := r.mustOrder(t, o.ID)
	if got.Status != order.Cancelled {
		t.Fatalf("status %s/%s, want CANCELLED", got.Status, got.Payment)
	}
	if n := len(r.psp.Charges()); n != 0 {
		t.Fatalf("%d charges, want 0", n)
	}
	if st := r.seats.Stats(); st.Free != 4 {
		t.Fatalf("seats %+v", st)
	}
}

// The reconciler refunds a charge with no paid order and a duplicate charge.
func TestReconcilerRefundsOrphanAndDuplicateCharges(t *testing.T) {
	r := newRig(1, 10, newClock())
	ctx := context.Background()

	// Orphan 1: a charge for an order id the DB never saw.
	_, _ = r.psp.Charge(ctx, "ord-ghost", 100)
	// Orphan 2: a charge for an order that expired without paying.
	o1, _ := r.svc.Reserve("alice", "A", 1)
	r.clk.Advance(11 * time.Minute)
	r.svc.Sweep()
	_, _ = r.psp.Charge(ctx, o1.ID, o1.Amount)
	// Duplicate: a paid order charged a second time under a fresh key bug.
	o2, _ := r.svc.Reserve("bob", "A", 1)
	_, _ = r.svc.StartPayment(o2.ID)
	r.step(t)
	r.psp.DisableIdemKey = true
	_, _ = r.psp.Charge(ctx, o2.ID, o2.Amount)
	r.psp.DisableIdemKey = false

	rep := r.rec.Run(ctx)
	if rep.OrphanChargesRefunded != 2 || rep.DuplicateRefunded != 1 {
		t.Fatalf("report %+v", rep)
	}
	if got := r.mustOrder(t, o1.ID); got.Status != order.Refunded {
		t.Fatalf("expired order %s", got.Status)
	}
	if got := r.mustOrder(t, o2.ID); got.Status != order.Paid {
		t.Fatalf("paid order %s", got.Status)
	}
	if live := r.livecharges(); len(live) != 1 || live[0].IdempotencyKey != o2.ID {
		t.Fatalf("live charges %+v", live)
	}
	if again := r.rec.Run(ctx); again.OrphanChargesRefunded+again.DuplicateRefunded != 0 {
		t.Fatalf("second pass should be a no-op: %+v", again)
	}
}

// DB write fails right after the seats were held: the hold is released.
func TestOrderWriteFailureReleasesHold(t *testing.T) {
	r := newRig(1, 4, newClock())
	r.db.SetFailWrites(true)
	if _, err := r.svc.Reserve("alice", "A", 4); !errors.Is(err, order.ErrInjected) {
		t.Fatalf("want injected failure, got %v", err)
	}
	if st := r.seats.Stats(); st.Free != 4 {
		t.Fatalf("hold leaked: %+v", st)
	}
	r.db.SetFailWrites(false)
	if _, err := r.svc.Reserve("alice", "A", 4); err != nil {
		t.Fatalf("user must be able to retry: %v", err)
	}
}

// Expired seats can be bought by the next user: the sweeper frees the DB
// guard before it frees Redis, so the unique index does not block resale.
func TestExpiredSeatsAreResold(t *testing.T) {
	r := newRig(1, 4, newClock())
	o, _ := r.svc.Reserve("alice", "A", 4)
	if _, err := r.svc.Reserve("bob", "A", 1); !errors.Is(err, seats.ErrSoldOut) {
		t.Fatalf("want sold out, got %v", err)
	}
	r.clk.Advance(10 * time.Minute)
	if n := r.svc.Sweep(); n != 1 {
		t.Fatalf("swept %d", n)
	}
	if got := r.mustOrder(t, o.ID); got.Status != order.Expired {
		t.Fatalf("status %s", got.Status)
	}
	if _, err := r.svc.Reserve("bob", "A", 4); err != nil {
		t.Fatalf("resale: %v", err)
	}
}
