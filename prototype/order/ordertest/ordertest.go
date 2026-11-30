// Package ordertest is the contract every order.Store must pass: the
// in-memory DB and the GORM store (SQLite here, Postgres when configured)
// run the same tests.
package ordertest

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"flashsale/order"
)

var run atomic.Int64

// Run runs the contract against stores made by newStore. Ids are unique per
// test, so a shared database (Postgres) needs no cleanup between runs.
func Run(t *testing.T, newStore func(t *testing.T) order.Store) {
	nonce := fmt.Sprintf("%x-%d", time.Now().UnixNano(), run.Add(1))
	id := func(t *testing.T, s string) string { return nonce + "-" + t.Name() + "-" + s }

	t.Run("LiveSeatUniqueGuard", func(t *testing.T) {
		db := newStore(t)
		seat1, seat2 := id(t, "S1"), id(t, "S2")
		if err := db.CreateHeld(order.Order{ID: id(t, "o1"), HoldID: id(t, "h1"), Seats: []string{seat1, seat2}}); err != nil {
			t.Fatal(err)
		}
		err := db.CreateHeld(order.Order{ID: id(t, "o2"), HoldID: id(t, "h2"), Seats: []string{seat2}})
		if !errors.Is(err, order.ErrSeatTaken) {
			t.Fatalf("want ErrSeatTaken, got %v", err)
		}
		if _, err := db.Get(id(t, "o2")); !errors.Is(err, order.ErrNotFound) {
			t.Fatalf("failed insert must roll back the order row, got %v", err)
		}
		// Once o1 is no longer live, the seat can be sold again.
		if _, err := db.Update(id(t, "o1"), []order.Status{order.Held}, order.EvOrderClosed,
			func(o *order.Order) { o.Status = order.Expired }); err != nil {
			t.Fatal(err)
		}
		if err := db.CreateHeld(order.Order{ID: id(t, "o2"), HoldID: id(t, "h2"), Seats: []string{seat2}}); err != nil {
			t.Fatalf("seat should be free after expiry: %v", err)
		}
	})

	t.Run("DuplicateID", func(t *testing.T) {
		db := newStore(t)
		o := order.Order{ID: id(t, "o1"), HoldID: id(t, "h1"), Seats: []string{id(t, "S1")}}
		if err := db.CreateHeld(o); err != nil {
			t.Fatal(err)
		}
		o.HoldID, o.Seats = id(t, "h2"), []string{id(t, "S2")}
		if err := db.CreateHeld(o); !errors.Is(err, order.ErrDuplicate) {
			t.Fatalf("want ErrDuplicate, got %v", err)
		}
	})

	t.Run("RoundTrip", func(t *testing.T) {
		db := newStore(t)
		exp := time.Unix(1_900_000_000, 0).UTC()
		in := order.Order{ID: id(t, "o1"), UserID: "u1", HoldID: id(t, "h1"), Amount: 30000, HoldExpiresAt: exp,
			Seats: []string{id(t, "S3"), id(t, "S1"), id(t, "S2")}}
		if err := db.CreateHeld(in); err != nil {
			t.Fatal(err)
		}
		_, err := db.Update(in.ID, []order.Status{order.Held}, order.EvChargeRequested, func(o *order.Order) {
			o.Status, o.Payment, o.Attempts = order.PaymentPending, order.PayUnknown, 1
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = db.Update(in.ID, []order.Status{order.PaymentPending}, order.EvOrderPaid, func(o *order.Order) {
			o.Status, o.Payment, o.ChargeID = order.Paid, order.PayCaptured, "ch_"+in.ID
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, get := range []func() (order.Order, error){
			func() (order.Order, error) { return db.Get(in.ID) },
			func() (order.Order, error) { return db.ByHold(in.HoldID) },
		} {
			got, err := get()
			if err != nil {
				t.Fatal(err)
			}
			if got.Status != order.Paid || got.Payment != order.PayCaptured || got.ChargeID != "ch_"+in.ID ||
				got.Attempts != 1 || got.Amount != 30000 || got.UserID != "u1" || !got.HoldExpiresAt.Equal(exp) ||
				fmt.Sprint(got.Seats) != fmt.Sprint(in.Seats) {
				t.Fatalf("round trip: %+v", got)
			}
		}
		if _, err := db.Get(id(t, "missing")); !errors.Is(err, order.ErrNotFound) {
			t.Fatalf("want ErrNotFound, got %v", err)
		}
	})

	t.Run("TransitionsAreGuarded", func(t *testing.T) {
		db := newStore(t)
		o1 := id(t, "o1")
		_ = db.CreateHeld(order.Order{ID: o1, HoldID: id(t, "h1"), Seats: []string{id(t, "x")}})
		if _, err := db.Update(o1, []order.Status{order.PaymentPending}, "", func(o *order.Order) { o.Status = order.Paid }); !errors.Is(err, order.ErrInvalidTransition) {
			t.Fatalf("HELD -> PAID without PAYMENT_PENDING must fail, got %v", err)
		}
		_, _ = db.Update(o1, []order.Status{order.Held}, "", func(o *order.Order) { o.Status = order.Expired })
		if _, err := db.Update(o1, []order.Status{order.Expired}, "", func(o *order.Order) { o.Status = order.Held }); !errors.Is(err, order.ErrInvalidTransition) {
			t.Fatalf("reviving an expired order must fail, got %v", err)
		}
	})

	t.Run("OutboxIsAtLeastOnce", func(t *testing.T) {
		db := newStore(t)
		o1 := id(t, "o1")
		_ = db.CreateHeld(order.Order{ID: o1, HoldID: id(t, "h1"), Seats: []string{id(t, "x")}})
		_, _ = db.Update(o1, []order.Status{order.Held}, order.EvChargeRequested, func(o *order.Order) { o.Status = order.PaymentPending })
		mine := func() []order.Event {
			evs, err := db.PendingOutbox(100000)
			if err != nil {
				t.Fatal(err)
			}
			var out []order.Event
			for _, e := range evs {
				if e.OrderID == o1 {
					out = append(out, e)
				}
			}
			return out
		}
		evs := mine()
		if len(evs) != 2 || evs[0].Type != order.EvOrderHeld || evs[1].Type != order.EvChargeRequested {
			t.Fatalf("outbox = %+v", evs)
		}
		if again := mine(); len(again) != 2 {
			t.Fatal("unmarked events must be redelivered")
		}
		if err := db.MarkPublished(evs[0].Seq); err != nil {
			t.Fatal(err)
		}
		if left := mine(); len(left) != 1 || left[0].Seq != evs[1].Seq {
			t.Fatalf("after mark: %+v", left)
		}
	})

	t.Run("FailWrites", func(t *testing.T) {
		db := newStore(t)
		db.SetFailWrites(true)
		defer db.SetFailWrites(false)
		if err := db.CreateHeld(order.Order{ID: id(t, "o1"), HoldID: id(t, "h1")}); !errors.Is(err, order.ErrInjected) {
			t.Fatal(err)
		}
	})

	// Many writers race for the same seat: exactly one may win. With a real
	// database this is the partial unique index at work, not a mutex.
	t.Run("ConcurrentSameSeat", func(t *testing.T) {
		db := newStore(t)
		seat := id(t, "hot")
		var wins, taken atomic.Int32
		var wg sync.WaitGroup
		for i := range 32 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				err := db.CreateHeld(order.Order{ID: id(t, fmt.Sprint("o", i)), HoldID: id(t, fmt.Sprint("h", i)), Seats: []string{seat}})
				switch {
				case err == nil:
					wins.Add(1)
				case errors.Is(err, order.ErrSeatTaken):
					taken.Add(1)
				default:
					t.Errorf("unexpected error: %v", err)
				}
			}()
		}
		wg.Wait()
		if wins.Load() != 1 || taken.Load() != 31 {
			t.Fatalf("wins=%d taken=%d, want 1 and 31", wins.Load(), taken.Load())
		}
	})

	// Two writers race to move one order out of PAYMENT_PENDING (worker
	// marks PAID, sweeper marks EXPIRED): exactly one transition may apply.
	t.Run("ConcurrentTransition", func(t *testing.T) {
		db := newStore(t)
		for n := range 20 {
			oid := id(t, fmt.Sprint("o", n))
			_ = db.CreateHeld(order.Order{ID: oid, HoldID: id(t, fmt.Sprint("h", n)), Seats: []string{id(t, fmt.Sprint("s", n))}})
			_, _ = db.Update(oid, []order.Status{order.Held}, "", func(o *order.Order) { o.Status = order.PaymentPending })
			var ok atomic.Int32
			var wg sync.WaitGroup
			for _, to := range []order.Status{order.Paid, order.Expired, order.Paid, order.Expired} {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_, err := db.Update(oid, []order.Status{order.PaymentPending}, "", func(o *order.Order) { o.Status = to })
					if err == nil {
						ok.Add(1)
					} else if !errors.Is(err, order.ErrInvalidTransition) {
						t.Errorf("unexpected error: %v", err)
					}
				}()
			}
			wg.Wait()
			if ok.Load() != 1 {
				t.Fatalf("order %d: %d transitions applied, want 1", n, ok.Load())
			}
		}
	})

	t.Run("AllAndCounts", func(t *testing.T) {
		db := newStore(t)
		before, err := db.CountByStatus()
		if err != nil {
			t.Fatal(err)
		}
		for i := range 3 {
			_ = db.CreateHeld(order.Order{ID: id(t, fmt.Sprint("o", i)), HoldID: id(t, fmt.Sprint("h", i)), Seats: []string{id(t, fmt.Sprint("s", i))}})
		}
		_, _ = db.Update(id(t, "o1"), []order.Status{order.Held}, "", func(o *order.Order) { o.Status = order.Cancelled })
		after, err := db.CountByStatus()
		if err != nil {
			t.Fatal(err)
		}
		if after[order.Held]-before[order.Held] != 2 || after[order.Cancelled]-before[order.Cancelled] != 1 {
			t.Fatalf("counts before=%v after=%v", before, after)
		}
		all, err := db.All()
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for i, o := range all {
			if i > 0 && all[i-1].ID >= o.ID {
				t.Fatal("All must be sorted by id")
			}
			if len(o.ID) > len(nonce) && o.ID[:len(nonce)] == nonce && len(o.Seats) == 1 {
				n++
			}
		}
		if n < 3 {
			t.Fatalf("All returned %d of this test's orders", n)
		}
	})
}
