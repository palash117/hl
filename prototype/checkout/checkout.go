// Package checkout is the reservation service: it ties the seat tier
// (Redis) to the system of record (Postgres) and runs the hold sweeper and
// the outbox relay.
//
// Ordering rules that keep the two stores consistent:
//   - Reserve: hold seats in Redis, then write the order. If the DB write
//     fails, release the hold. The DB unique guard is the last line of
//     defence if Redis ever hands out a seat twice.
//   - Sweep: expire the order in the DB first, then release seats in
//     Redis, so a seat is never free in Redis while a live order owns it.
//   - Payment never starts unless the hold has MinChargeWindow left.
package checkout

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"flashsale/eventlog"
	"flashsale/order"
	"flashsale/seats"
)

// ErrOrderClosed is returned when paying for an order that is no longer HELD.
var ErrOrderClosed = errors.New("checkout: order is closed")

// Service is the reservation service.
type Service struct {
	Seats           *seats.Store
	DB              order.Store
	Log             *eventlog.Log
	Now             func() time.Time
	MinChargeWindow time.Duration    // default 90 s
	Price           map[string]int64 // per seat, by tier, minor units

	ids atomic.Uint64
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *Service) window() time.Duration {
	if s.MinChargeWindow > 0 {
		return s.MinChargeWindow
	}
	return 90 * time.Second
}

func (s *Service) newOrderID() string {
	return fmt.Sprintf("ord-%08d-%04x", s.ids.Add(1), rand.IntN(1<<16))
}

// Reserve holds qty best-available seats in tier and creates a HELD order.
func (s *Service) Reserve(userID, tier string, qty int) (order.Order, error) {
	h, err := s.Seats.Hold(userID, tier, qty)
	if err != nil {
		return order.Order{}, err
	}
	o := order.Order{
		ID:     s.newOrderID(),
		UserID: userID,
		HoldID: h.ID,
		Seats:  h.Seats,
		Amount: s.Price[tier] * int64(qty),

		HoldExpiresAt: h.ExpiresAt,
	}
	if err := s.DB.CreateHeld(o); err != nil {
		if !definite(err) {
			// Timeout or lost connection: the insert may have committed.
			// Look before compensating, or we would free seats that a live
			// order still owns.
			got, gerr := s.DB.Get(o.ID)
			if gerr == nil {
				return got, nil
			}
			if !errors.Is(gerr, order.ErrNotFound) {
				// Unknown either way: keep the hold. The sweeper settles it
				// at expiry (EXPIRED if the order exists, else release).
				return order.Order{}, err
			}
		}
		// Compensate. If this release also fails, the sweeper finds a hold
		// with no order after expiry and releases it then.
		_ = s.Seats.Release(h.ID)
		return order.Order{}, err
	}
	return s.DB.Get(o.ID)
}

// definite reports whether a failed write certainly did not commit.
func definite(err error) bool {
	return errors.Is(err, order.ErrSeatTaken) || errors.Is(err, order.ErrDuplicate) ||
		errors.Is(err, order.ErrInjected)
}

// StartPayment moves a HELD order to PAYMENT_PENDING and queues the charge.
// Safe to retry.
func (s *Service) StartPayment(orderID string) (order.Order, error) {
	o, err := s.DB.Get(orderID)
	if err != nil {
		return o, err
	}
	switch o.Status {
	case order.PaymentPending, order.Paid:
		return o, nil
	case order.Held:
	default:
		return o, ErrOrderClosed
	}
	if err := s.Seats.StartCharge(o.HoldID, s.window()); err != nil {
		return o, err
	}
	o, err = s.DB.Update(orderID, []order.Status{order.Held}, order.EvChargeRequested, func(o *order.Order) {
		o.Status = order.PaymentPending
	})
	if errors.Is(err, order.ErrInvalidTransition) && (o.Status == order.PaymentPending || o.Status == order.Paid) {
		return o, nil // a concurrent retry won
	}
	return o, err
}

// Sweep releases every hold whose expiry has passed. It returns how many
// holds it released.
func (s *Service) Sweep() int {
	released := 0
	for _, h := range s.Seats.Expired(s.now()) {
		o, err := s.DB.ByHold(h.ID)
		switch {
		case errors.Is(err, order.ErrNotFound):
			// Order write failed and its compensation failed too.
		case err != nil:
			continue
		case o.Status == order.Held || o.Status == order.PaymentPending:
			_, err := s.DB.Update(o.ID, []order.Status{order.Held, order.PaymentPending}, order.EvOrderClosed,
				func(o *order.Order) { o.Status = order.Expired })
			if err != nil && !errors.Is(err, order.ErrInvalidTransition) {
				continue // DB down: keep seats held, retry next tick
			}
		case o.Status == order.Paid:
			continue // cannot happen: Paid implies the hold was confirmed
		}
		if s.Seats.Release(h.ID) == nil {
			released++
		}
	}
	return released
}

// RelayOutbox publishes up to max outbox events to the log.
func (s *Service) RelayOutbox(max int) int {
	evs, err := s.DB.PendingOutbox(max)
	if err != nil {
		return 0 // DB unreachable: retry next tick
	}
	for _, ev := range evs {
		s.Log.Publish(ev.OrderID, ev.Type)
	}
	if len(evs) > 0 {
		// If this fails the events are published again: at-least-once.
		_ = s.DB.MarkPublished(evs[len(evs)-1].Seq)
	}
	return len(evs)
}

// RunBackground runs the sweeper and outbox relay until ctx is done.
func (s *Service) RunBackground(ctx context.Context, sweepEvery, relayEvery time.Duration) {
	sweep := time.NewTicker(sweepEvery)
	relay := time.NewTicker(relayEvery)
	defer sweep.Stop()
	defer relay.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-sweep.C:
			s.Sweep()
		case <-relay.C:
			for s.RelayOutbox(1000) == 1000 {
			}
		}
	}
}
