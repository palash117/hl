// Package recon is the real-time reconciler. It compares the three sources
// of truth (seat tier, order DB, PSP) and repairs what the online path could
// not: charges with no paid order, duplicate charges, and holds stuck past
// expiry. It also reports invariants that must never break (double-sold
// seats, paid orders without a charge) so they can page someone.
//
// In production it runs every 30 s over a sliding window, reading the PSP's
// settlement API and the orders replica (queries R1-R6 in db/schema.sql).
package recon

import (
	"context"
	"errors"
	"time"

	"flashsale/checkout"
	"flashsale/order"
	"flashsale/payment"
	"flashsale/seats"
)

// ChargeLister is the PSP's list/settlement API.
type ChargeLister interface {
	Charges() []payment.Charge
}

// Report of one run. The first group are repairs, the second are alarms.
type Report struct {
	OrphanChargesRefunded int // money taken for an order that is not PAID
	DuplicateRefunded     int // a second live charge for one order
	StuckHolds            int // holds past expiry + grace, released by this run

	DoubleSold        []string // seats owned by more than one PAID order: must be empty
	PaidWithoutCharge int      // PAID orders with no captured charge: must be 0
	SoldNotPaid       int      // seats SOLD in Redis without a PAID order (transient if > 0 briefly)

	Err error // the pass could not read its inputs; nothing was repaired
}

// Clean reports whether no alarm fired.
func (r Report) Clean() bool {
	return r.Err == nil && len(r.DoubleSold) == 0 && r.PaidWithoutCharge == 0
}

// Reconciler wires the stores together.
type Reconciler struct {
	Seats    *seats.Store
	DB       order.Store
	PSP      payment.PSP
	Charges  ChargeLister
	Checkout *checkout.Service
	Now      func() time.Time

	HoldGrace     time.Duration // default 5 s
	InFlightGrace time.Duration // leave fresh charges to the worker; default 30 s
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func dur(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

// Run performs one reconciliation pass.
func (r *Reconciler) Run(ctx context.Context) Report {
	var rep Report
	now := r.now()

	// 1. Stuck holds: the sweeper should have released them already.
	rep.StuckHolds = len(r.Seats.Expired(now.Add(-dur(r.HoldGrace, 5*time.Second))))
	if rep.StuckHolds > 0 && r.Checkout != nil {
		r.Checkout.Sweep()
	}

	// Snapshot order matters. Orders are read BEFORE charges: an order only
	// becomes PAID after its charge exists, so every PAID order in this
	// snapshot has its charge in the later one (no false "paid without charge").
	orders, err := r.DB.All()
	if err != nil {
		// Never repair from a partial view: with orders missing, every
		// charge would look orphaned and paid orders would be refunded.
		rep.Err = err
		return rep
	}
	charges := r.Charges.Charges()

	// 2. Money: every live charge must belong to exactly one PAID order.
	live := map[string][]payment.Charge{}
	captured := map[string]bool{}
	for _, c := range charges {
		if c.Declined || c.Refunded {
			continue
		}
		live[c.IdempotencyKey] = append(live[c.IdempotencyKey], c)
		captured[c.ID] = true
	}
	for key, cs := range live {
		o, err := r.DB.Get(key)
		if err != nil && !errors.Is(err, order.ErrNotFound) {
			continue // DB unreachable: we cannot tell which charge to keep
		}
		keep := 0 // index of the charge that may stand
		if err == nil && o.Status == order.Paid {
			for i, c := range cs {
				if c.ID == o.ChargeID {
					keep = i
				}
			}
		}
		for i, c := range cs {
			if i != keep {
				if r.PSP.Refund(ctx, c.ID) == nil {
					rep.DuplicateRefunded++
				}
				continue
			}
			if r.repairCharge(ctx, o, err, c, now) {
				rep.OrphanChargesRefunded++
			}
		}
	}

	// 3. Invariants.
	owner := map[string]string{}
	for _, o := range orders {
		if o.Status != order.Paid {
			continue
		}
		if !captured[o.ChargeID] {
			rep.PaidWithoutCharge++
		}
		for _, seat := range o.Seats {
			if prev, dup := owner[seat]; dup && prev != o.ID {
				rep.DoubleSold = append(rep.DoubleSold, seat)
			}
			owner[seat] = o.ID
		}
	}
	for seat, holdID := range r.Seats.SoldSeats() {
		if _, ok := owner[seat]; ok {
			continue
		}
		// Confirm happens in Redis just before the DB write, so a fresh
		// read separates "in flight" from "really lost".
		if o, err := r.DB.ByHold(holdID); err == nil && (o.Status == order.Paid || o.Status == order.PaymentPending) {
			continue
		}
		rep.SoldNotPaid++
	}
	return rep
}

// repairCharge refunds c unless it is the settled charge of a PAID order or
// still being settled by a payment worker. It reports whether it refunded.
func (r *Reconciler) repairCharge(ctx context.Context, o order.Order, getErr error, c payment.Charge, now time.Time) bool {
	if getErr == nil {
		switch o.Status {
		case order.Paid:
			if o.ChargeID == c.ID {
				return false
			}
		case order.PaymentPending:
			if now.Sub(c.At) < dur(r.InFlightGrace, 30*time.Second) {
				return false // the worker is about to settle it
			}
			if rem, st, err := r.Seats.Remaining(o.HoldID); err == nil &&
				(st == seats.Sold || (st == seats.Charging && rem > 0)) {
				return false // seats confirmed or still confirmable: the worker finishes it
			}
		}
	} else if !errors.Is(getErr, order.ErrNotFound) {
		return false // DB unreachable: try next pass
	}
	if err := r.PSP.Refund(ctx, c.ID); err != nil {
		return false
	}
	if getErr == nil && o.Status != order.Paid {
		_, _ = r.DB.Update(o.ID,
			[]order.Status{order.PaymentPending, order.Expired, order.Cancelled, order.Failed},
			order.EvOrderClosed,
			func(x *order.Order) { x.Status, x.Payment, x.ChargeID = order.Refunded, order.PayRefunded, c.ID })
		if o.Status == order.PaymentPending {
			_ = r.Seats.Release(o.HoldID)
		}
	}
	return true
}
