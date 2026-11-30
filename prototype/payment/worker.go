// Package payment holds the asynchronous payment pipeline: a fake PSP, a
// circuit breaker, a shared rate limiter, full-jitter backoff and the worker
// that consumes ChargeRequested events.
//
// Exactly-once *effects* come from three layers, not from the log:
//  1. the PSP deduplicates on Idempotency-Key = order_id;
//  2. the worker records intent (payment=UNKNOWN) before calling the PSP,
//     and on any retry asks the PSP what happened before charging again;
//  3. order transitions are guarded by expected-status checks, so a
//     redelivered message cannot move an order twice.
package payment

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"flashsale/eventlog"
	"flashsale/order"
	"flashsale/seats"
)

// Metrics are counters a real service would export to Prometheus.
type Metrics struct {
	Paid, Declined, Refunded, Cancelled, Retries, Parked, BreakerRejects atomic.Int64
}

// Worker consumes ChargeRequested events.
type Worker struct {
	Seats   *seats.Store
	DB      order.Store
	Log     *eventlog.Log
	PSP     PSP
	Breaker *Breaker
	Limiter *Limiter // may be nil

	Timeout         time.Duration // per PSP call; default 8 s
	MinChargeWindow time.Duration // default 90 s; must match checkout
	MaxAttempts     int           // then park for the reconciler; default 20
	BackoffBase     time.Duration // default 100 ms
	BackoffMax      time.Duration // default 10 s

	M Metrics
}

func (w *Worker) timeout() time.Duration { return or(w.Timeout, 8*time.Second) }
func (w *Worker) window() time.Duration  { return or(w.MinChargeWindow, 90*time.Second) }

func or(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

// errRetry tells the consumer loop to back off and redeliver.
var errRetry = errors.New("payment: retry later")

// Handle processes one message. ack=true means commit the offset.
func (w *Worker) Handle(ctx context.Context, m eventlog.Message) (ack bool, err error) {
	if m.Type != order.EvChargeRequested {
		return true, nil
	}
	o, err := w.DB.Get(m.Key)
	if errors.Is(err, order.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	switch {
	case o.Status.Terminal():
		return true, nil // redelivery of a finished order
	case o.Status == order.Expired && o.Payment == order.PayNone:
		return true, nil // expired before we ever charged
	case o.Status != order.PaymentPending && o.Status != order.Expired:
		return true, nil
	}

	if o.Payment == order.PayUnknown {
		// A previous attempt may have charged. Ask before charging again.
		if !w.Breaker.Allow() {
			w.M.BreakerRejects.Add(1)
			return false, errRetry
		}
		c, err := w.lookup(ctx, o.ID)
		switch {
		case err == nil:
			w.Breaker.Success()
			return w.settle(ctx, o, c)
		case errors.Is(err, ErrNoCharge):
			w.Breaker.Success()
			if o.Status == order.Expired {
				return true, nil // nothing charged; a late phantom charge is the reconciler's job
			}
		default:
			w.Breaker.Failure()
			return false, err
		}
	}

	// About to charge (first time, or again after the PSP confirmed no charge).
	if !w.enoughTimeLeft(o) {
		return w.cancel(o)
	}
	if w.Breaker.Blocked() {
		w.M.BreakerRejects.Add(1)
		return false, errRetry // cheap pre-check; Allow() below decides
	}
	if w.Limiter != nil {
		if err := w.Limiter.Wait(ctx); err != nil {
			return false, err
		}
	}
	// Record intent before the call, in its own transaction.
	o, err = w.DB.Update(o.ID, []order.Status{order.PaymentPending}, "", func(o *order.Order) {
		o.Payment = order.PayUnknown
		o.Attempts++
	})
	if err != nil {
		if errors.Is(err, order.ErrInvalidTransition) {
			return true, nil // expired/cancelled meanwhile; nothing charged
		}
		return false, err
	}
	if !w.Breaker.Allow() {
		w.M.BreakerRejects.Add(1)
		return false, errRetry // next delivery will Lookup first, then charge
	}
	cctx, cancel := context.WithTimeout(ctx, w.timeout())
	c, err := w.PSP.Charge(cctx, o.ID, o.Amount)
	cancel()
	switch {
	case err == nil:
		w.Breaker.Success()
		return w.settle(ctx, o, c)
	case errors.Is(err, ErrDeclined):
		w.Breaker.Success()
		return w.decline(o, c)
	default: // timeout, 429, 5xx: outcome unknown, stay UNKNOWN
		w.Breaker.Failure()
		if max := w.MaxAttempts; o.Attempts >= or2(max, 20) {
			w.M.Parked.Add(1)
			return true, nil // parked: the reconciler resolves UNKNOWN orders
		}
		return false, err
	}
}

func or2(v, def int) int {
	if v > 0 {
		return v
	}
	return def
}

func (w *Worker) lookup(ctx context.Context, key string) (Charge, error) {
	cctx, cancel := context.WithTimeout(ctx, w.timeout())
	defer cancel()
	return w.PSP.Lookup(cctx, key)
}

func (w *Worker) enoughTimeLeft(o order.Order) bool {
	if o.Status != order.PaymentPending {
		return false
	}
	rem, st, err := w.Seats.Remaining(o.HoldID)
	return err == nil && st == seats.Charging && rem >= w.window()
}

// settle handles a captured charge: confirm seats, or refund if too late.
func (w *Worker) settle(ctx context.Context, o order.Order, c Charge) (bool, error) {
	if c.Declined {
		return w.decline(o, c)
	}
	if c.Refunded {
		_, err := w.DB.Update(o.ID, []order.Status{order.PaymentPending, order.Expired}, order.EvOrderClosed,
			func(o *order.Order) { o.Status, o.Payment, o.ChargeID = order.Refunded, order.PayRefunded, c.ID })
		return err == nil || errors.Is(err, order.ErrInvalidTransition), err
	}
	cerr := w.Seats.Confirm(o.HoldID)
	if cerr == nil {
		_, err := w.DB.Update(o.ID, []order.Status{order.PaymentPending}, order.EvOrderPaid, func(o *order.Order) {
			o.Status, o.Payment, o.ChargeID = order.Paid, order.PayCaptured, c.ID
		})
		if err == nil {
			w.M.Paid.Add(1)
			return true, nil
		}
		if cur, gerr := w.DB.Get(o.ID); gerr == nil && cur.Status == order.Paid {
			return true, nil
		}
		return false, err // DB down: retry; Lookup + Confirm are idempotent
	}
	// Strict expiry: the hold is gone, so the money goes back.
	if err := w.PSP.Refund(ctx, c.ID); err != nil {
		return false, err
	}
	_, err := w.DB.Update(o.ID, []order.Status{order.PaymentPending, order.Expired}, order.EvOrderClosed,
		func(o *order.Order) { o.Status, o.Payment, o.ChargeID = order.Refunded, order.PayRefunded, c.ID })
	if err != nil && !errors.Is(err, order.ErrInvalidTransition) {
		return false, err // refund is idempotent, safe to redo
	}
	_ = w.Seats.Release(o.HoldID)
	w.M.Refunded.Add(1)
	return true, nil
}

func (w *Worker) decline(o order.Order, c Charge) (bool, error) {
	_, err := w.DB.Update(o.ID, []order.Status{order.PaymentPending, order.Expired}, order.EvOrderClosed,
		func(o *order.Order) { o.Status, o.Payment, o.ChargeID = order.Failed, order.PayDeclined, c.ID })
	if err != nil && !errors.Is(err, order.ErrInvalidTransition) {
		return false, err
	}
	_ = w.Seats.Release(o.HoldID)
	w.M.Declined.Add(1)
	return true, nil
}

func (w *Worker) cancel(o order.Order) (bool, error) {
	if o.Status == order.PaymentPending {
		_, err := w.DB.Update(o.ID, []order.Status{order.PaymentPending}, order.EvOrderClosed,
			func(o *order.Order) { o.Status = order.Cancelled })
		if err != nil && !errors.Is(err, order.ErrInvalidTransition) {
			return false, err
		}
	}
	_ = w.Seats.Release(o.HoldID)
	w.M.Cancelled.Add(1)
	return true, nil
}

// Run consumes the given partitions until ctx ends, one goroutine per
// partition so ordering per order_id is kept.
func (w *Worker) Run(ctx context.Context, partitions []int) {
	var wg sync.WaitGroup
	for _, p := range partitions {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			w.consume(ctx, p)
		}(p)
	}
	wg.Wait()
}

func (w *Worker) consume(ctx context.Context, p int) {
	idle := time.NewTicker(5 * time.Millisecond)
	defer idle.Stop()
	attempt := 0
	for ctx.Err() == nil {
		m, ok := w.Log.Next(p)
		if !ok {
			select {
			case <-ctx.Done():
				return
			case <-idle.C:
			}
			continue
		}
		ack, _ := w.Handle(ctx, m)
		if ack {
			w.Log.Commit(p, m.Offset)
			attempt = 0
			continue
		}
		w.M.Retries.Add(1)
		select {
		case <-ctx.Done():
			return
		case <-time.After(Backoff(attempt, or(w.BackoffBase, 100*time.Millisecond), or(w.BackoffMax, 10*time.Second))):
		}
		attempt++
	}
}
