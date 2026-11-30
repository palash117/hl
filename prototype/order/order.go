// Package order models the relational system of record (Postgres/Aurora in
// production, see db/schema.sql at the repo root). One mutex stands in for a
// serializable transaction: every exported method is one transaction.
//
// Two guards matter:
//   - live seat uniqueness: a seat may belong to at most one order whose
//     status is HELD, PAYMENT_PENDING or PAID (partial unique index), so the
//     DB refuses a double-sell even if the Redis tier is wrong;
//   - the outbox: every state change appends an event in the same
//     transaction, and a relay publishes it to the log afterwards.
package order

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Status of an order.
type Status string

const (
	Held           Status = "HELD"
	PaymentPending Status = "PAYMENT_PENDING"
	Paid           Status = "PAID"
	Failed         Status = "FAILED"    // PSP declined; no money moved
	Cancelled      Status = "CANCELLED" // gave up before charging; no money moved
	Expired        Status = "EXPIRED"   // hold ran out before confirmation
	Refunded       Status = "REFUNDED"  // money moved, then returned
)

// Live statuses own their seats.
func (s Status) Live() bool { return s == Held || s == PaymentPending || s == Paid }

// Terminal statuses never change again. EXPIRED is not terminal: a late
// charge can still move it to REFUNDED.
func (s Status) Terminal() bool {
	return s == Paid || s == Failed || s == Cancelled || s == Refunded
}

// Payment is the order's view of money movement (the payments table).
type Payment string

const (
	PayNone     Payment = ""
	PayUnknown  Payment = "UNKNOWN" // a charge was attempted; outcome not yet known
	PayCaptured Payment = "CAPTURED"
	PayDeclined Payment = "DECLINED"
	PayRefunded Payment = "REFUNDED"
)

// Order row plus its seat lines.
type Order struct {
	ID       string
	UserID   string
	HoldID   string
	Seats    []string
	Amount   int64 // minor units
	Status   Status
	Payment  Payment
	ChargeID string
	Attempts int
	// HoldExpiresAt is the hold's absolute expiry (orders.hold_expires_at).
	HoldExpiresAt time.Time
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// Event is an outbox row.
type Event struct {
	Seq     int64
	Type    string
	OrderID string
	At      time.Time
}

// Event types.
const (
	EvOrderHeld       = "OrderHeld"
	EvChargeRequested = "ChargeRequested"
	EvOrderPaid       = "OrderPaid"
	EvOrderClosed     = "OrderClosed"
)

var (
	ErrNotFound          = errors.New("order: not found")
	ErrDuplicate         = errors.New("order: id already exists")
	ErrSeatTaken         = errors.New("order: unique violation on (sale_id, seat_id) for a live order")
	ErrInvalidTransition = errors.New("order: invalid status transition")
	ErrInjected          = errors.New("order: injected write failure")
)

// DB is the in-memory Store.
type DB struct {
	now func() time.Time

	mu       sync.Mutex
	orders   map[string]*Order
	byHold   map[string]string
	liveSeat map[string]string // seat -> order id, for live orders only
	outbox   []Event
	seq      int64

	failWrites atomic.Bool
}

// SetFailWrites makes every write fail, to simulate a DB outage.
func (db *DB) SetFailWrites(fail bool) { db.failWrites.Store(fail) }

// New returns an empty DB. now may be nil.
func New(now func() time.Time) *DB {
	if now == nil {
		now = time.Now
	}
	return &DB{
		now:      now,
		orders:   make(map[string]*Order),
		byHold:   make(map[string]string),
		liveSeat: make(map[string]string),
	}
}

func (db *DB) emit(typ, orderID string, at time.Time) {
	db.seq++
	db.outbox = append(db.outbox, Event{Seq: db.seq, Type: typ, OrderID: orderID, At: at})
}

// CreateHeld inserts a HELD order and its seats, plus an OrderHeld event.
func (db *DB) CreateHeld(o Order) error {
	if db.failWrites.Load() {
		return ErrInjected
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if _, dup := db.orders[o.ID]; dup {
		return ErrDuplicate
	}
	for _, seat := range o.Seats {
		if other, taken := db.liveSeat[seat]; taken {
			return fmt.Errorf("%w: seat %s owned by %s", ErrSeatTaken, seat, other)
		}
	}
	now := db.now()
	row := o
	row.Seats = append([]string(nil), o.Seats...)
	row.Status, row.Payment = Held, PayNone
	row.CreatedAt, row.UpdatedAt = now, now
	db.orders[row.ID] = &row
	db.byHold[row.HoldID] = row.ID
	for _, seat := range row.Seats {
		db.liveSeat[seat] = row.ID
	}
	db.emit(EvOrderHeld, row.ID, now)
	return nil
}

// Update applies fn to the order in one transaction if its status is one of
// from. fn may change Status, Payment, ChargeID and Attempts; seat ownership
// and the outbox follow automatically. event, if non-empty, is emitted.
func (db *DB) Update(id string, from []Status, event string, fn func(*Order)) (Order, error) {
	if db.failWrites.Load() {
		return Order{}, ErrInjected
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	o, ok := db.orders[id]
	if !ok {
		return Order{}, ErrNotFound
	}
	allowed := false
	for _, s := range from {
		if o.Status == s {
			allowed = true
			break
		}
	}
	if !allowed {
		return copyOrder(o), fmt.Errorf("%w: %s is %s", ErrInvalidTransition, id, o.Status)
	}
	wasLive := o.Status.Live()
	next := *o
	fn(&next)
	if !wasLive && next.Status.Live() {
		return copyOrder(o), fmt.Errorf("%w: cannot revive %s", ErrInvalidTransition, id)
	}
	next.UpdatedAt = db.now()
	*o = next
	if wasLive && !o.Status.Live() {
		for _, seat := range o.Seats {
			if db.liveSeat[seat] == o.ID {
				delete(db.liveSeat, seat)
			}
		}
	}
	if event != "" {
		db.emit(event, o.ID, o.UpdatedAt)
	}
	return copyOrder(o), nil
}

// Get reads one order.
func (db *DB) Get(id string) (Order, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	o, ok := db.orders[id]
	if !ok {
		return Order{}, ErrNotFound
	}
	return copyOrder(o), nil
}

// ByHold finds the order created for a hold.
func (db *DB) ByHold(holdID string) (Order, error) {
	db.mu.Lock()
	id, ok := db.byHold[holdID]
	db.mu.Unlock()
	if !ok {
		return Order{}, ErrNotFound
	}
	return db.Get(id)
}

// All returns every order sorted by id (for reconciliation and tests).
func (db *DB) All() ([]Order, error) {
	db.mu.Lock()
	out := make([]Order, 0, len(db.orders))
	for _, o := range db.orders {
		out = append(out, copyOrder(o))
	}
	db.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// CountByStatus is a cheap aggregate for dashboards.
func (db *DB) CountByStatus() (map[Status]int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	out := make(map[Status]int)
	for _, o := range db.orders {
		out[o.Status]++
	}
	return out, nil
}

// PendingOutbox returns up to max unpublished events, oldest first.
func (db *DB) PendingOutbox(max int) ([]Event, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if max > len(db.outbox) {
		max = len(db.outbox)
	}
	return append([]Event(nil), db.outbox[:max]...), nil
}

// MarkPublished deletes outbox rows up to and including seq. A relay crash
// between publish and this call causes a duplicate publish, never a loss.
func (db *DB) MarkPublished(seq int64) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	i := sort.Search(len(db.outbox), func(i int) bool { return db.outbox[i].Seq > seq })
	db.outbox = append(db.outbox[:0:0], db.outbox[i:]...)
	return nil
}

func copyOrder(o *Order) Order {
	c := *o
	c.Seats = append([]string(nil), o.Seats...)
	return c
}
