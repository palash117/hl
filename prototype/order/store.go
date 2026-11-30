package order

// Store is the order system of record. Every method is one transaction.
//
// Two implementations:
//   - DB (this package): in memory, one mutex; fast, for unit and e2e tests;
//   - gormstore.Store: GORM over Postgres (production, through PgBouncer) or
//     SQLite (local runs), with a bounded connection pool.
//
// Both must pass the same contract tests (package ordertest).
type Store interface {
	// CreateHeld inserts a HELD order, its seats and an OrderHeld event.
	// It returns ErrSeatTaken if a seat already belongs to a live order and
	// ErrDuplicate if the id exists.
	CreateHeld(o Order) error
	// Update applies fn if the order's status is one of from. fn may change
	// Status, Payment, ChargeID and Attempts. Seat ownership and the outbox
	// follow automatically; event, if non-empty, is emitted.
	Update(id string, from []Status, event string, fn func(*Order)) (Order, error)
	Get(id string) (Order, error)
	ByHold(holdID string) (Order, error)
	// All returns every order sorted by id (reconciliation and tests).
	All() ([]Order, error)
	CountByStatus() (map[Status]int, error)
	// PendingOutbox returns up to max unpublished events, oldest first.
	PendingOutbox(max int) ([]Event, error)
	// MarkPublished deletes outbox rows up to and including seq.
	MarkPublished(seq int64) error
	// SetFailWrites makes every write fail with ErrInjected (chaos tests).
	SetFailWrites(fail bool)
}

var _ Store = (*DB)(nil)
