// Package gormstore is the order.Store on a real database through GORM:
// Postgres (Aurora behind PgBouncer) in production, SQLite for local runs.
//
// Tables follow db/schema.sql at the repo root: orders, order_seats (with the partial
// unique index one_live_order_per_seat), payments and outbox. In production
// that file is the migration; AutoMigrate here is only for local SQLite.
//
// Concurrency: status changes use optimistic locking (UPDATE ... WHERE
// version = ?), which works the same on Postgres and SQLite and holds no row
// lock across a round trip, so it is safe under PgBouncer transaction pooling.
// The double-sell guard is the database's unique index, not application code.
package gormstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"

	"flashsale/order"
)

// Pool configures the connection pool that maintains this process's
// database connections.
//
// How the pool is used. GORM sits on database/sql, and *sql.DB is the pool:
// one per process, created in Open, shared by every goroutine and closed only
// at shutdown. Each operation borrows a connection and returns it when done:
//   - a plain query (Get, CountByStatus, ...) holds a connection only while
//     it runs;
//   - a transaction (CreateHeld, Update) holds one from BEGIN to COMMIT or
//     ROLLBACK, so transactions stay short and never wait on Redis or the PSP
//     while open.
//
// Returned connections go back to the idle set and are reused by the next
// caller, so the hot path skips TCP, TLS and authentication. When all
// MaxOpenConns are busy, callers queue for the next free connection until
// their OpTimeout deadline. The request then fails fast and the gateway sheds
// it, instead of piling up behind an exhausted pool. Broken connections are
// discarded and replaced transparently.
type Pool struct {
	// MaxOpenConns caps this process's connections, idle plus in use. It is
	// the per-pod share of PgBouncer's client connections.
	MaxOpenConns int
	// MaxIdleConns is how many connections stay open while unused. Set equal
	// to MaxOpenConns so a burst reuses warm connections instead of opening
	// new ones. Go's default of 2 would close and reopen connections on every
	// fluctuation in load.
	MaxIdleConns int
	// ConnMaxIdleTime closes a connection that has been idle this long, so the
	// pool shrinks back after a drop. It is kept below PgBouncer's
	// client_idle_timeout and the load balancer's idle timeout (350 s on an
	// AWS NLB), so the pool never hands out a connection the other side has
	// already dropped.
	ConnMaxIdleTime time.Duration
	// ConnMaxLifetime retires every connection after this long, even a busy
	// one, once it is returned. Load then spreads onto PgBouncer pods added by
	// a scale-out, and DNS changes (such as an Aurora failover) are followed.
	ConnMaxLifetime time.Duration
}

// DefaultPool is the per-pod pool for the reservation service and payment
// workers.
//
// Sizing, by Little's law: at peak a pod runs about 250 DB transactions/s.
// At about 5 ms each, that keeps 1.3 connections busy on average. 10 leaves
// head-room for p99 latency and short bursts. Across 230 pods that is 2,300
// client connections into PgBouncer, which multiplexes them onto a fixed 400
// Postgres server connections, however many pods autoscaling adds.
//
// Idle timeout is 2 min and max lifetime 30 min. A quiet pod drops to zero
// connections after 2 min, and its next requests reopen them: about a
// millisecond each to PgBouncer in the same AZ, paid once per connection,
// never per request.
func DefaultPool() Pool {
	return Pool{
		MaxOpenConns:    10,
		MaxIdleConns:    10,
		ConnMaxIdleTime: 2 * time.Minute,
		ConnMaxLifetime: 30 * time.Minute,
	}
}

// Config opens a Store.
type Config struct {
	Driver string // "postgres" or "sqlite"
	// DSN. For Postgres, read it from the environment (FLASHSALE_DATABASE_URL);
	// never commit it. For SQLite, a file path or ":memory:".
	DSN  string
	Pool Pool
	// OpTimeout bounds each operation, including the wait for a pooled
	// connection. Default 100 ms for Postgres (the hot path's DB budget) and
	// 5 s for SQLite, where all writers queue on one connection.
	OpTimeout   time.Duration
	SaleID      string // the sale this process serves (orders.sale_id)
	AutoMigrate bool   // create tables; local SQLite only
	Now         func() time.Time
}

// Store implements order.Store.
type Store struct {
	db         *gorm.DB
	sqlDB      *sql.DB
	cfg        Config
	failWrites atomic.Bool
}

var _ order.Store = (*Store)(nil)

// Open connects, configures the pool and (optionally) migrates.
func Open(cfg Config) (*Store, error) {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.SaleID == "" {
		cfg.SaleID = "sale-1"
	}
	if cfg.Pool == (Pool{}) {
		cfg.Pool = DefaultPool()
	}

	var dial gorm.Dialector
	switch cfg.Driver {
	case "postgres":
		// PgBouncer in transaction mode cannot keep server-side prepared
		// statements across transactions, so use the simple protocol.
		dial = postgres.New(postgres.Config{DSN: cfg.DSN, PreferSimpleProtocol: true})
	case "sqlite":
		// SQLite allows one writer. One connection serialises writes instead
		// of failing with "database is locked", and it must never be closed:
		// for ":memory:" closing the connection drops the database.
		cfg.Pool = Pool{MaxOpenConns: 1, MaxIdleConns: 1}
		dsn := cfg.DSN
		if dsn != ":memory:" {
			sep := "?"
			if strings.Contains(dsn, "?") {
				sep = "&"
			}
			dsn += sep + "_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)"
		}
		dial = sqlite.Open(dsn)
		if cfg.OpTimeout <= 0 {
			cfg.OpTimeout = 5 * time.Second
		}
	default:
		return nil, fmt.Errorf("gormstore: unknown driver %q", cfg.Driver)
	}

	if cfg.OpTimeout <= 0 {
		cfg.OpTimeout = 100 * time.Millisecond
	}

	db, err := gorm.Open(dial, &gorm.Config{
		TranslateError:         true, // unique violations -> gorm.ErrDuplicatedKey
		SkipDefaultTransaction: true, // we open transactions explicitly
		PrepareStmt:            false,
		NowFunc:                cfg.Now,
		Logger:                 logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		return nil, fmt.Errorf("gormstore: open: %w", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	sqlDB.SetMaxOpenConns(cfg.Pool.MaxOpenConns)
	sqlDB.SetMaxIdleConns(cfg.Pool.MaxIdleConns)
	sqlDB.SetConnMaxIdleTime(cfg.Pool.ConnMaxIdleTime)
	sqlDB.SetConnMaxLifetime(cfg.Pool.ConnMaxLifetime)

	s := &Store{db: db, sqlDB: sqlDB, cfg: cfg}
	if cfg.AutoMigrate {
		if err := db.AutoMigrate(&orderRow{}, &seatRow{}, &paymentRow{}, &outboxRow{}); err != nil {
			_ = sqlDB.Close()
			return nil, fmt.Errorf("gormstore: migrate: %w", err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sqlDB.PingContext(ctx); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("gormstore: ping: %w", err)
	}
	return s, nil
}

// Close closes the pool.
func (s *Store) Close() error { return s.sqlDB.Close() }

// Stats reports the connection pool (exported at /metrics).
func (s *Store) Stats() sql.DBStats { return s.sqlDB.Stats() }

// PoolConfig returns the pool settings in effect.
func (s *Store) PoolConfig() Pool { return s.cfg.Pool }

// SetFailWrites implements order.Store.
func (s *Store) SetFailWrites(fail bool) { s.failWrites.Store(fail) }

// ---------------------------------------------------------------- models

type orderRow struct {
	OrderID       string    `gorm:"column:order_id;primaryKey;size:64"`
	SaleID        string    `gorm:"column:sale_id;size:64;not null;index:orders_user,priority:1"`
	UserID        string    `gorm:"column:user_id;size:64;not null;index:orders_user,priority:2"`
	HoldID        string    `gorm:"column:hold_id;size:64;not null;uniqueIndex:orders_hold"`
	AmountMinor   int64     `gorm:"column:amount_minor;not null"`
	Currency      string    `gorm:"column:currency;size:3;not null"`
	Status        string    `gorm:"column:status;size:20;not null;index:orders_status"`
	HoldExpiresAt time.Time `gorm:"column:hold_expires_at;not null"`
	Version       int64     `gorm:"column:version;not null;default:0"`
	CreatedAt     time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt     time.Time `gorm:"column:updated_at;autoUpdateTime:false"`

	Seats   []seatRow   `gorm:"foreignKey:OrderID;references:OrderID"`
	Payment *paymentRow `gorm:"foreignKey:OrderID;references:OrderID"`
}

func (orderRow) TableName() string { return "orders" }

// seatRow carries THE double-sell guard: a partial unique index on
// (sale_id, seat_id) for live rows only.
type seatRow struct {
	OrderID string `gorm:"column:order_id;primaryKey;size:64"`
	SeatID  string `gorm:"column:seat_id;primaryKey;size:32;uniqueIndex:one_live_order_per_seat,priority:2,where:live"`
	SaleID  string `gorm:"column:sale_id;size:64;not null;uniqueIndex:one_live_order_per_seat,priority:1,where:live"`
	Pos     int    `gorm:"column:pos;not null"`
	Live    bool   `gorm:"column:live;not null"`
}

func (seatRow) TableName() string { return "order_seats" }

type paymentRow struct {
	OrderID     string    `gorm:"column:order_id;primaryKey;size:64"`
	PSPChargeID *string   `gorm:"column:psp_charge_id;size:64;uniqueIndex:payments_charge"`
	Status      string    `gorm:"column:status;size:20;not null"`
	AmountMinor int64     `gorm:"column:amount_minor;not null"`
	Attempts    int       `gorm:"column:attempts;not null"`
	UpdatedAt   time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
}

func (paymentRow) TableName() string { return "payments" }

type outboxRow struct {
	Seq       int64     `gorm:"column:seq;primaryKey;autoIncrement"`
	OrderID   string    `gorm:"column:order_id;size:64;not null"`
	EventType string    `gorm:"column:event_type;size:32;not null"`
	Payload   string    `gorm:"column:payload;not null"`
	CreatedAt time.Time `gorm:"column:created_at;autoCreateTime:false"`
}

func (outboxRow) TableName() string { return "outbox" }

// ---------------------------------------------------------------- helpers

func (s *Store) ctx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), s.cfg.OpTimeout)
}

func (s *Store) outbox(tx *gorm.DB, typ string, o order.Order, at time.Time) error {
	payload := fmt.Sprintf(`{"order_id":%q,"status":%q}`, o.ID, o.Status)
	return tx.Create(&outboxRow{OrderID: o.ID, EventType: typ, Payload: payload, CreatedAt: at}).Error
}

func toOrder(r orderRow) order.Order {
	o := order.Order{
		ID: r.OrderID, UserID: r.UserID, HoldID: r.HoldID, Amount: r.AmountMinor,
		Status: order.Status(r.Status), HoldExpiresAt: r.HoldExpiresAt,
		CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt,
	}
	for _, st := range r.Seats {
		o.Seats = append(o.Seats, st.SeatID)
	}
	if p := r.Payment; p != nil {
		o.Payment, o.Attempts = order.Payment(p.Status), p.Attempts
		if p.PSPChargeID != nil {
			o.ChargeID = *p.PSPChargeID
		}
	}
	return o
}

func preload(db *gorm.DB) *gorm.DB {
	return db.Preload("Seats", func(tx *gorm.DB) *gorm.DB { return tx.Order("pos") }).Preload("Payment")
}

func (s *Store) load(ctx context.Context, where string, arg any) (orderRow, error) {
	var r orderRow
	err := preload(s.db.WithContext(ctx)).Where(where, arg).Take(&r).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return r, order.ErrNotFound
	}
	return r, err
}

// ---------------------------------------------------------------- order.Store

// CreateHeld implements order.Store.
func (s *Store) CreateHeld(o order.Order) error {
	if s.failWrites.Load() {
		return order.ErrInjected
	}
	ctx, cancel := s.ctx()
	defer cancel()
	now := s.cfg.Now()
	o.Status, o.Payment = order.Held, order.PayNone
	row := orderRow{
		OrderID: o.ID, SaleID: s.cfg.SaleID, UserID: o.UserID, HoldID: o.HoldID,
		AmountMinor: o.Amount, Currency: "USD", Status: string(order.Held),
		HoldExpiresAt: o.HoldExpiresAt, CreatedAt: now, UpdatedAt: now,
	}
	if row.HoldExpiresAt.IsZero() {
		row.HoldExpiresAt = now
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Omit(clause.Associations).Create(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrDuplicatedKey) {
				return order.ErrDuplicate
			}
			return err
		}
		if len(o.Seats) > 0 {
			seats := make([]seatRow, len(o.Seats))
			for i, id := range o.Seats {
				seats[i] = seatRow{OrderID: o.ID, SeatID: id, SaleID: s.cfg.SaleID, Pos: i, Live: true}
			}
			if err := tx.Create(&seats).Error; err != nil {
				if errors.Is(err, gorm.ErrDuplicatedKey) {
					return fmt.Errorf("%w: %v", order.ErrSeatTaken, err)
				}
				return err
			}
		}
		return s.outbox(tx, order.EvOrderHeld, o, now)
	})
}

var errConflict = errors.New("gormstore: concurrent update")

// Update implements order.Store with optimistic locking: read, apply fn,
// then UPDATE ... WHERE version = read version; on a lost race, re-read and
// re-check the transition.
func (s *Store) Update(id string, from []order.Status, event string, fn func(*order.Order)) (order.Order, error) {
	if s.failWrites.Load() {
		return order.Order{}, order.ErrInjected
	}
	ctx, cancel := s.ctx()
	defer cancel()
	for attempt := 0; attempt < 8; attempt++ {
		row, err := s.load(ctx, "order_id = ?", id)
		if err != nil {
			return order.Order{}, err
		}
		cur := toOrder(row)
		allowed := false
		for _, st := range from {
			allowed = allowed || cur.Status == st
		}
		if !allowed {
			return cur, fmt.Errorf("%w: %s is %s", order.ErrInvalidTransition, id, cur.Status)
		}
		next := cur
		next.Seats = append([]string(nil), cur.Seats...)
		fn(&next)
		if !cur.Status.Live() && next.Status.Live() {
			return cur, fmt.Errorf("%w: cannot revive %s", order.ErrInvalidTransition, id)
		}
		next.UpdatedAt = s.cfg.Now()

		err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			res := tx.Model(&orderRow{}).
				Where("order_id = ? AND version = ?", id, row.Version).
				Updates(map[string]any{
					"status":     string(next.Status),
					"version":    gorm.Expr("version + 1"),
					"updated_at": next.UpdatedAt,
				})
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected == 0 {
				return errConflict
			}
			if next.Payment != order.PayNone {
				p := paymentRow{OrderID: id, Status: string(next.Payment), AmountMinor: next.Amount,
					Attempts: next.Attempts, UpdatedAt: next.UpdatedAt}
				if next.ChargeID != "" {
					c := next.ChargeID
					p.PSPChargeID = &c
				}
				if err := tx.Clauses(clause.OnConflict{
					Columns:   []clause.Column{{Name: "order_id"}},
					DoUpdates: clause.AssignmentColumns([]string{"psp_charge_id", "status", "attempts", "updated_at"}),
				}).Create(&p).Error; err != nil {
					return err
				}
			}
			if cur.Status.Live() && !next.Status.Live() {
				if err := tx.Model(&seatRow{}).Where("order_id = ?", id).Update("live", false).Error; err != nil {
					return err
				}
			}
			if event != "" {
				return s.outbox(tx, event, next, next.UpdatedAt)
			}
			return nil
		})
		if errors.Is(err, errConflict) {
			continue
		}
		if err != nil {
			return cur, err
		}
		return next, nil
	}
	return order.Order{}, errConflict
}

// Get implements order.Store.
func (s *Store) Get(id string) (order.Order, error) {
	ctx, cancel := s.ctx()
	defer cancel()
	r, err := s.load(ctx, "order_id = ?", id)
	if err != nil {
		return order.Order{}, err
	}
	return toOrder(r), nil
}

// ByHold implements order.Store.
func (s *Store) ByHold(holdID string) (order.Order, error) {
	ctx, cancel := s.ctx()
	defer cancel()
	r, err := s.load(ctx, "hold_id = ?", holdID)
	if err != nil {
		return order.Order{}, err
	}
	return toOrder(r), nil
}

// All implements order.Store. It reads in batches so the preload's IN list
// stays under the drivers' bind-parameter limits. Not bounded by OpTimeout:
// it is a background scan (the reconciler reads a replica in production).
func (s *Store) All() ([]order.Order, error) {
	var out []order.Order
	var batch []orderRow
	err := preload(s.db).Order("order_id").FindInBatches(&batch, 1000, func(tx *gorm.DB, _ int) error {
		for _, r := range batch {
			out = append(out, toOrder(r))
		}
		return nil
	}).Error
	return out, err
}

// CountByStatus implements order.Store.
func (s *Store) CountByStatus() (map[order.Status]int, error) {
	ctx, cancel := s.ctx()
	defer cancel()
	var rows []struct {
		Status string
		N      int
	}
	if err := s.db.WithContext(ctx).Model(&orderRow{}).Select("status, count(*) AS n").
		Group("status").Scan(&rows).Error; err != nil {
		return nil, err
	}
	out := make(map[order.Status]int, len(rows))
	for _, r := range rows {
		out[order.Status(r.Status)] = r.N
	}
	return out, nil
}

// PendingOutbox implements order.Store.
func (s *Store) PendingOutbox(max int) ([]order.Event, error) {
	ctx, cancel := s.ctx()
	defer cancel()
	var rows []outboxRow
	if err := s.db.WithContext(ctx).Order("seq").Limit(max).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]order.Event, len(rows))
	for i, r := range rows {
		out[i] = order.Event{Seq: r.Seq, Type: r.EventType, OrderID: r.OrderID, At: r.CreatedAt}
	}
	return out, nil
}

// MarkPublished implements order.Store.
func (s *Store) MarkPublished(seq int64) error {
	ctx, cancel := s.ctx()
	defer cancel()
	return s.db.WithContext(ctx).Where("seq <= ?", seq).Delete(&outboxRow{}).Error
}
