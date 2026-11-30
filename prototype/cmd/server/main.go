// Command server runs the whole reservation core in one process: waiting
// room admitter, gateway checks, reservation service, outbox relay, payment
// workers against a fake PSP, hold sweeper and reconciler.
//
//	go run ./cmd/server            # then: go run ./cmd/loadgen
//
// It exists to show the control points of the design under load, not to be
// deployed. Production splits these into separate services.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"flashsale/admission"
	"flashsale/checkout"
	"flashsale/eventlog"
	"flashsale/order"
	"flashsale/order/gormstore"
	"flashsale/payment"
	"flashsale/recon"
	"flashsale/seats"
)

func main() {
	var (
		addr       = flag.String("addr", "127.0.0.1:8080", "listen address")
		sale       = flag.String("sale", "drop-2026-11", "sale id")
		sections   = flag.Int("sections", 200, "venue sections")
		size       = flag.Int("size", 250, "seats per section")
		holdTTL    = flag.Duration("hold-ttl", 10*time.Minute, "absolute hold lifetime")
		admitRate  = flag.Int("admit-rate", 5000, "users admitted from the waiting room per second")
		partitions = flag.Int("partitions", 96, "orders.v1 partitions")
		pspRate    = flag.Int("psp-rate", 1000, "PSP contractual limit, charges/s")
		pspLatency = flag.Duration("psp-latency", 40*time.Millisecond, "PSP latency")
		pspTimeout = flag.Float64("psp-timeout-rate", 0.02, "fraction of PSP calls that time out")
		pspLost    = flag.Float64("psp-lost-reply-rate", 0.01, "fraction of PSP charges whose reply is lost")
		pspDecline = flag.Float64("psp-decline-rate", 0.03, "fraction of cards declined")
		holdSlots  = flag.Int("bulkhead-holds", 512, "max in-flight hold requests before shedding")
		paySlots   = flag.Int("bulkhead-pay", 256, "max in-flight pay requests before shedding")
		readSlots  = flag.Int("bulkhead-reads", 2048, "max in-flight read requests before shedding")
		reconEvery = flag.Duration("recon-every", 30*time.Second, "reconciler interval")

		// Order store and its connection pool (see order/gormstore).
		dbDriver    = flag.String("db", "memory", "order store: memory, sqlite or postgres (DSN from FLASHSALE_DATABASE_URL)")
		dbPath      = flag.String("db-path", "flashsale.db", "SQLite file (with -db sqlite)")
		defPool     = gormstore.DefaultPool()
		dbMaxOpen   = flag.Int("db-max-open-conns", defPool.MaxOpenConns, "max open DB connections per process")
		dbMaxIdle   = flag.Int("db-max-idle-conns", defPool.MaxIdleConns, "idle DB connections kept open for reuse")
		dbIdleTime  = flag.Duration("db-conn-max-idle-time", defPool.ConnMaxIdleTime, "close a connection after it has been idle this long")
		dbLifetime  = flag.Duration("db-conn-max-lifetime", defPool.ConnMaxLifetime, "recycle every connection after this long")
		dbOpTimeout = flag.Duration("db-op-timeout", 100*time.Millisecond, "per-operation DB deadline, including the wait for a pooled connection")
	)
	flag.Parse()

	key := []byte(os.Getenv("FLASHSALE_TOKEN_SECRET"))
	if len(key) == 0 {
		key = make([]byte, 32)
		_, _ = rand.Read(key)
		log.Print("FLASHSALE_TOKEN_SECRET not set; using a random per-process key")
	}

	st := seats.New(seats.Config{HoldTTL: *holdTTL}, seats.Venue(*sections, *size, "A", "B", "C", "D"))
	var db order.Store = order.New(nil)
	var pool *gormstore.Store
	switch *dbDriver {
	case "memory":
	case "sqlite", "postgres":
		cfg := gormstore.Config{Driver: *dbDriver, DSN: *dbPath, SaleID: *sale, AutoMigrate: *dbDriver == "sqlite",
			Pool: gormstore.Pool{MaxOpenConns: *dbMaxOpen, MaxIdleConns: *dbMaxIdle,
				ConnMaxIdleTime: *dbIdleTime, ConnMaxLifetime: *dbLifetime}}
		if *dbDriver == "postgres" {
			cfg.DSN, cfg.OpTimeout = os.Getenv("FLASHSALE_DATABASE_URL"), *dbOpTimeout
			if cfg.DSN == "" {
				log.Fatal("-db postgres needs FLASHSALE_DATABASE_URL")
			}
		}
		var err error
		if pool, err = gormstore.Open(cfg); err != nil {
			log.Fatal(err)
		}
		defer pool.Close()
		db = pool
		p := pool.PoolConfig()
		log.Printf("order store: %s (pool: max open %d, max idle %d, idle timeout %s, max lifetime %s)",
			*dbDriver, p.MaxOpenConns, p.MaxIdleConns, p.ConnMaxIdleTime, p.ConnMaxLifetime)
	default:
		log.Fatalf("unknown -db %q", *dbDriver)
	}
	lg := eventlog.New(*partitions)
	svc := &checkout.Service{Seats: st, DB: db, Log: lg,
		Price: map[string]int64{"A": 25000, "B": 15000, "C": 9000, "D": 5000}}
	psp := payment.NewFakePSP(uint64(time.Now().UnixNano()))
	psp.RatePerSec, psp.Latency = *pspRate, *pspLatency
	psp.TimeoutRate, psp.LostReplyRate, psp.DeclineRate = *pspTimeout, *pspLost, *pspDecline
	breaker := &payment.Breaker{Threshold: 20, Cooldown: 2 * time.Second}
	worker := &payment.Worker{Seats: st, DB: db, Log: lg, PSP: psp, Breaker: breaker,
		Limiter: payment.NewLimiter(*pspRate*9/10, *pspRate/10), Timeout: 2 * time.Second}
	rec := &recon.Reconciler{Seats: st, DB: db, PSP: psp, Charges: psp, Checkout: svc}
	queue := admission.NewQueue(*sale, admission.Signer{Key: key}, 15*time.Minute)

	a := &app{sale: *sale, seats: st, db: db, pool: pool, log: lg, svc: svc, psp: psp, breaker: breaker, worker: worker,
		rec: rec, queue: queue,
		holds: make(chan struct{}, *holdSlots), pays: make(chan struct{}, *paySlots), reads: make(chan struct{}, *readSlots)}
	a.flags.holdsEnabled.Store(true)
	a.flags.admitRate.Store(int64(*admitRate))
	a.refreshAvailability()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	go svc.RunBackground(ctx, time.Second, 5*time.Millisecond)
	parts := make([]int, *partitions)
	for i := range parts {
		parts[i] = i
	}
	go worker.Run(ctx, parts)
	go a.admitLoop(ctx)
	go every(ctx, time.Second, a.refreshAvailability)
	go every(ctx, *reconEvery, a.reconcile)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/queue/join", a.shed(a.reads, a.join))
	mux.HandleFunc("GET /v1/queue/status", a.shed(a.reads, a.status))
	mux.HandleFunc("GET /v1/availability", a.shed(a.reads, a.availability))
	mux.HandleFunc("POST /v1/holds", a.shed(a.holds, a.auth(a.limit(a.hold))))
	mux.HandleFunc("POST /v1/orders/{id}/pay", a.shed(a.pays, a.auth(a.limit(a.pay))))
	mux.HandleFunc("GET /v1/orders/{id}", a.shed(a.reads, a.auth(a.getOrder)))

	// Operator endpoints sit outside the 450 ms user deadline: a stats scan
	// may take longer than a hold, and must not be cut off during an incident.
	root := http.NewServeMux()
	root.HandleFunc("GET /admin/stats", a.stats)
	root.HandleFunc("POST /admin/flags", a.setFlags)
	root.HandleFunc("GET /metrics", a.metrics)
	// 450 ms gateway budget: a request that cannot finish in time is cut.
	root.Handle("/", http.TimeoutHandler(mux, 450*time.Millisecond, `{"error":"deadline exceeded"}`))

	srv := &http.Server{
		Addr:              *addr,
		Handler:           root,
		ReadHeaderTimeout: 2 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx) // graceful drain
	}()
	log.Printf("listening on http://%s  (%d seats, admit %d/s, PSP %d/s)", *addr, *sections**size, *admitRate, *pspRate)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

type app struct {
	sale    string
	seats   *seats.Store
	db      order.Store
	pool    *gormstore.Store // nil with the in-memory store
	log     *eventlog.Log
	svc     *checkout.Service
	psp     *payment.FakePSP
	breaker *payment.Breaker
	worker  *payment.Worker
	rec     *recon.Reconciler
	queue   *admission.Queue

	holds, pays, reads chan struct{} // bulkheads

	flags struct {
		holdsEnabled atomic.Bool  // kill switch
		admitRate    atomic.Int64 // waiting-room valve
	}
	avail atomic.Value // []byte, refreshed every second (edge-cacheable)

	users sync.Map // user -> *bucket (per-user rate limit)

	mu        sync.Mutex
	lastRecon recon.Report
	reconAt   time.Time

	c struct {
		holdOK, soldOut, hasHold, shed, limited, killed, badToken, admitted atomic.Int64
	}
}

func every(ctx context.Context, d time.Duration, f func()) {
	t := time.NewTicker(d)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			f()
		}
	}
}

// admitLoop is the waiting-room valve: admit at the tested rate, and at a
// quarter of it while the payment breaker is not closed (fewer new holds
// that would expire unpaid).
func (a *app) admitLoop(ctx context.Context) {
	const tick = 100 * time.Millisecond
	carry := 0.0
	every(ctx, tick, func() {
		rate := float64(a.flags.admitRate.Load())
		if a.breaker.State() != payment.Closed {
			rate /= 4
		}
		carry += rate * tick.Seconds()
		n := int(carry)
		carry -= float64(n)
		a.c.admitted.Add(int64(a.queue.Admit(n, time.Now())))
	})
}

// --- middleware ---

func (a *app) shed(slots chan struct{}, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
			h(w, r)
		default:
			a.c.shed.Add(1)
			w.Header().Set("Retry-After", "1")
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "overloaded"})
		}
	}
}

type ctxKey struct{}

func (a *app) auth(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tok, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		c, err := a.queue.Signer.Verify(tok, a.sale, time.Now())
		if err == nil && c.Device != r.Header.Get("X-Device-Id") {
			err = errors.New("token bound to another device")
		}
		if err != nil {
			a.c.badToken.Add(1)
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
			return
		}
		h(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, c.User)))
	}
}

type bucket struct {
	mu     sync.Mutex
	tokens float64
	last   time.Time
}

// limit allows each user 2 writes/s with a burst of 4.
func (a *app) limit(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		v, _ := a.users.LoadOrStore(user(r), &bucket{tokens: 4, last: time.Now()})
		b := v.(*bucket)
		b.mu.Lock()
		now := time.Now()
		b.tokens = min(4, b.tokens+now.Sub(b.last).Seconds()*2)
		b.last = now
		ok := b.tokens >= 1
		if ok {
			b.tokens--
		}
		b.mu.Unlock()
		if !ok {
			a.c.limited.Add(1)
			w.Header().Set("Retry-After", "1")
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "slow down"})
			return
		}
		h(w, r)
	}
}

func user(r *http.Request) string { s, _ := r.Context().Value(ctxKey{}).(string); return s }

// --- handlers ---

func (a *app) join(w http.ResponseWriter, r *http.Request) {
	var in struct{ User, Device string }
	if json.NewDecoder(r.Body).Decode(&in) != nil || in.User == "" || in.Device == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "user and device required"})
		return
	}
	// Production: the edge has already checked bot score and proof-of-work.
	writeJSON(w, http.StatusOK, map[string]int{"position": a.queue.Join(in.User, in.Device, time.Now())})
}

func (a *app) status(w http.ResponseWriter, r *http.Request) {
	pos, tok, ok := a.queue.Status(r.URL.Query().Get("user"))
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not in queue"})
		return
	}
	if tok == "" {
		writeJSON(w, http.StatusOK, map[string]any{"position": pos, "poll_after_ms": 1000})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"token": tok})
}

func (a *app) refreshAvailability() {
	out := map[string]string{}
	totals := a.seats.TotalByTier()
	for tier, free := range a.seats.FreeByTier() {
		total := totals[tier]
		switch {
		case free == 0:
			out[tier] = "sold_out"
		case free*20 < total:
			out[tier] = "few_left"
		case free*4 < total:
			out[tier] = "limited"
		default:
			out[tier] = "available"
		}
	}
	b, _ := json.Marshal(map[string]any{"tiers": out, "as_of": time.Now().UTC().Format(time.RFC3339)})
	a.avail.Store(b)
}

func (a *app) availability(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Cache-Control", "public, max-age=1, stale-while-revalidate=2")
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(a.avail.Load().([]byte))
}

func (a *app) hold(w http.ResponseWriter, r *http.Request) {
	if !a.flags.holdsEnabled.Load() {
		a.c.killed.Add(1)
		w.Header().Set("Retry-After", "5")
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "holds paused"})
		return
	}
	var in struct {
		Tier string
		Qty  int
	}
	if json.NewDecoder(r.Body).Decode(&in) != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad body"})
		return
	}
	o, err := a.svc.Reserve(user(r), in.Tier, in.Qty)
	switch {
	case err == nil:
		a.c.holdOK.Add(1)
		h, _ := a.seats.Get(o.HoldID)
		writeJSON(w, http.StatusCreated, map[string]any{"order_id": o.ID, "seats": o.Seats, "amount": o.Amount,
			"expires_at": h.ExpiresAt.UTC().Format(time.RFC3339)})
	case errors.Is(err, seats.ErrSoldOut):
		a.c.soldOut.Add(1)
		writeJSON(w, http.StatusConflict, map[string]string{"error": "sold_out"})
	case errors.Is(err, seats.ErrUserHasHold):
		a.c.hasHold.Add(1)
		writeJSON(w, http.StatusConflict, map[string]string{"error": "already_holding"})
	case errors.Is(err, seats.ErrBadQty), errors.Is(err, seats.ErrUnknownTier):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
	default:
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "try again"})
	}
}

func (a *app) ownOrder(w http.ResponseWriter, r *http.Request) (order.Order, bool) {
	o, err := a.db.Get(r.PathValue("id"))
	if err != nil || o.UserID != user(r) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no such order"})
		return o, false
	}
	return o, true
}

func (a *app) pay(w http.ResponseWriter, r *http.Request) {
	if _, ok := a.ownOrder(w, r); !ok {
		return
	}
	// Production: the client tokenised the card with the PSP's JS SDK and
	// sends only the token; the card number never reaches us.
	o, err := a.svc.StartPayment(r.PathValue("id"))
	switch {
	case err == nil:
		writeJSON(w, http.StatusAccepted, map[string]any{"order_id": o.ID, "status": o.Status, "poll_after_ms": 1000})
	case errors.Is(err, seats.ErrTooLate), errors.Is(err, seats.ErrExpired), errors.Is(err, checkout.ErrOrderClosed):
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
	default:
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "try again"})
	}
}

func (a *app) getOrder(w http.ResponseWriter, r *http.Request) {
	o, ok := a.ownOrder(w, r)
	if !ok {
		return
	}
	w.Header().Set("Cache-Control", "private, max-age=1")
	writeJSON(w, http.StatusOK, map[string]any{"order_id": o.ID, "status": o.Status, "seats": o.Seats})
}

func (a *app) reconcile() {
	rep := a.rec.Run(context.Background())
	a.mu.Lock()
	a.lastRecon, a.reconAt = rep, time.Now()
	a.mu.Unlock()
	if !rep.Clean() {
		log.Printf("PAGE: reconciliation invariant broken: %+v", rep)
	}
}

func (a *app) setFlags(w http.ResponseWriter, r *http.Request) {
	var in struct {
		HoldsEnabled *bool `json:"holds_enabled"`
		AdmitRate    *int  `json:"admit_rate"`
		PSPDown      *bool `json:"chaos_psp_down"` // fault injection for game days
	}
	if json.NewDecoder(r.Body).Decode(&in) != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad body"})
		return
	}
	if in.HoldsEnabled != nil {
		a.flags.holdsEnabled.Store(*in.HoldsEnabled)
	}
	if in.AdmitRate != nil {
		a.flags.admitRate.Store(int64(*in.AdmitRate))
	}
	if in.PSPDown != nil {
		a.psp.Down.Store(*in.PSPDown)
	}
	log.Printf("flags: holds_enabled=%v admit_rate=%d chaos_psp_down=%v",
		a.flags.holdsEnabled.Load(), a.flags.admitRate.Load(), a.psp.Down.Load())
	a.stats(w, r)
}

func (a *app) snapshot() map[string]any {
	a.reconcile() // on-demand pass so the numbers below are current
	a.mu.Lock()
	rep := a.lastRecon
	a.mu.Unlock()
	lag, age := a.log.Lag(time.Now())
	live, refunded := 0, 0
	for _, c := range a.psp.Charges() {
		switch {
		case c.Refunded:
			refunded++
		case !c.Declined:
			live++
		}
	}
	inv := "ok"
	if err := a.seats.CheckInvariants(); err != nil {
		inv = err.Error()
	}
	paidSeats := 0
	orders, err := a.db.All()
	for _, o := range orders {
		if o.Status == order.Paid {
			paidSeats += len(o.Seats)
		}
	}
	counts, cerr := a.db.CountByStatus()
	dbErr := ""
	if err = errors.Join(err, cerr); err != nil {
		dbErr = err.Error()
	}
	return map[string]any{
		"seats":           a.seats.Stats(),
		"paid_seats_db":   paidSeats,
		"orders":          counts,
		"db_error":        dbErr,
		"db_pool":         a.poolStats(),
		"psp":             map[string]any{"calls": a.psp.Calls(), "live_charges": live, "refunded": refunded, "breaker": a.breaker.State().String()},
		"queue":           map[string]any{"depth": a.queue.Depth(), "admitted": a.c.admitted.Load(), "admit_rate": a.flags.admitRate.Load()},
		"log":             map[string]any{"lag": lag, "oldest_age_ms": age.Milliseconds()},
		"worker":          map[string]int64{"paid": a.worker.M.Paid.Load(), "declined": a.worker.M.Declined.Load(), "refunded": a.worker.M.Refunded.Load(), "cancelled": a.worker.M.Cancelled.Load(), "retries": a.worker.M.Retries.Load(), "parked": a.worker.M.Parked.Load(), "breaker_rejects": a.worker.M.BreakerRejects.Load()},
		"gateway":         map[string]int64{"hold_ok": a.c.holdOK.Load(), "sold_out": a.c.soldOut.Load(), "already_holding": a.c.hasHold.Load(), "shed_503": a.c.shed.Load(), "rate_limited_429": a.c.limited.Load(), "kill_switch_503": a.c.killed.Load(), "bad_token_401": a.c.badToken.Load()},
		"recon":           rep,
		"recon_clean":     rep.Clean(),
		"seat_invariants": inv,
		"holds_enabled":   a.flags.holdsEnabled.Load(),
	}
}

func (a *app) stats(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, a.snapshot())
}

// poolStats is the connection pool's state, or nil for the in-memory store.
func (a *app) poolStats() map[string]any {
	if a.pool == nil {
		return nil
	}
	s := a.pool.Stats()
	return map[string]any{"max_open": s.MaxOpenConnections, "open": s.OpenConnections, "in_use": s.InUse,
		"idle": s.Idle, "wait_count": s.WaitCount, "wait_ms": s.WaitDuration.Milliseconds(),
		"closed_max_idle": s.MaxIdleClosed, "closed_idle_time": s.MaxIdleTimeClosed, "closed_lifetime": s.MaxLifetimeClosed}
}

// metrics exposes a few Prometheus-style series (the real service would use
// the OpenTelemetry SDK).
func (a *app) metrics(w http.ResponseWriter, _ *http.Request) {
	st := a.seats.Stats()
	lag, age := a.log.Lag(time.Now())
	open := 0
	if a.breaker.State() != payment.Closed {
		open = 1
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "flashsale_seats{state=\"free\"} %d\nflashsale_seats{state=\"held\"} %d\nflashsale_seats{state=\"charging\"} %d\nflashsale_seats{state=\"sold\"} %d\n",
		st.Free, st.Held, st.Charging, st.Sold)
	fmt.Fprintf(w, "flashsale_waitroom_depth %d\nflashsale_waitroom_admitted_total %d\n", a.queue.Depth(), a.c.admitted.Load())
	fmt.Fprintf(w, "flashsale_hold_requests_total{result=\"ok\"} %d\nflashsale_hold_requests_total{result=\"sold_out\"} %d\nflashsale_hold_requests_total{result=\"already_holding\"} %d\n",
		a.c.holdOK.Load(), a.c.soldOut.Load(), a.c.hasHold.Load())
	fmt.Fprintf(w, "flashsale_shed_total{reason=\"bulkhead\"} %d\nflashsale_shed_total{reason=\"rate_limit\"} %d\nflashsale_shed_total{reason=\"kill_switch\"} %d\n",
		a.c.shed.Load(), a.c.limited.Load(), a.c.killed.Load())
	fmt.Fprintf(w, "flashsale_orders_log_lag %d\nflashsale_orders_log_oldest_age_seconds %.3f\nflashsale_psp_breaker_open %d\n", lag, age.Seconds(), open)
	fmt.Fprintf(w, "flashsale_payment_retries_total %d\nflashsale_payment_parked_total %d\n", a.worker.M.Retries.Load(), a.worker.M.Parked.Load())
	if a.pool != nil {
		// Saturation: in_use near max_open and a rising wait count mean
		// requests are queueing for a connection.
		s := a.pool.Stats()
		fmt.Fprintf(w, "flashsale_db_pool_connections{state=\"in_use\"} %d\nflashsale_db_pool_connections{state=\"idle\"} %d\nflashsale_db_pool_max_open %d\n",
			s.InUse, s.Idle, s.MaxOpenConnections)
		fmt.Fprintf(w, "flashsale_db_pool_wait_total %d\nflashsale_db_pool_wait_seconds_total %.3f\n", s.WaitCount, s.WaitDuration.Seconds())
		fmt.Fprintf(w, "flashsale_db_pool_closed_total{reason=\"max_idle\"} %d\nflashsale_db_pool_closed_total{reason=\"idle_time\"} %d\nflashsale_db_pool_closed_total{reason=\"lifetime\"} %d\n",
			s.MaxIdleClosed, s.MaxIdleTimeClosed, s.MaxLifetimeClosed)
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
