// Package seats models the inventory tier of the design: assigned seats
// held in Redis Cluster, one hash slot per venue section.
//
// Each method that touches a section takes that section's mutex for its whole
// body. That is the in-process stand-in for a Lua script running atomically on
// the Redis shard that owns the section (see ../redis/*.lua). Nothing ever
// locks two sections at once, because a Redis script cannot touch two slots.
//
// The per-user "one active hold per sale" lock lives under a different key
// (different slot) in production, so it is taken with SET NX before the
// section script runs and undone if the hold fails. The code mirrors that.
package seats

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrBadQty      = errors.New("seats: quantity out of range")
	ErrUnknownTier = errors.New("seats: unknown price tier")
	ErrSoldOut     = errors.New("seats: no section in this tier has enough free seats")
	ErrUserHasHold = errors.New("seats: user already has an active hold or purchase for this sale")
	ErrNoHold      = errors.New("seats: hold not found")
	ErrExpired     = errors.New("seats: hold expired")
	ErrTooLate     = errors.New("seats: not enough time left on hold to start payment")
	ErrBadState    = errors.New("seats: hold is not in a state that allows this")
)

// State of a hold.
type State uint8

const (
	Held     State = iota + 1 // seats reserved, payment not started
	Charging                  // payment started; still expires at the same absolute time
	Sold                      // payment confirmed before expiry; seats are final
	Released                  // expired, cancelled or payment failed; seats returned
)

func (s State) String() string {
	switch s {
	case Held:
		return "HELD"
	case Charging:
		return "CHARGING"
	case Sold:
		return "SOLD"
	case Released:
		return "RELEASED"
	}
	return "UNKNOWN"
}

// Hold is a snapshot of a reservation. Callers get copies.
type Hold struct {
	ID        string
	UserID    string
	Section   string
	Tier      string
	Seats     []string
	ExpiresAt time.Time
	State     State
}

// SectionSpec describes one venue section.
type SectionSpec struct {
	ID    string
	Tier  string
	Seats int
}

// Config for a Store.
type Config struct {
	HoldTTL     time.Duration    // absolute hold lifetime (strict expiry)
	MaxPerUser  int              // max seats in one hold
	MaxAttempts int              // sections tried before answering "sold out"
	Now         func() time.Time // injectable clock for tests
}

func (c *Config) defaults() {
	if c.HoldTTL == 0 {
		c.HoldTTL = 10 * time.Minute
	}
	if c.MaxPerUser == 0 {
		c.MaxPerUser = 4
	}
	if c.MaxAttempts == 0 {
		c.MaxAttempts = 3
	}
	if c.Now == nil {
		c.Now = time.Now
	}
}

type section struct {
	id, tier  string
	total     int
	freeCount atomic.Int64 // read without the lock by the router: the "1 s local cache"

	mu    sync.Mutex
	free  []string
	holds map[string]*Hold
	seq   uint64
}

type userLock struct {
	holdID string    // "" while the hold is being placed
	until  time.Time // lock is void after this (hold expiry), or zero = permanent (bought)
}

// Store is the seat inventory for one sale.
type Store struct {
	cfg      Config
	sections map[string]*section
	tiers    map[string][]*section

	userMu sync.Mutex
	users  map[string]userLock
}

// New builds a Store with every seat free.
func New(cfg Config, specs []SectionSpec) *Store {
	cfg.defaults()
	s := &Store{
		cfg:      cfg,
		sections: make(map[string]*section, len(specs)),
		tiers:    make(map[string][]*section),
		users:    make(map[string]userLock),
	}
	for _, sp := range specs {
		if strings.Contains(sp.ID, "/") {
			panic("seats: section id must not contain '/'")
		}
		sec := &section{id: sp.ID, tier: sp.Tier, total: sp.Seats, holds: make(map[string]*Hold)}
		sec.free = make([]string, sp.Seats)
		for i := range sec.free {
			sec.free[i] = fmt.Sprintf("%s-%03d", sp.ID, i+1)
		}
		sec.freeCount.Store(int64(sp.Seats))
		s.sections[sp.ID] = sec
		s.tiers[sp.Tier] = append(s.tiers[sp.Tier], sec)
	}
	return s
}

// Venue returns specs for a venue of n sections of size seats each, spread
// round-robin over the given tiers.
func Venue(n, size int, tiers ...string) []SectionSpec {
	specs := make([]SectionSpec, n)
	for i := range specs {
		specs[i] = SectionSpec{ID: fmt.Sprintf("S%03d", i+1), Tier: tiers[i%len(tiers)], Seats: size}
	}
	return specs
}

// Hold reserves qty seats in tier for user. Seats come from a single section
// so that the reservation is one atomic script on one shard.
func (s *Store) Hold(userID, tier string, qty int) (Hold, error) {
	if qty < 1 || qty > s.cfg.MaxPerUser {
		return Hold{}, ErrBadQty
	}
	secs, ok := s.tiers[tier]
	if !ok {
		return Hold{}, ErrUnknownTier
	}
	now := s.cfg.Now()
	if !s.lockUser(userID, now) { // SET user:{sale}:<id> NX PX <ttl>
		return Hold{}, ErrUserHasHold
	}
	tried := make(map[*section]bool, s.cfg.MaxAttempts)
	for attempt := 0; attempt < s.cfg.MaxAttempts; attempt++ {
		sec := pick(secs, qty, tried)
		if sec == nil {
			break
		}
		tried[sec] = true
		if h, ok := sec.tryHold(userID, qty, now, s.cfg.HoldTTL); ok {
			s.bindUser(userID, h.ID, h.ExpiresAt)
			return h, nil
		}
	}
	s.unlockUser(userID, "")
	return Hold{}, ErrSoldOut
}

// pick chooses a section at random, weighted by free seats, among sections
// whose cached free count can satisfy qty. Weighting spreads load so that no
// section (Redis slot) becomes the hot key.
func pick(secs []*section, qty int, skip map[*section]bool) *section {
	var total int64
	for _, sec := range secs {
		if f := sec.freeCount.Load(); f >= int64(qty) && !skip[sec] {
			total += f
		}
	}
	if total == 0 {
		return nil
	}
	r := rand.Int64N(total)
	for _, sec := range secs {
		if f := sec.freeCount.Load(); f >= int64(qty) && !skip[sec] {
			if r < f {
				return sec
			}
			r -= f
		}
	}
	return nil // counts moved under us; caller treats as a miss
}

// tryHold is the hold script: check, pop, record, all or nothing.
func (sec *section) tryHold(userID string, qty int, now time.Time, ttl time.Duration) (Hold, bool) {
	sec.mu.Lock()
	defer sec.mu.Unlock()
	if len(sec.free) < qty {
		return Hold{}, false
	}
	taken := make([]string, qty)
	for i := range taken { // SPOP: random free seat, swap-remove
		j := rand.IntN(len(sec.free))
		taken[i] = sec.free[j]
		last := len(sec.free) - 1
		sec.free[j] = sec.free[last]
		sec.free = sec.free[:last]
	}
	sort.Strings(taken)
	sec.seq++
	h := &Hold{
		ID:        fmt.Sprintf("%s/%d", sec.id, sec.seq),
		UserID:    userID,
		Section:   sec.id,
		Tier:      sec.tier,
		Seats:     taken,
		ExpiresAt: now.Add(ttl),
		State:     Held,
	}
	sec.holds[h.ID] = h
	sec.freeCount.Add(-int64(qty))
	return copyHold(h), true
}

func (s *Store) sectionOf(holdID string) (*section, error) {
	id, _, ok := strings.Cut(holdID, "/")
	if !ok {
		return nil, ErrNoHold
	}
	sec, ok := s.sections[id]
	if !ok {
		return nil, ErrNoHold
	}
	return sec, nil
}

// Get returns a snapshot of a hold.
func (s *Store) Get(holdID string) (Hold, error) {
	sec, err := s.sectionOf(holdID)
	if err != nil {
		return Hold{}, err
	}
	sec.mu.Lock()
	defer sec.mu.Unlock()
	h, ok := sec.holds[holdID]
	if !ok {
		return Hold{}, ErrNoHold
	}
	return copyHold(h), nil
}

// StartCharge moves a hold to Charging if at least minRemaining is left
// before its expiry. Calling it again on a Charging hold is a no-op.
func (s *Store) StartCharge(holdID string, minRemaining time.Duration) error {
	sec, err := s.sectionOf(holdID)
	if err != nil {
		return err
	}
	now := s.cfg.Now()
	sec.mu.Lock()
	defer sec.mu.Unlock()
	h, ok := sec.holds[holdID]
	if !ok {
		return ErrNoHold
	}
	switch h.State {
	case Charging:
		return nil
	case Held:
	case Released:
		return ErrExpired
	default:
		return ErrBadState
	}
	if !now.Before(h.ExpiresAt) {
		return ErrExpired // the sweeper will release it after the DB is updated
	}
	if h.ExpiresAt.Sub(now) < minRemaining {
		return ErrTooLate
	}
	h.State = Charging
	return nil
}

// Remaining reports time left on a hold and its state.
func (s *Store) Remaining(holdID string) (time.Duration, State, error) {
	h, err := s.Get(holdID)
	if err != nil {
		return 0, 0, err
	}
	return h.ExpiresAt.Sub(s.cfg.Now()), h.State, nil
}

// Confirm makes the seats final. It succeeds only for a Charging hold that
// has not expired (strict expiry). It is idempotent for a Sold hold.
func (s *Store) Confirm(holdID string) error {
	sec, err := s.sectionOf(holdID)
	if err != nil {
		return err
	}
	now := s.cfg.Now()
	sec.mu.Lock()
	h, ok := sec.holds[holdID]
	if !ok {
		sec.mu.Unlock()
		return ErrNoHold
	}
	switch {
	case h.State == Sold:
		sec.mu.Unlock()
		return nil
	case h.State == Released:
		sec.mu.Unlock()
		return ErrExpired
	case h.State != Charging:
		sec.mu.Unlock()
		return ErrBadState
	case !now.Before(h.ExpiresAt):
		sec.mu.Unlock()
		return ErrExpired
	}
	h.State = Sold
	user := h.UserID
	sec.mu.Unlock()
	s.userMu.Lock()
	s.users[user] = userLock{holdID: holdID} // permanent: per-sale purchase limit
	s.userMu.Unlock()
	return nil
}

// Release returns a Held or Charging hold's seats to the free set. Releasing
// a Released hold is a no-op; releasing a Sold hold is an error.
func (s *Store) Release(holdID string) error {
	sec, err := s.sectionOf(holdID)
	if err != nil {
		return err
	}
	sec.mu.Lock()
	h, ok := sec.holds[holdID]
	if !ok {
		sec.mu.Unlock()
		return ErrNoHold
	}
	switch h.State {
	case Released:
		sec.mu.Unlock()
		return nil
	case Sold:
		sec.mu.Unlock()
		return ErrBadState
	}
	sec.free = append(sec.free, h.Seats...)
	sec.freeCount.Add(int64(len(h.Seats)))
	h.State = Released
	user := h.UserID
	sec.mu.Unlock()
	s.unlockUser(user, holdID)
	return nil
}

// Expired lists holds that are past expiry but not yet released. The sweeper
// expires their orders in the DB first and then calls Release.
func (s *Store) Expired(now time.Time) []Hold {
	var out []Hold
	for _, sec := range s.sections {
		sec.mu.Lock()
		for _, h := range sec.holds {
			if (h.State == Held || h.State == Charging) && !now.Before(h.ExpiresAt) {
				out = append(out, copyHold(h))
			}
		}
		sec.mu.Unlock()
	}
	return out
}

// --- user lock (separate key/slot in production) ---

func (s *Store) lockUser(userID string, now time.Time) bool {
	s.userMu.Lock()
	defer s.userMu.Unlock()
	if l, ok := s.users[userID]; ok && (l.until.IsZero() || now.Before(l.until)) {
		return false
	}
	// Placeholder lock while the section script runs; the TTL guards against
	// a crash between the two steps.
	s.users[userID] = userLock{until: now.Add(time.Minute)}
	return true
}

func (s *Store) bindUser(userID, holdID string, until time.Time) {
	s.userMu.Lock()
	s.users[userID] = userLock{holdID: holdID, until: until}
	s.userMu.Unlock()
}

// unlockUser deletes the lock only if it still belongs to holdID (compare
// and delete), so a stale release cannot drop a newer lock.
func (s *Store) unlockUser(userID, holdID string) {
	s.userMu.Lock()
	if l, ok := s.users[userID]; ok && l.holdID == holdID && !l.until.IsZero() {
		delete(s.users, userID)
	}
	s.userMu.Unlock()
}

// --- read side ---

// Stats are point-in-time seat counts.
type Stats struct {
	Total, Free, Held, Charging, Sold int
}

// Stats sums all sections. Each section is read atomically, the sum is not.
func (s *Store) Stats() Stats {
	var st Stats
	for _, sec := range s.sections {
		sec.mu.Lock()
		st.Total += sec.total
		st.Free += len(sec.free)
		for _, h := range sec.holds {
			switch h.State {
			case Held:
				st.Held += len(h.Seats)
			case Charging:
				st.Charging += len(h.Seats)
			case Sold:
				st.Sold += len(h.Seats)
			}
		}
		sec.mu.Unlock()
	}
	return st
}

// FreeByTier is the cheap, lock-free view used for availability bands.
func (s *Store) FreeByTier() map[string]int {
	out := make(map[string]int, len(s.tiers))
	for tier, secs := range s.tiers {
		for _, sec := range secs {
			out[tier] += int(sec.freeCount.Load())
		}
	}
	return out
}

// TotalByTier is the venue capacity per tier.
func (s *Store) TotalByTier() map[string]int {
	out := make(map[string]int, len(s.tiers))
	for tier, secs := range s.tiers {
		for _, sec := range secs {
			out[tier] += sec.total
		}
	}
	return out
}

// SoldSeats maps each sold seat to its hold id (for reconciliation).
func (s *Store) SoldSeats() map[string]string {
	out := make(map[string]string)
	for _, sec := range s.sections {
		sec.mu.Lock()
		for _, h := range sec.holds {
			if h.State == Sold {
				for _, seat := range h.Seats {
					out[seat] = h.ID
				}
			}
		}
		sec.mu.Unlock()
	}
	return out
}

// CheckInvariants verifies, per section, that every seat is in exactly one
// of: free set, one live hold, one sold hold. It returns the first violation.
func (s *Store) CheckInvariants() error {
	for _, sec := range s.sections {
		sec.mu.Lock()
		seen := make(map[string]string, sec.total)
		mark := func(seat, where string) error {
			if prev, dup := seen[seat]; dup {
				return fmt.Errorf("seat %s is in %s and %s", seat, prev, where)
			}
			seen[seat] = where
			return nil
		}
		var err error
		for _, seat := range sec.free {
			if err = mark(seat, "free"); err != nil {
				break
			}
		}
		for id, h := range sec.holds {
			if err != nil || h.State == Released {
				continue
			}
			for _, seat := range h.Seats {
				if err = mark(seat, id); err != nil {
					break
				}
			}
		}
		if err == nil && len(seen) != sec.total {
			err = fmt.Errorf("section %s accounts for %d of %d seats", sec.id, len(seen), sec.total)
		}
		if err == nil && int64(len(sec.free)) != sec.freeCount.Load() {
			err = fmt.Errorf("section %s free count drifted", sec.id)
		}
		sec.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

func copyHold(h *Hold) Hold {
	c := *h
	c.Seats = append([]string(nil), h.Seats...)
	return c
}
