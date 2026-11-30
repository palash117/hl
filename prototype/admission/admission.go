// Package admission is the origin side of the virtual waiting room.
//
// Production: the CDN vendor's edge page holds users and polls; position is
// a Redis ZSET on the dedicated waiting-room cluster scored by edge arrival
// timestamp (ms) with a sequence tie-break, so the order is strict FIFO by
// arrival up to cross-POP clock skew. An admitter pops users at a rate the
// origin has been load-tested to handle and issues signed tokens.
//
// Prototype: one process is one "POP", so arrival order is join order.
package admission

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"
)

// Token errors.
var (
	ErrBadToken     = errors.New("admission: malformed token")
	ErrBadSignature = errors.New("admission: bad signature")
	ErrTokenExpired = errors.New("admission: token expired")
	ErrWrongSale    = errors.New("admission: token is for another sale")
)

// Claims inside an admission token.
type Claims struct {
	User   string `json:"u"`
	Sale   string `json:"s"`
	Device string `json:"d"`
	Exp    int64  `json:"e"` // unix seconds
}

// Signer signs and verifies tokens with HMAC-SHA256. The key comes from the
// environment (secret manager in production), never from the repo.
type Signer struct{ Key []byte }

var b64 = base64.RawURLEncoding

// Sign returns payload.signature.
func (s Signer) Sign(c Claims) string {
	payload, _ := json.Marshal(c)
	p := b64.EncodeToString(payload)
	return p + "." + b64.EncodeToString(s.mac(p))
}

func (s Signer) mac(p string) []byte {
	m := hmac.New(sha256.New, s.Key)
	m.Write([]byte(p))
	return m.Sum(nil)
}

// Verify checks signature, expiry and sale. Device binding is checked by the
// caller against the request's device cookie.
func (s Signer) Verify(tok, sale string, now time.Time) (Claims, error) {
	p, sig, ok := strings.Cut(tok, ".")
	if !ok {
		return Claims{}, ErrBadToken
	}
	got, err := b64.DecodeString(sig)
	if err != nil {
		return Claims{}, ErrBadToken
	}
	if !hmac.Equal(got, s.mac(p)) {
		return Claims{}, ErrBadSignature
	}
	raw, err := b64.DecodeString(p)
	if err != nil {
		return Claims{}, ErrBadToken
	}
	var c Claims
	if err := json.Unmarshal(raw, &c); err != nil {
		return Claims{}, ErrBadToken
	}
	if now.Unix() >= c.Exp {
		return Claims{}, ErrTokenExpired
	}
	if c.Sale != sale {
		return Claims{}, ErrWrongSale
	}
	return c, nil
}

// Queue is a strict-FIFO waiting room for one sale.
type Queue struct {
	Sale     string
	Signer   Signer
	TokenTTL time.Duration // how long an admitted user may use the token

	mu       sync.Mutex
	order    []entry        // FIFO by arrival
	head     int            // next to admit
	index    map[string]int // user -> position in order
	admitted map[string]string
}

type entry struct {
	user, device string
	arrived      time.Time
}

// NewQueue makes an empty queue.
func NewQueue(sale string, s Signer, ttl time.Duration) *Queue {
	return &Queue{Sale: sale, Signer: s, TokenTTL: ttl, index: map[string]int{}, admitted: map[string]string{}}
}

// Join puts a user in line. Joining again keeps the original place, so
// refreshing the page never helps or hurts.
func (q *Queue) Join(user, device string, now time.Time) (position int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if i, ok := q.index[user]; ok {
		return max(i-q.head, 0)
	}
	q.index[user] = len(q.order)
	q.order = append(q.order, entry{user: user, device: device, arrived: now})
	return len(q.order) - 1 - q.head
}

// Admit lets the next n users in, in arrival order, and returns how many
// were admitted.
func (q *Queue) Admit(n int, now time.Time) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	k := 0
	for ; k < n && q.head < len(q.order); k++ {
		e := q.order[q.head]
		q.head++
		q.admitted[e.user] = q.Signer.Sign(Claims{
			User: e.user, Sale: q.Sale, Device: e.device, Exp: now.Add(q.TokenTTL).Unix(),
		})
	}
	return k
}

// Status returns the user's place in line (0 = next), or their token once
// admitted. ok is false if the user never joined.
func (q *Queue) Status(user string) (position int, token string, ok bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if t, adm := q.admitted[user]; adm {
		return 0, t, true
	}
	i, joined := q.index[user]
	if !joined {
		return 0, "", false
	}
	return i - q.head, "", true
}

// Depth is how many users are still waiting.
func (q *Queue) Depth() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.order) - q.head
}
