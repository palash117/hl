package admission

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

var t0 = time.Date(2026, 11, 27, 18, 0, 0, 0, time.UTC)

func TestStrictFIFO(t *testing.T) {
	q := NewQueue("sale1", Signer{Key: []byte("test-only-key")}, 5*time.Minute)
	for i := 0; i < 10; i++ {
		if pos := q.Join(fmt.Sprintf("u%d", i), "d", t0); pos != i {
			t.Fatalf("u%d got position %d", i, pos)
		}
	}
	if pos := q.Join("u3", "d", t0.Add(time.Minute)); pos != 3 {
		t.Fatalf("rejoin must keep place, got %d", pos)
	}
	if n := q.Admit(4, t0); n != 4 {
		t.Fatal(n)
	}
	for i := 0; i < 10; i++ {
		pos, tok, _ := q.Status(fmt.Sprintf("u%d", i))
		admitted := tok != ""
		if admitted != (i < 4) {
			t.Fatalf("u%d admitted=%v; FIFO broken", i, admitted)
		}
		if !admitted && pos != i-4 {
			t.Fatalf("u%d position %d, want %d", i, pos, i-4)
		}
	}
	if q.Depth() != 6 {
		t.Fatal(q.Depth())
	}
}

func TestTokenVerification(t *testing.T) {
	s := Signer{Key: []byte("test-only-key")}
	tok := s.Sign(Claims{User: "alice", Sale: "sale1", Device: "dev1", Exp: t0.Add(time.Minute).Unix()})

	c, err := s.Verify(tok, "sale1", t0)
	if err != nil || c.User != "alice" || c.Device != "dev1" {
		t.Fatalf("valid token: %+v %v", c, err)
	}
	if _, err := s.Verify(tok, "sale2", t0); !errors.Is(err, ErrWrongSale) {
		t.Fatalf("other sale: %v", err)
	}
	if _, err := s.Verify(tok, "sale1", t0.Add(time.Minute)); !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("expired: %v", err)
	}
	forged := Signer{Key: []byte("attacker")}.Sign(Claims{User: "alice", Sale: "sale1", Exp: t0.Add(time.Hour).Unix()})
	if _, err := s.Verify(forged, "sale1", t0); !errors.Is(err, ErrBadSignature) {
		t.Fatalf("forged: %v", err)
	}
	p, sig, _ := strings.Cut(tok, ".")
	tampered := p[:len(p)-2] + "xx." + sig
	if _, err := s.Verify(tampered, "sale1", t0); err == nil {
		t.Fatal("tampered payload accepted")
	}
}
