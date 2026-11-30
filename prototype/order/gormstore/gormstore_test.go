package gormstore

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"flashsale/order"
	"flashsale/order/ordertest"
)

func openSQLite(t *testing.T) *Store {
	t.Helper()
	s, err := Open(Config{Driver: "sqlite", DSN: filepath.Join(t.TempDir(), "orders.db"), AutoMigrate: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestSQLiteContract(t *testing.T) {
	ordertest.Run(t, func(t *testing.T) order.Store { return openSQLite(t) })
}

// TestPostgresContract runs against a real Postgres when
// FLASHSALE_TEST_DATABASE_URL is set (never committed; see .env.example).
// Ids are unique per run, so a scratch database can be reused.
func TestPostgresContract(t *testing.T) {
	dsn := os.Getenv("FLASHSALE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("FLASHSALE_TEST_DATABASE_URL not set")
	}
	var once sync.Once
	var shared *Store
	ordertest.Run(t, func(t *testing.T) order.Store {
		once.Do(func() {
			s, err := Open(Config{Driver: "postgres", DSN: dsn, AutoMigrate: true, OpTimeout: 2 * time.Second})
			if err != nil {
				t.Fatal(err)
			}
			shared = s
		})
		return shared
	})
	if shared != nil {
		_ = shared.Close()
	}
}

// The pool settings must reach database/sql.
func TestPoolIsConfigured(t *testing.T) {
	s, err := Open(Config{Driver: "postgres", DSN: "postgres://placeholder@127.0.0.1:1/none?connect_timeout=1"})
	if err == nil {
		_ = s.Close()
		t.Skip("unexpected database listening on port 1")
	}
	// Postgres is not reachable here, so check through SQLite (forced to one
	// connection) and through the defaults.
	sq := openSQLite(t)
	if st := sq.Stats(); st.MaxOpenConnections != 1 {
		t.Fatalf("sqlite max open = %d, want 1", st.MaxOpenConnections)
	}
	p := DefaultPool()
	if p.MaxOpenConns != 10 || p.MaxIdleConns != p.MaxOpenConns || p.ConnMaxIdleTime != 2*time.Minute || p.ConnMaxLifetime != 30*time.Minute {
		t.Fatalf("default pool = %+v", p)
	}
}

// Connections are reused: many sequential operations do not open more than
// the pool allows.
func TestPoolReusesConnections(t *testing.T) {
	s := openSQLite(t)
	for i := range 200 {
		if _, err := s.Get("missing"); err == nil {
			t.Fatal(i)
		}
	}
	if st := s.Stats(); st.OpenConnections != 1 || st.MaxIdleClosed != 0 {
		t.Fatalf("pool churned: %+v", st)
	}
}
