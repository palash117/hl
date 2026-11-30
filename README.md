# Spike-resilient flash sale & ticketing platform

This repo is a technical strategy and architecture proposal for a checkout platform that has to stay **correct, fast and available** when traffic jumps from 2K to 500K+ rps in 30 seconds. It also contains a runnable Go prototype of the correctness core, with load and chaos results.

![High-level design](diagrams/hld.png)

## Problem summary

In the last drop:
- p99 latency went from 300 ms to 25 s;
- the database ran out of connections;
- some users were charged without getting an order;
- one seat was sold twice.

The root causes:
- nothing limited how much work the origin accepted;
- autoscaling multiplied DB connections;
- stock was checked and then written in two steps;
- the payment provider (PSP) was called before a durable order existed.

## The design in six points

1. **Losing is cheap.** 10M people want 50K seats.
   - A **strict-FIFO waiting room at the CDN edge**, plus bot management and proof-of-work, turns 500K rps into a controlled stream of about 5K admitted users/s.
   - Waiting, polling and "sold out" never reach the origin.
2. **Atomic, sharded seat holds.**
   - Seats live in Redis Cluster, **one hash slot per venue section**.
   - One Lua script pops n free seats and records a hold that expires at a fixed time.
   - A weighted-random router spreads a hot tier over ~50 sections.
   - A **Postgres unique index on live seats** is an independent second guard, so a double-sell is impossible even if Redis loses writes.
3. **The order comes before the money.**
   - The order is written **at hold time**, together with an outbox row.
   - Kafka, keyed by `order_id`, feeds payment workers that call the PSP with `Idempotency-Key = order_id` and look the key up before any retry.
   - A reconciler refunds anything orphaned.
4. **Synchronous hold, asynchronous payment, strict expiry.**
   - The user gets "seats held until 18:10" in under 500 ms.
   - Payment may start only with ≥ 90 s left on the hold.
   - A charge that lands after expiry is refunded.
5. **One home region, 3 AZs.**
   - Inventory is strongly consistent there; the edge is global.
   - Cold DR region now (RPO ≈ 5 min), warm standby in v2.
6. **Scale on signals that lead, not lag.**
   - Pre-warm at T-15 min for scheduled drops.
   - KEDA scales on admission rate, in-flight requests and Kafka lag; CPU is only a backstop.
   - A warm node pool covers unscheduled spikes.
   - Load is shed in a fixed order, and people who already hold seats are never shed.

## Key assumptions

From the brief:
- up to 10M users in the waiting room;
- 50K units of one hot item;
- 50:1 read:write;
- spikes are partly predictable;
- a rate-limited third-party PSP;
- users in many regions;
- 99.95% availability, and p99 < 500 ms on the reservation path.

Added:
- **The hot item is a 50K-seat venue** with ~200 sections and 4 price tiers. Fungible stock is the simpler special case.
- **During the peak, buyers choose tier + quantity (best-available, any seats).**
- At most 4 seats and **1 active hold per user** per sale.
- **10-minute holds with strict expiry**; payment needs ≥ 90 s left.
- PSP limit **1,000 charges/s**; ~60% of holders pay.
- AWS-like, **one home region with 3 AZs**.

## Repository map

| Path | What |
|---|---|
| [diagrams/](diagrams/) | `hld.png` (high-level design), `reservation-sequence.png`, `order-state.png` |
| [prototype/](prototype/) | Go reservation core (standard library, plus GORM for the order database), payment saga, reconciler, admission, HTTP server, load generator, tests |
| [prototype/redis/](prototype/redis/README.md) | Production Lua scripts the Go `seats` package models |
| [db/schema.sql](db/schema.sql) | Postgres schema with guard constraints, outbox, reconciliation queries R1–R6 |
| [loadtest/](loadtest/) | k6 spike / soak / stress profiles, chaos experiment catalogue |
| [infra/](infra/) | K8s (KEDA scaling, pre-warm CronJob, PDBs, warm node pool), Terraform (Redis ×3, Aurora, MSK) |

## Running the prototype

You need Go ≥ 1.25. The first build downloads three modules: GORM, its Postgres driver and a pure-Go SQLite driver. No Docker, Redis or C compiler is needed.

The Go commands below run from the `prototype/` directory:

```bash
cd prototype
go mod download                   # optional: fetch dependencies up front
```

### Run the tests

```bash
go vet ./...                      # static checks
go test ./...                     # unit + end-to-end saga tests + order-store contract (memory and SQLite)
go test -v ./e2e                  # end-to-end scenarios with verbose output
FLASHSALE_E2E_STORE=sqlite go test ./e2e                    # the end-to-end saga on the GORM/SQLite store
FLASHSALE_TEST_DATABASE_URL=... go test ./order/gormstore   # contract tests on a real Postgres (optional)
go test -race ./...               # race detector; needs cgo/gcc (recommended)
go test -count=30 ./seats ./e2e   # repeat the concurrency tests to shake out flakes
go test -run xxx -bench . ./seats # hold benchmark
```

### Run the project

The server and the load generator run in two terminals.

```bash
# terminal 1: start the server on 127.0.0.1:8080 (pick one)
go run ./cmd/server                                         # 50K seats, admit 5K users/s, flaky fake PSP, in-memory orders
go run ./cmd/server -db sqlite                              # same, orders in SQLite (flashsale.db) through GORM
FLASHSALE_DATABASE_URL=... go run ./cmd/server -db postgres # orders in Postgres (via PgBouncer)
go run ./cmd/server -h                                      # list all flags (venue size, hold TTL, PSP faults, bulkheads, pool)

# terminal 2: drive a full drop against it
go run ./cmd/loadgen -users 60000 -concurrency 3000   # exits non-zero if any invariant breaks
go run ./cmd/loadgen -users 2000 -concurrency 200     # quick smoke run

# chaos: take the PSP down mid-drop, then bring it back
curl -XPOST localhost:8080/admin/flags -d '{"chaos_psp_down":true}'
curl -XPOST localhost:8080/admin/flags -d '{"chaos_psp_down":false}'

# inspect
curl localhost:8080/admin/stats
curl localhost:8080/metrics
```

### k6 load profiles (optional)

Needs [k6](https://k6.io/). Run from the repo root against the prototype server at 1% scale:

```bash
cd loadtest
k6 run -e BASE_URL=http://127.0.0.1:8080 -e SCALE=0.01 spike.js
k6 run -e BASE_URL=http://127.0.0.1:8080 -e SCALE=0.01 -e DURATION=10m soak.js   # default is 8h
k6 run -e BASE_URL=http://127.0.0.1:8080 -e SCALE=0.01 stress.js
```

`FLASHSALE_TOKEN_SECRET` (see [.env.example](.env.example)) sets the token signing key. If it is unset, the server generates a random key for each process.

### Order database and connection pool

`order.Store` is the order system of record, with two implementations that pass the same contract tests (`order/ordertest`):
- **In memory** (`order/`, the default): fast, for unit tests and load runs.
- **GORM** (`order/gormstore`): Postgres in production, SQLite locally. The tables and the double-sell guard match [db/schema.sql](db/schema.sql), including the partial unique index `one_live_order_per_seat`. Status changes use optimistic locking (`UPDATE … WHERE version = ?`), so no row lock is held across a round trip.

**A connection pool is used to avoid idle connections.** Without a pool, every pod would open its own connections and leave them sitting unused between drops, which is how the database hit its connection limit in the original incident. The pool caps how many connections each pod opens, reuses them across requests, and closes any connection idle longer than the idle timeout. The database therefore holds only connections that are in use or about to be.

**How the connection pool maintains DB connections.** GORM runs on Go's `database/sql`, whose `*sql.DB` is the pool. Each process creates one pool at start-up and shares it across all goroutines.
- Each query borrows a connection only while it runs. Each transaction borrows one from `BEGIN` to `COMMIT`, which is why transactions never wait on Redis or the PSP.
- A returned connection goes back to the idle set and is reused, so requests do not pay for TCP, TLS or authentication.
- When every connection is busy, callers queue until their per-operation deadline (`-db-op-timeout`, 100 ms). The request then fails fast and is shed with a 503 instead of piling up.
- Broken connections are discarded and replaced automatically.

| Setting (flag) | Default per pod | Why |
|---|---|---|
| Max open connections (`-db-max-open-conns`) | 10 | About 250 DB transactions/s per pod at peak × ~5 ms ≈ 1.3 busy connections (Little's law); 10 leaves room for p99 latency and bursts. 230 pods × 10 = 2,300 client connections into PgBouncer, which multiplexes them onto 400 Postgres connections. |
| Max idle connections (`-db-max-idle-conns`) | 10 (= max open) | Bursts reuse warm connections instead of opening new ones. Go's default of 2 would close and reopen connections whenever load moves. |
| Idle connection timeout (`-db-conn-max-idle-time`) | 2 min | Shrinks the pool after a drop. Stays below PgBouncer's `client_idle_timeout` and the load balancer idle timeout (350 s on AWS NLB), so the pool never hands out a connection the other side has dropped. |
| Max connection lifetime (`-db-conn-max-lifetime`) | 30 min | Retires old connections so load spreads onto PgBouncer pods added by a scale-out, and DNS changes such as an Aurora failover are picked up. |

Two driver details:
- **Postgres** uses the simple query protocol (`PreferSimpleProtocol`), because PgBouncer in transaction mode cannot keep prepared statements across transactions.
- **SQLite** allows only one writer, so the store pins its pool to a single connection that is never closed. That is why SQLite runs are slower than Postgres would be.

Pool state (in use, idle, waits, wait time, and connections closed for each reason) is exported at `/metrics` as `flashsale_db_pool_*` and in `/admin/stats`. A rising wait count with `in_use` at the maximum means requests are queueing for connections.

### What the prototype models

| Production component | Prototype | Where |
|---|---|---|
| Redis section shards + Lua scripts | One mutex per section = one atomic script on one shard; per-user lock in a separate map, like a separate slot | `seats/` |
| Postgres (txn, unique live seat, outbox) | In memory: one mutex = one transaction. Or GORM on SQLite/Postgres with the real unique index, transactions and a connection pool | `order/`, `order/gormstore` |
| Kafka `orders.v1` | Partitioned log keyed by `order_id`, at-least-once, commit after work | `eventlog/` |
| PSP | `FakePSP`: rate limit, timeouts, **charge-then-lose-reply**, declines, idempotency keys, outage switch | `payment/psp.go` |
| Payment workers | Intent → breaker → charge → confirm or refund; lookup before retry; full-jitter backoff; limiter | `payment/worker.go` |
| Sweeper, outbox relay | DB-first expiry; publish-then-mark relay | `checkout/` |
| Reconciler | R1 orphan refund, R2 duplicate refund, R3/R4 alarms, R5 stuck holds | `recon/` |
| Waiting room + gateway | FIFO queue, HMAC tokens, device binding, per-user 429, bulkheads 503, 450 ms deadline, kill switches, `/metrics` | `admission/`, `cmd/server` |

It does **not** model network latency to Redis, or multiple processes. Persistence is real only with `-db sqlite` or `-db postgres`. The [Lua scripts](prototype/redis/) are reference code, not executed here.

### Prototype results

Measured 2026-11-27 on one 4-core Intel i5-7400, with the server and the load generator on the same machine.

**Tests:**
- `go vet` is clean and every test passes.
- The concurrency tests were repeated 30× with no failure: 100K users racing for 50K seats, the concurrent end-to-end drop with a flaky PSP, and the confirm-vs-expiry race.

`go test -race` could not run here because there is no C compiler on the machine; run it where cgo is available.

**GORM store (2026-11-30, same machine):**
- The contract tests pass on memory and SQLite, repeated 10×. They include 32 writers racing for one seat (exactly one wins, through the unique index) and racing status transitions (exactly one applies, through the version check).
- All 9 end-to-end scenarios pass on SQLite, repeated 5×.
- **Spike with 20K users at concurrency 1,000:** the correctness check passes on both stores (no double-sold seat, sold seats = paid seats, live charges = paid orders).
  - Hold p99 was 15 ms in memory and 450 ms on SQLite, where every write waits for the single connection. Requests that could not get the connection within their deadline were shed as 503s.
  - The Postgres path was not run here (no database on this machine). `TestPostgresContract` runs when `FLASHSALE_TEST_DATABASE_URL` is set.

**Spike run: 60K users, 3K concurrent, 50K seats, PSP with 2% timeouts, 1% lost replies and 3% declines.**

| | Result |
|---|---|
| Duration | 20.7 s; all 50K seats held in the first seconds |
| Hold latency (n=104,456) | p50 0.8 ms · p90 8.4 ms · **p99 59 ms** · max 335 ms |
| Holds | 20,678 succeeded; 39,322 users got a clean `sold_out` |
| Paid / declined / abandoned | 11,939 / 398 / 8,341 (abandoned seats return after the hold expires) |
| Hold → PAID | p50 2.8 s · p99 6.0 s (PSP limited to 1,000/s, 40 ms latency) |
| **Correctness** | **0 double-sold seats; seats sold = seats in paid orders (29,520); live charges = paid orders (11,939); 0 reconciler alarms** |

**PSP outage run: 30K users, 2-minute holds, PSP down for 20 s mid-drop, reconciler every 2 s.**

| | Result |
|---|---|
| Breaker | Opened within seconds; workers stopped calling; admission slowed to 25% |
| Orders | 11,883 paid, 384 declined, **77 cancelled without any charge** (< 90 s left once the PSP came back) |
| Hold latency during the outage | p99 31 ms. Holds and browsing were unaffected (payment bulkhead) |
| Hold → PAID | p99 30 s: charges waited in Kafka, then drained |
| **Correctness** | **Live charges = paid orders; 0 reconciler alarms throughout** |

The first outage run raised transient reconciler alarms. They were false positives caused by the order in which the reconciler read orders and charges. The fix: read orders before charges, because an order becomes PAID only after its charge exists.

## How the brief maps to this repo

| Brief item | Where |
|---|---|
| 2 Request flow | [sequence](diagrams/reservation-sequence.png) |
| 2 Inventory: atomic decrement, TTL holds, release, hot keys | [Lua](prototype/redis/), [`seats`](prototype/seats/seats.go) |
| 2 Pre-warm vs autoscale | [infra/k8s](infra/k8s/) |
| 2 Diagram | [diagrams/hld.png](diagrams/hld.png) |
| 3 Partial failures | e2e tests |
| 4 Load and chaos plan, game days | [loadtest/](loadtest/) |
| 4 Detecting oversell, duplicate charges, stuck holds | [schema R1–R6](db/schema.sql), [`recon`](prototype/recon/recon.go) |
| No secrets; `.env.example` | [.env.example](.env.example), [.gitignore](.gitignore); Terraform uses Secrets Manager / IAM auth |
