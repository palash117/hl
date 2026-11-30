# Production Redis scripts (reference)

These are the Redis Cluster (Redis >= 7, effects replication) scripts that the Go
`seats` package models. Each script touches only keys of **one section**, all of
which share the hash tag `{<sale>:<section>}`, so a script runs atomically on
the one shard that owns that section. They are reference code: this repo's
tests run against the in-process model, because no Redis is available in the
build environment. Run them against a real Redis in staging before use.

| Key | Type | Content |
|---|---|---|
| `{sale:sec}:free` | SET | free seat ids of the section |
| `{sale:sec}:holds` | HASH | hold id -> JSON `{u, s:[seats], e:expiry_ms, st}` |
| `{sale:sec}:exp` | ZSET | hold id scored by expiry (ms), drives the sweeper |
| `{sale:sec}:seq` | STRING | hold id sequence |
| `user:{sale}:<user>` | STRING | user's active hold id (different slot; `SET NX PX`) |

Flow: `SET user:{sale}:<u> pending NX PX 60000` -> `hold.lua` -> `SET user:... <hold_id> XX PXAT <expiry>`
(on `SOLD_OUT`: `unlock_user.lua pending`). Payment start: `start_charge.lua`. PSP
success: `confirm.lua`. Sweeper every 1 s per section: `expired.lua`, expire each order in Postgres,
then `release.lua <hold_id> expired`, then `unlock_user.lua <hold_id>`. Cancel/decline/refund paths call
`release.lua <hold_id> cancel`.

**Time comes from the shard (`redis.call('TIME')`), never from the caller.** Every
expiry decision (hold, start_charge, confirm, sweep) reads one clock, so a
payment worker with a lagging clock cannot confirm a hold the sweeper already
expired. (Redis >= 7 allows `TIME` in scripts with effects replication.)
