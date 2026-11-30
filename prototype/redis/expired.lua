-- expired.lua: sweeper scan. Holds whose expiry has passed on THIS shard's
-- clock. The sweeper expires each order in Postgres, then calls release.lua
-- with mode 'expired'. Because confirm.lua, start_charge.lua and this scan
-- all read the same shard clock, "confirmed" and "expired" cannot both win.
-- KEYS[1] {sale:sec}:exp
-- ARGV[1] limit
local t = redis.call('TIME')                          -- shard clock, never the caller's
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
return redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, tonumber(ARGV[1]))
