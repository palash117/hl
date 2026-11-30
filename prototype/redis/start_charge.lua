-- start_charge.lua: HELD -> CHARGING if at least min_window_ms remain.
-- Strict expiry: the expiry time is never extended.
-- KEYS[1] {sale:sec}:holds
-- ARGV[1] hold_id  ARGV[2] min_window_ms
-- Returns 'OK' | 'NO_HOLD' | 'EXPIRED' | 'TOO_LATE' | 'BAD_STATE'
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then return 'NO_HOLD' end
local h = cjson.decode(raw)
if h.st == 'CHARGING' then return 'OK' end          -- idempotent retry
if h.st ~= 'HELD' then return 'BAD_STATE' end
local t = redis.call('TIME')                          -- shard clock, never the caller's
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
if now >= h.e then return 'EXPIRED' end
if h.e - now < tonumber(ARGV[2]) then return 'TOO_LATE' end
h.st = 'CHARGING'
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(h))
return 'OK'
