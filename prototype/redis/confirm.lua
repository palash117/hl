-- confirm.lua: CHARGING -> SOLD, only before expiry. Idempotent for SOLD.
-- KEYS[1] {sale:sec}:holds  KEYS[2] {sale:sec}:exp
-- ARGV[1] hold_id
-- Returns 'OK' | 'NO_HOLD' (already released: treat as expired) | 'EXPIRED' | 'BAD_STATE'
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then return 'NO_HOLD' end
local h = cjson.decode(raw)
if h.st == 'SOLD' then return 'OK' end
if h.st ~= 'CHARGING' then return 'BAD_STATE' end
local t = redis.call('TIME')                          -- shard clock, never the caller's
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
if now >= h.e then return 'EXPIRED' end
h.st = 'SOLD'
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(h))
redis.call('ZREM', KEYS[2], ARGV[1])
return 'OK'
