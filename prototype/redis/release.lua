-- release.lua: give a HELD/CHARGING hold's seats back. Never touches SOLD.
-- Called by the sweeper (after the order is EXPIRED in Postgres), on
-- cancel, on decline, and on refund-after-expiry.
-- KEYS[1] {sale:sec}:free  KEYS[2] {sale:sec}:holds  KEYS[3] {sale:sec}:exp
-- ARGV[1] hold_id  ARGV[2] mode: 'expired' (sweeper: only if past expiry) | 'cancel'
-- Returns 'OK' | 'BAD_STATE' | 'NOT_EXPIRED'
local raw = redis.call('HGET', KEYS[2], ARGV[1])
if not raw then return 'OK' end                      -- already released
local h = cjson.decode(raw)
if h.st == 'SOLD' then return 'BAD_STATE' end
if ARGV[2] == 'expired' then
  local t = redis.call('TIME')                          -- shard clock, never the caller's
  local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
  if now < h.e then return 'NOT_EXPIRED' end
end
redis.call('SADD', KEYS[1], unpack(h.s))
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
return 'OK'
