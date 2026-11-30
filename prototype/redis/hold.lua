-- hold.lua: take qty random free seats of one section and record a hold.
-- KEYS[1] {sale:sec}:free   KEYS[2] {sale:sec}:holds
-- KEYS[3] {sale:sec}:exp    KEYS[4] {sale:sec}:seq
-- ARGV[1] qty  ARGV[2] ttl_ms  ARGV[3] user_id  ARGV[4] section_id
-- Returns {hold_id, expires_ms, seat...} or the status string 'SOLD_OUT'.
local qty = tonumber(ARGV[1])
local t = redis.call('TIME')                          -- shard clock, never the caller's
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
if redis.call('SCARD', KEYS[1]) < qty then
  return 'SOLD_OUT'
end
local seats = redis.call('SPOP', KEYS[1], qty)
local hold_id = ARGV[4] .. '/' .. redis.call('INCR', KEYS[4])
local expires = now + tonumber(ARGV[2])
redis.call('HSET', KEYS[2], hold_id, cjson.encode({u = ARGV[3], s = seats, e = expires, st = 'HELD'}))
redis.call('ZADD', KEYS[3], expires, hold_id)
local out = {hold_id, expires}
for _, s in ipairs(seats) do out[#out + 1] = s end
return out
