-- unlock_user.lua: compare-and-delete of the per-user hold lock, so a late
-- release of an old hold cannot drop the lock of a newer one.
-- KEYS[1] user:{sale}:<user_id>
-- ARGV[1] expected value (hold id, or 'pending')
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
