-- Deletes a mutex lock only if it still holds this holder's value, so a holder whose TTL expired can't release a newer holder's lock.
-- KEYS[1] is the lock key. ARGV[1] is the value the holder set. Replies 1 if the lock was deleted, otherwise 0.
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
end

return 0
