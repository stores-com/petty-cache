-- Makes every slot in a semaphore's pool available again, consumed slots included. The pool keeps its size.
-- KEYS[1] is the semaphore key.
-- Replies with the reset pool's JSON, or with an error if the semaphore doesn't exist.
local data = redis.call('get', KEYS[1])

if not data then
    return redis.error_reply('Semaphore ' .. KEYS[1] .. " doesn't exist.")
end

local pool = cjson.decode(data)

for i = 1, #pool do
    pool[i] = { status = 'available' }
end

local encoded = cjson.encode(pool)

redis.call('set', KEYS[1], encoded)

return encoded
