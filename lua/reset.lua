-- Makes every slot in a semaphore's pool available again, consumed slots included. The pool keeps its size.
-- KEYS are the semaphore key and its mutex key.
-- Replies { 'ok', pool JSON }, or { 'locked' | 'missing', key }.
if redis.call('exists', KEYS[2]) == 1 then
    return { 'locked', KEYS[1] }
end

local data = redis.call('get', KEYS[1])

if not data then
    return { 'missing', KEYS[1] }
end

local pool = cjson.decode(data)

for i = 1, #pool do
    pool[i] = { status = 'available' }
end

local encoded = cjson.encode(pool)

redis.call('set', KEYS[1], encoded)

return { 'ok', encoded }
