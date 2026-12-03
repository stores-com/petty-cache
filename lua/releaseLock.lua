-- Marks a slot in a semaphore's pool as available again.
-- KEYS are the semaphore key and its mutex key. ARGV is the slot index.
-- Replies { 'ok' }, { 'locked', key } while the mutex is held, or { 'error', message }.
if redis.call('get', KEYS[2]) then
    return { 'locked', KEYS[1] }
end

local data = redis.call('get', KEYS[1])

if not data then
    return { 'error', 'Semaphore ' .. KEYS[1] .. " doesn't exist." }
end

local pool = cjson.decode(data)
local index = tonumber(ARGV[1])

if not index or index % 1 ~= 0 or index < 0 or index >= #pool then
    return { 'error', 'Index ' .. ARGV[1] .. ' for semaphore ' .. KEYS[1] .. ' is invalid.' }
end

pool[index + 1] = { status = 'available' }

redis.call('set', KEYS[1], cjson.encode(pool))

return { 'ok' }
