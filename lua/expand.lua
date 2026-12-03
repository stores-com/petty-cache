-- Adds available slots to a semaphore's pool until it has the requested size. A pool never shrinks.
-- KEYS are the semaphore key and its mutex key. ARGV is the requested size.
-- Replies { 'ok' }, { 'locked', key } while the mutex is held, or { 'error', message }.
if redis.call('get', KEYS[2]) then
    return { 'locked', KEYS[1] }
end

local data = redis.call('get', KEYS[1])

if not data then
    return { 'error', 'Semaphore ' .. KEYS[1] .. " doesn't exist." }
end

local pool = cjson.decode(data)
local size = tonumber(ARGV[1])

if #pool > size then
    return { 'error', 'Cannot shrink pool, size is ' .. #pool .. ' and you requested a size of ' .. ARGV[1] .. '.' }
end

if #pool == size then
    return { 'ok' }
end

for i = #pool + 1, size do
    pool[i] = { status = 'available' }
end

redis.call('set', KEYS[1], cjson.encode(pool))

return { 'ok' }
