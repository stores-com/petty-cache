-- Adds available slots to a semaphore's pool until it has the requested size. A pool never shrinks.
-- KEYS are the semaphore key and its mutex key. ARGV is the requested size.
-- Replies { 'ok' }, or { 'locked' | 'missing', key } or { 'shrink', key, size, requested size }.
if redis.call('exists', KEYS[2]) == 1 then
    return { 'locked', KEYS[1] }
end

local data = redis.call('get', KEYS[1])

if not data then
    return { 'missing', KEYS[1] }
end

local pool = cjson.decode(data)
local size = tonumber(ARGV[1])

if #pool > size then
    return { 'shrink', KEYS[1], #pool, ARGV[1] }
end

if #pool == size then
    return { 'ok' }
end

for i = #pool + 1, size do
    pool[i] = { status = 'available' }
end

redis.call('set', KEYS[1], cjson.encode(pool))

return { 'ok' }
