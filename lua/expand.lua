-- Adds available slots to a semaphore's pool until it has the requested size, up to 100,000. A pool never shrinks.
-- KEYS[1] is the semaphore key. ARGV[1] is the requested size.
-- Replies with an error if the semaphore doesn't exist, or the size is smaller than the pool or isn't a whole number up to 100,000.
local data = redis.call('get', KEYS[1])

if not data then
    return redis.error_reply('Semaphore ' .. KEYS[1] .. " doesn't exist.")
end

local pool = cjson.decode(data)
local size = tonumber(ARGV[1])

if #pool > size then
    return redis.error_reply('Cannot shrink pool, size is ' .. #pool .. ' and you requested a size of ' .. ARGV[1] .. '.')
end

if #pool == size then
    return
end

-- Rejects a size that isn't a whole number or is over 100,000 (NaN and infinity fail % 1), so the loop below can't run away inside Redis
if size % 1 ~= 0 or size > 100000 then
    return redis.error_reply('Size ' .. ARGV[1] .. ' for semaphore ' .. KEYS[1] .. ' is invalid.')
end

for i = #pool + 1, size do
    pool[i] = { status = 'available' }
end

redis.call('set', KEYS[1], cjson.encode(pool))
