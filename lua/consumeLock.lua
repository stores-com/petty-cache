-- Marks a slot in a semaphore's pool as consumed so it's never used again. At least one slot always stays unconsumed.
-- KEYS[1] is the semaphore key. ARGV[1] is the slot index.
-- Replies with an error if the semaphore doesn't exist or the index isn't one of its slots.
local data = redis.call('get', KEYS[1])

if not data then
    return redis.error_reply('Semaphore ' .. KEYS[1] .. " doesn't exist.")
end

local pool = cjson.decode(data)
local index = tonumber(ARGV[1])

if not index or index % 1 ~= 0 or index < 0 or index >= #pool then
    return redis.error_reply('Index ' .. ARGV[1] .. ' for semaphore ' .. KEYS[1] .. ' is invalid.')
end

pool[index + 1] = { status = 'consumed' }

-- Leave the slot available instead if every slot would be consumed
local consumed = 0

for _, slot in ipairs(pool) do
    if slot.status == 'consumed' then
        consumed = consumed + 1
    end
end

if consumed == #pool then
    pool[index + 1] = { status = 'available' }
end

redis.call('set', KEYS[1], cjson.encode(pool))
