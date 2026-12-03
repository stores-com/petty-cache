-- Marks a slot in a semaphore's pool as consumed so it's never used again. At least one slot always stays unconsumed.
-- KEYS are the semaphore key and its mutex key. ARGV is the slot index.
-- Replies { 'ok' }, or { 'locked' | 'missing', key } or { 'invalid', key, index }.
if redis.call('exists', KEYS[2]) == 1 then
    return { 'locked', KEYS[1] }
end

local data = redis.call('get', KEYS[1])

if not data then
    return { 'missing', KEYS[1] }
end

local pool = cjson.decode(data)
local index = tonumber(ARGV[1])

if not index or index % 1 ~= 0 or index < 0 or index >= #pool then
    return { 'invalid', KEYS[1], ARGV[1] }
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

return { 'ok' }
