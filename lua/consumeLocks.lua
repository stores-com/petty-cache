-- Marks a slot in each listed semaphore's pool as consumed so it's never used again. At least one slot in a pool always stays unconsumed.
-- KEYS are the semaphore keys. ARGV are the slot indexes, in the same order.
-- Consumes every slot it can, then replies with an error for the first key that failed, if any.
local pools = {}
local failure

for i, key in ipairs(KEYS) do
    if not pools[key] then
        local data = redis.call('get', key)

        if data then
            pools[key] = cjson.decode(data)
        end
    end

    local pool = pools[key]
    local index = tonumber(ARGV[i])

    if not pool then
        failure = failure or 'Semaphore ' .. key .. " doesn't exist."
    elseif not index or index % 1 ~= 0 or index < 0 or index >= #pool then
        failure = failure or 'Index ' .. tostring(ARGV[i]) .. ' for semaphore ' .. key .. ' is invalid.'
    else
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
    end
end

for key, pool in pairs(pools) do
    redis.call('set', key, cjson.encode(pool))
end

if failure then
    return redis.error_reply(failure)
end
