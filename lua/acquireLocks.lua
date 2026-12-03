-- Acquires a slot in every listed semaphore, or in none of them.
-- KEYS are the semaphore keys. ARGV is the current time and the slot TTL in ms.
-- Replies with the slot indexes in the order of KEYS, or with an error for the first semaphore that stopped it.
local now = tonumber(ARGV[1])
local pools = {}
local result = {}

for i, key in ipairs(KEYS) do
    if not pools[key] then
        local data = redis.call('get', key)

        if not data then
            return redis.error_reply('Semaphore ' .. key .. " doesn't exist.")
        end

        pools[key] = cjson.decode(data)
    end

    local index

    for j, slot in ipairs(pools[key]) do
        if slot.status == 'available' then
            index = j
            break
        end
    end

    if not index then
        for j, slot in ipairs(pools[key]) do
            if slot.ttl and slot.ttl <= now then
                index = j
                break
            end
        end
    end

    if not index then
        return redis.error_reply('Semaphore ' .. key .. " doesn't have any available slots.")
    end

    pools[key][index] = { status = 'acquired', ttl = now + tonumber(ARGV[2]) }
    result[i] = index - 1
end

for key, pool in pairs(pools) do
    redis.call('set', key, cjson.encode(pool))
end

return result
