-- Acquires a slot in every listed semaphore, or in none of them.
-- KEYS are the semaphore keys followed by each semaphore's mutex key. ARGV is the current time and the slot TTL in ms.
-- Replies { 'ok', index, ... } on success. For the first semaphore that stopped it, replies { 'locked', key } while its mutex is held,
-- or { 'error', message }.
local count = #KEYS / 2
local now = tonumber(ARGV[1])
local pools = {}
local result = { 'ok' }

for i = 1, count do
    local key = KEYS[i]

    if redis.call('get', KEYS[count + i]) then
        return { 'locked', key }
    end

    if not pools[key] then
        local data = redis.call('get', key)

        if not data then
            return { 'error', 'Semaphore ' .. key .. " doesn't exist." }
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
            -- Compares ttls the way v5 did: a null ttl counts as expired, and a ttl stored as a string counts as its number
            local ttl = slot.ttl == cjson.null and 0 or tonumber(slot.ttl)

            if ttl and ttl <= now then
                index = j
                break
            end
        end
    end

    if not index then
        return { 'error', 'Semaphore ' .. key .. " doesn't have any available slots." }
    end

    pools[key][index] = { status = 'acquired', ttl = now + tonumber(ARGV[2]) }
    result[i + 1] = index - 1
end

for key, pool in pairs(pools) do
    redis.call('set', key, cjson.encode(pool))
end

return result
