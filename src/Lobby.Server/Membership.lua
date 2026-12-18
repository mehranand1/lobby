-- RedisMembership passes the pool prefix, the operation name, and any operation-specific arguments in ARGV.
-- The expiring membership hashes hold live leases. The session and reference hashes support ownership and cleanup.
local prefix, operation = ARGV[1], ARGV[2]
local order = prefix .. ':order'
local counts = prefix .. ':counts'
local full_until = prefix .. ':full-until'
local sessions = prefix .. ':sessions'
local kick = prefix .. ':kick'

local function members(lobby)
    return prefix .. ':members:' .. lobby
end

local function references(lobby)
    return prefix .. ':references:' .. lobby
end

local function lobby_of(session)
    return string.match(session, '^([^|]+)|')
end

local function live_count(lobby)
    -- Redis 8.8 filters expired hash fields from HKEYS, even before active expiration removes them.
    return #redis.call('HKEYS', members(lobby))
end

-- Membership cleanup may open a seat before the recorded expiry deadline.
local function update_count(lobby)
    redis.call('ZREM', full_until, lobby)
    local count = live_count(lobby)
    if redis.call('ZSCORE', order, lobby) then
        redis.call('ZADD', counts, count, lobby)
    end
    return count
end

local function remember_full(lobby, fields, now)
    -- Until this deadline, only an explicit membership change can make a seat available.
    local earliest
    for _, deadline in ipairs(redis.call('HPEXPIRETIME', members(lobby), 'FIELDS', #fields, unpack(fields))) do
        if deadline == -2 then
            return
        end
        if deadline > 0 and (not earliest or deadline < earliest) then
            earliest = deadline
        end
    end
    if earliest and earliest > now then
        redis.call('ZADD', full_until, earliest, lobby)
    end
end

-- Remove the user-wide entry only if it still points to the lease being cleaned up.
local function drop_reference(lobby, user, session)
    redis.call('HDEL', references(lobby), user)
    if redis.call('HGET', sessions, user) == session then
        redis.call('HDEL', sessions, user)
    end
end

local function clear_expired_reference(lobby, user)
    local session = redis.call('HGET', references(lobby), user)
    if session and not redis.call('HGET', members(lobby), user) then
        drop_reference(lobby, user, session)
        redis.call('PUBLISH', kick, 'expired|' .. session)
    end
end

if operation == 'register' then
    local lobby = ARGV[3]
    redis.call('ZREM', full_until, lobby)
    redis.call('ZADD', order, 'NX', lobby, lobby)
    redis.call('ZADD', counts, 'NX', live_count(lobby), lobby)
    return 1
end

if operation == 'needs-standby' then
    local newest = redis.call('ZRANGE', order, -1, -1)[1]
    return (not newest or live_count(newest) >= tonumber(ARGV[3])) and 1 or 0
end

-- Preserve an existing user's seat on replacement. Otherwise claim the first live vacancy in lobby order.
-- Return the lobby ID, lease value, standby hint, and committed occupancy, or nil when the pool has no vacancy.
if operation == 'join' then
    local user, connection, replica, ttl = ARGV[3], ARGV[4], ARGV[5], ARGV[6]
    local capacity, standby_threshold = tonumber(ARGV[7]), tonumber(ARGV[8])
    local previous = redis.call('HGET', sessions, user)
    local lobby, count
    if previous then
        local previous_lobby = lobby_of(previous)
        if redis.call('HGET', members(previous_lobby), user) == previous then
            lobby = previous_lobby
            count = live_count(lobby)
            redis.call('ZREM', full_until, lobby)
        elseif redis.call('HGET', references(previous_lobby), user) == previous then
            drop_reference(previous_lobby, user, previous)
            update_count(previous_lobby)
        end
    end

    if not lobby then
        local time = redis.call('TIME')
        local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
        redis.call('ZREMRANGEBYSCORE', full_until, '-inf', now)
        -- ZDIFF keeps the creation order from the first set. Inspect uncertain lobbies against their live leases.
        for _, candidate in ipairs(redis.call('ZDIFF', 2, order, full_until)) do
            local fields = redis.call('HKEYS', members(candidate))
            local occupancy = #fields
            if occupancy < capacity then
                lobby, count = candidate, occupancy + 1
                break
            end
            remember_full(candidate, fields, now)
        end
    end
    if not lobby then
        return nil
    end

    local session = lobby .. '|' .. connection .. '|' .. replica
    redis.call('HSETEX', members(lobby), 'EX', ttl, 'FIELDS', 1, user, session)
    redis.call('HSET', references(lobby), user, session)
    redis.call('HSET', sessions, user, session)
    redis.call('ZADD', counts, count, lobby)
    if previous and previous ~= session then
        redis.call('PUBLISH', kick, 'replaced|' .. previous)
    end
    local newest = redis.call('ZRANGE', order, -1, -1)[1]
    return {lobby, session, (lobby == newest and count >= standby_threshold) and 1 or 0, count}
end

if operation == 'heartbeat' then
    local user, expected, ttl = ARGV[3], ARGV[4], ARGV[5]
    local key = members(lobby_of(expected))
    if redis.call('HGET', sessions, user) == expected and redis.call('HGET', key, user) == expected then
        -- Renewals can only extend a lease, so they cannot make a cached full lobby available sooner.
        local result = redis.call('HEXPIRE', key, ttl, 'GT', 'FIELDS', 1, user)[1]
        return result >= 0 and 1 or 0
    end
    return 0
end

if operation == 'leave' then
    local user, expected = ARGV[3], ARGV[4]
    local lobby = lobby_of(expected)
    if redis.call('HGET', references(lobby), user) == expected then
        redis.call('HDEL', members(lobby), user)
        drop_reference(lobby, user, expected)
        update_count(lobby)
    end
    return 1
end

-- An expiration event supplies affected fields. Reconciliation reads every reference for the lobby.
if operation == 'expire' or operation == 'reconcile' then
    local lobby = ARGV[3]
    local users = operation == 'reconcile' and redis.call('HKEYS', references(lobby)) or {unpack(ARGV, 4)}
    for _, user in ipairs(users) do
        clear_expired_reference(lobby, user)
    end
    return update_count(lobby)
end

-- Return one status per user-and-lease pair in input order.
if operation == 'validate' then
    local result = {}
    for index = 3, #ARGV, 2 do
        local user, expected = ARGV[index], ARGV[index + 1]
        local current = redis.call('HGET', sessions, user)
        if current and current ~= expected then
            result[#result + 1] = 'replaced'
        elseif current and redis.call('HGET', members(lobby_of(expected)), user) == expected then
            result[#result + 1] = 'live'
        else
            result[#result + 1] = 'expired'
        end
    end
    return result
end

if operation == 'retire' then
    local lobby = ARGV[3]
    if not redis.call('ZSCORE', order, lobby) or live_count(lobby) ~= 0 then
        return 0
    end

    -- Check again in the same Redis operation that removes the lobby from allocation.
    for _, older in ipairs(redis.call('ZRANGE', order, 0, -1)) do
        if older == lobby then
            return 0
        end
        if live_count(older) == 0 then
            for _, user in ipairs(redis.call('HKEYS', references(lobby))) do
                clear_expired_reference(lobby, user)
            end
            redis.call('ZREM', order, lobby)
            redis.call('ZREM', counts, lobby)
            redis.call('ZREM', full_until, lobby)
            redis.call('DEL', members(lobby), references(lobby))
            return 1
        end
    end
    return 0
end

return redis.error_reply('Unknown lobby membership operation')
