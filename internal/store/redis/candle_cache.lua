-- KEYS share an interval hash tag. ARGV contains operation, depth, expected
-- size, channel, followed by (epoch second, revision, JSON) triples.
local starts, candles = KEYS[1], KEYS[2]
local rebuilding = ARGV[1] == 'rebuild'
local depth, expected = tonumber(ARGV[2]), tonumber(ARGV[3])

if not rebuilding and (redis.call('ZCARD', starts) ~= expected or
                       redis.call('HLEN', candles) ~= expected) then
    return -3
end

-- Check the entire batch before mutating either structure. Lua errors do
-- not roll back previous writes in a Redis script.
for n = 5, #ARGV, 3 do
    local old = redis.call('HGET', candles, ARGV[n])
    if old then
        local revision = cjson.decode(old).revision
        local incoming = tonumber(ARGV[n+1])
        if revision > incoming then return -1 end
        if revision == incoming and old ~= ARGV[n+2] then return -2 end
    end
end

if rebuilding then
    redis.call('DEL', starts, candles)
end
for n = 5, #ARGV, 3 do
    redis.call('ZADD', starts, ARGV[n], ARGV[n])
    redis.call('HSET', candles, ARGV[n], ARGV[n+2])
end

local excess = redis.call('ZCARD', starts) - depth
if excess > 0 then
    for _, member in ipairs(redis.call('ZRANGE', starts, 0, excess-1)) do
        redis.call('HDEL', candles, member)
    end
    redis.call('ZREMRANGEBYRANK', starts, 0, excess-1)
end
if not rebuilding then
    -- An evicted correction still belongs on the live channel.
    redis.call('PUBLISH', ARGV[4], ARGV[7])
end
return redis.call('ZCARD', starts)
