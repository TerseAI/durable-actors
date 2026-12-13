redis.call('ZREM', KEYS[1], ARGV[1])
local reserved = redis.call('DEL', KEYS[2])
if reserved == 1 and ARGV[2] == '1' and redis.call('EXISTS', KEYS[3]) == 1 then
    redis.call('HINCRBYFLOAT', KEYS[3], 'tokens', 1)
end
return 1
