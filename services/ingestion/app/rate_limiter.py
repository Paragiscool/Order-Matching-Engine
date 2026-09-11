import time

import redis.asyncio as redis

# KEYS[1] = bucket key
# ARGV[1] = max_tokens (burst size)
# ARGV[2] = refill_rate (tokens/sec)
# ARGV[3] = now (unix time, float)
# ARGV[4] = requested tokens
_LUA_TOKEN_BUCKET = """
local bucket_key = KEYS[1]
local max_tokens = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])

local data = redis.call('HMGET', bucket_key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])

if tokens == nil then
  tokens = max_tokens
  ts = now
end

local delta = math.max(0, now - ts)
tokens = math.min(max_tokens, tokens + delta * refill_rate)

local allowed = 0
if tokens >= requested then
  tokens = tokens - requested
  allowed = 1
end

redis.call('HMSET', bucket_key, 'tokens', tokens, 'ts', now)
redis.call('EXPIRE', bucket_key, 3600)

return allowed
"""


class TokenBucketRateLimiter:
    """
    Atomic Redis-backed token bucket, keyed per client_id.

    Atomicity is the whole point: a naive "GET tokens, check, SET tokens-1"
    from Python has a race window between the GET and the SET. With two
    ingestion replicas (see docker-compose: this service is meant to scale
    horizontally) both could read the same token count concurrently and both
    allow a request that should have caused one of them to be rejected.
    Running the whole check-and-decrement as a single Lua script makes it one
    atomic operation from Redis's point of view, so this is correct even with
    N replicas hitting the same Redis instance.
    """

    def __init__(self, redis_url: str, rate: float, burst: float):
        self._redis = redis.from_url(redis_url, decode_responses=True)
        self._rate = rate
        self._burst = burst
        self._script = None

    async def start(self):
        self._script = self._redis.register_script(_LUA_TOKEN_BUCKET)

    async def stop(self):
        await self._redis.aclose()

    async def allow(self, client_id: str, cost: float = 1.0) -> bool:
        key = f"ratelimit:{client_id}"
        result = await self._script(keys=[key], args=[self._burst, self._rate, time.time(), cost])
        return bool(int(result))
