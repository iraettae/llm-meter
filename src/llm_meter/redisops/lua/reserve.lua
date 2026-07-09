-- Atomically: read the tenant's spend, compare against the limit, reserve the estimate.
--
-- Why Lua and not MULTI/EXEC: a transaction queues commands and cannot branch on a value
-- it just read ("You can't read a value inside the batch and then branch on it"), and
-- WATCH+MULTI retries under contention, which is the worst behaviour for an admission
-- check. A script reads, decides and writes in one atomic step, first attempt, every time.
--
-- Why every number here is safe: amounts are pico_usd integers, and the tenant's budget
-- limit is CHECK-capped at 2^53 in Postgres (ADR 0004) precisely because this comparison
-- happens in Lua, where every number is an IEEE-754 double and integers above 2^53 stop
-- being exact.
--
-- KEYS[1]  {b:<tenant>}:used       committed spend, mirrors the ledger (settle.lua adds)
-- KEYS[2]  {b:<tenant>}:reserved   sum of in-flight holds
-- KEYS[3]  {b:<tenant>}:resv:<request_id>   this request's reservation marker
--          All three share the {b:<tenant>} hash tag: one slot, cluster-safe.
--
-- ARGV[1]  budget limit, pico_usd
-- ARGV[2]  estimated cost of this request, pico_usd
-- ARGV[3]  marker TTL, seconds (safety net; the reconciler is the real cleanup)
--
-- Returns {allowed, remaining_after}, both integers.

local limit = tonumber(ARGV[1])
local amount = tonumber(ARGV[2])
local ttl = tonumber(ARGV[3])

local used = tonumber(redis.call('GET', KEYS[1]) or '0')
local reserved = tonumber(redis.call('GET', KEYS[2]) or '0')

-- The same request retrying (network blip between us and the caller): its reservation is
-- already in `reserved`, so adding again would double-reserve. Idempotent success instead.
if redis.call('EXISTS', KEYS[3]) == 1 then
  return {1, limit - used - reserved}
end

if used + reserved + amount > limit then
  return {0, limit - used - reserved}
end

redis.call('INCRBY', KEYS[2], amount)
redis.call('SET', KEYS[3], amount, 'EX', ttl)
return {1, limit - used - reserved - amount}
