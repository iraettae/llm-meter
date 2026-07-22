-- The circuit breaker's decision, taken atomically in Redis so every instance shares it.
--
-- State lives in Redis and not in the process for one reason: with twenty instances holding
-- twenty private breakers, a provider that just died gets hit by twenty streams of traffic
-- and each instance has to learn the same lesson separately. Shared state means the first
-- instance to notice protects the other nineteen.
--
-- FOUR keys, and the split between the first and the last is the part that took a rewrite to
-- get right. The first attempt used one key whose TTL was the cooldown, which made "we are
-- cooling down" and "the cooldown just ended, somebody should probe" the same observation:
-- while the key existed the circuit refused, and the moment it expired the circuit looked
-- like it had never tripped at all, so every instance was let through at once. That is the
-- thundering herd this exists to prevent, arrived at from the other direction.
--
-- So: `cooldown` is a key that exists only while waiting and carries the wait as its TTL.
-- `tripped` outlives it and means "not proven healthy since the last trip", which is what
-- makes the end of a cooldown distinguishable from a circuit that was never open. Only a
-- success clears it.
--
-- The half-open probe is claimed so exactly one instance wins and everyone else keeps being
-- refused. SET NX expresses that, but the exclusion does not actually depend on NX: this whole
-- script runs atomically in Redis, one invocation at a time, so even a plain EXISTS-then-SET
-- here would be race-free. The load-bearing fact is that the claim happens INSIDE the script.
-- Move it out to the client (GET, then SET) and twenty instances race; that is the mistake to
-- avoid, not the choice of primitive within. The probe key's TTL is mandatory for a different
-- reason: without it, an instance that wins the probe and then dies before reporting back holds
-- the claim forever and the circuit never closes, so an outage that started with the provider
-- ends with us.
--
-- KEYS[1]  {cb:<provider>:<model>}:cooldown  exists while waiting; TTL is the wait
-- KEYS[2]  {cb:<provider>:<model>}:failures  rolling failure count
-- KEYS[3]  {cb:<provider>:<model>}:probe     the half-open claim
-- KEYS[4]  {cb:<provider>:<model>}:tripped   set at the trip, cleared only by a success
--
-- ARGV[1]  command: 'check' | 'success' | 'failure'
-- ARGV[2]  failure threshold
-- ARGV[3]  failure window, seconds
-- ARGV[4]  cooldown, seconds
-- ARGV[5]  probe TTL, seconds
--
-- Returns {allowed, state} where state is one of 'closed' | 'open' | 'half_open'.

local command = ARGV[1]
local threshold = tonumber(ARGV[2])
local window = tonumber(ARGV[3])
local cooldown = tonumber(ARGV[4])
local probe_ttl = tonumber(ARGV[5])

-- How long `tripped` survives with nobody probing. Generous against the cooldown, so it is
-- never the thing that ends an outage, but finite: a circuit tripped by a model that then
-- stopped receiving traffic entirely should not leave a key behind forever.
local TRIPPED_TTL = cooldown * 60

local function start_cooling()
  redis.call('SET', KEYS[1], '1', 'EX', cooldown)
  redis.call('SET', KEYS[4], '1', 'EX', TRIPPED_TTL)
  redis.call('DEL', KEYS[2])
  redis.call('DEL', KEYS[3])
end

if command == 'check' then
  if redis.call('EXISTS', KEYS[1]) == 1 then
    -- Still cooling down. Nobody probes yet, not even the first caller.
    return {0, 'open'}
  end
  if redis.call('EXISTS', KEYS[4]) == 0 then
    return {1, 'closed'}
  end
  -- Cooled down but not proven healthy. Whoever claims the probe key goes through; everyone
  -- else waits. SET NX is the claim, and its TTL is what stops a dead claimant wedging it.
  local claimed = redis.call('SET', KEYS[3], '1', 'NX', 'EX', probe_ttl)
  if claimed then
    return {1, 'half_open'}
  end
  return {0, 'open'}
end

if command == 'success' then
  -- A success closes the circuit outright rather than decrementing towards it. Half measures
  -- keep a recovered provider half-blocked for another window for no reason: the probe was
  -- the evidence, and it came back positive.
  redis.call('DEL', KEYS[1], KEYS[2], KEYS[3], KEYS[4])
  return {1, 'closed'}
end

if command == 'failure' then
  -- A failure while `tripped` is set is the probe failing: straight back to a full cooldown,
  -- without letting the failure counter get a vote.
  if redis.call('EXISTS', KEYS[4]) == 1 then
    start_cooling()
    return {0, 'open'}
  end
  local failures = redis.call('INCR', KEYS[2])
  if failures == 1 then
    -- The window starts at the first failure and is not extended by later ones, so this is a
    -- fixed window rather than a sliding one: N failures within any one window trip it. A
    -- sliding window would be more precise and would need a sorted set per provider; for a
    -- trip decision the extra precision buys nothing the cooldown does not already smear.
    redis.call('EXPIRE', KEYS[2], window)
  end
  if failures >= threshold then
    start_cooling()
    return {0, 'open'}
  end
  return {1, 'closed'}
end

return redis.error_reply('unknown breaker command: ' .. tostring(command))
