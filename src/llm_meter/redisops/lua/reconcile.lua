-- Apply the reconciler's correction to both budget counters at once.
--
-- A DELTA, never an absolute value. The reconciler computes the correction from a Postgres
-- snapshot taken after it read Redis, so any request that reserved in between is already
-- counted here and must survive. INCRBY preserves it; SET would silently throw it away and
-- hand the tenant free money.
--
-- Both counters move in one script so a tenant is never observed half-corrected: a `reserve`
-- landing between two separate calls would compare against a used that had moved and a
-- reserved that had not.
--
-- KEYS[1]  {b:<tenant>}:used
-- KEYS[2]  {b:<tenant>}:reserved
--
-- ARGV[1]  used delta, pico_usd (may be negative)
-- ARGV[2]  reserved delta, pico_usd (may be negative)
--
-- Returns {used, reserved} after the correction.

local used = redis.call('INCRBY', KEYS[1], tonumber(ARGV[1]))
local reserved = redis.call('INCRBY', KEYS[2], tonumber(ARGV[2]))

-- Clamped for the same reason settle.lua clamps: a negative counter is not a smaller number,
-- it is a tenant with more budget than they paid for. Zero is wrong in the safe direction,
-- and the next tick corrects it against the ledger.
if used < 0 then
  redis.call('SET', KEYS[1], '0')
  used = 0
end
if reserved < 0 then
  redis.call('SET', KEYS[2], '0')
  reserved = 0
end

return {used, reserved}
