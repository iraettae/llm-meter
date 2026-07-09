-- Atomically settle a reservation: release the hold, record the actual spend.
--
-- Called by the outbox worker (ADR 0001), which is at-least-once by construction, so this
-- script is idempotent BY SHAPE, not by discipline: the reservation marker is the guard.
-- First run finds the marker, deletes it, and adjusts the counters. A replay finds no
-- marker and does nothing. There is no naked DECRBY anywhere, because a naked DECRBY
-- replayed once is money released twice.
--
-- The same script covers both outcomes of a request:
--   completed:  actual = what the provider reported     (used += actual)
--   failed:     actual = 0                              (hold released, nothing spent)
--
-- KEYS[1]  {b:<tenant>}:used
-- KEYS[2]  {b:<tenant>}:reserved
-- KEYS[3]  {b:<tenant>}:resv:<request_id>
--
-- ARGV[1]  actual cost, pico_usd (0 for a failed request)
--
-- Returns {released_estimate, new_used}. {0, 0} means "already settled": the caller treats
-- it as success, which is exactly what makes replays harmless.

local marker = redis.call('GET', KEYS[3])
if not marker then
  return {0, 0}
end
local estimate = tonumber(marker)

redis.call('DEL', KEYS[3])

local reserved = redis.call('DECRBY', KEYS[2], estimate)
-- Clamp, do not trust: after a Redis restart the counters may have been rebuilt by the
-- reconciler while a marker survived in a client retry path. A negative reserve is a lie;
-- zero is a smaller lie, and the reconciler trues it up against the ledger either way.
if reserved < 0 then
  redis.call('SET', KEYS[2], '0')
end

local used = redis.call('INCRBY', KEYS[1], tonumber(ARGV[1]))
return {estimate, used}
