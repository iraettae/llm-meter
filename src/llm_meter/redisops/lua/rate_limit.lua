-- Sliding-window rate limit: RPS and tokens-per-minute in ONE atomic decision.
--
-- Algorithm: sliding window counter (two buckets per window, weighted estimate), the shape
-- Redis's own rate-limiting tutorial recommends as the default: O(1) memory per tenant, no
-- boundary burst, one round trip. The sorted-set log variant is exact but pays O(M) under
-- the server's global lock for every trim; we do not need per-event timestamps.
--
-- Both limits are checked BEFORE either is consumed. Consuming an RPS slot for a request
-- that the token limit then rejects would let a client starve itself with denied requests;
-- all-or-nothing is the only fair reading of "rate limit на арендатора".
--
-- Time comes from redis.call('TIME'), not from the caller: N gateway instances do not
-- share a clock, but they do share this Redis, so the window boundary is the same for all
-- of them. (Scripts replicate by effects on Redis 5+, so TIME in a script is fine.)
--
-- KEYS[1]  {rl:<tenant>}:rps   HASH {s = window start ms, p = previous count, c = current}
-- KEYS[2]  {rl:<tenant>}:tpm   same shape
--          Shared {rl:<tenant>} hash tag: one slot, cluster-safe.
--
-- ARGV[1]  rps window ms    ARGV[2]  rps max    (cost of a request is always 1)
-- ARGV[3]  tpm window ms    ARGV[4]  tpm max    ARGV[5]  token cost of this request
--
-- Returns {allowed, retry_after_ms}. retry_after_ms is an advisory estimate of when the
-- weighted count decays under the limit, clamped to one window; it is not a guarantee.

local time = redis.call('TIME')
local now_ms = time[1] * 1000 + math.floor(time[2] / 1000)

-- Read one window's state, rotating buckets forward if the wall clock has moved past the
-- current window. Rotation is normalization, not consumption: it happens even on deny.
local function load_window(key, window)
  local h = redis.call('HMGET', key, 's', 'p', 'c')
  local start = tonumber(h[1] or '0')
  local prev = tonumber(h[2] or '0')
  local cur = tonumber(h[3] or '0')
  if start == 0 or now_ms - start >= 2 * window then
    -- Fresh key, or idle so long that both buckets expired.
    start = now_ms - (now_ms % window)
    prev, cur = 0, 0
  elseif now_ms - start >= window then
    start = start + window
    prev, cur = cur, 0
  end
  return {key = key, window = window, start = start, prev = prev, cur = cur}
end

-- The sliding estimate: the previous bucket fades out linearly as the current window ages.
local function estimate(w)
  local elapsed = now_ms - w.start
  local weight = 1 - (elapsed / w.window)
  return w.prev * weight + w.cur
end

-- Advisory wait until the weighted count would admit `cost` more.
local function retry_after(w, max, cost)
  local room = max - w.cur - cost
  if w.prev <= 0 or room < 0 then
    -- The current bucket alone already blocks; nothing decays until the next rotation.
    return w.window - (now_ms - w.start)
  end
  -- Solve prev * weight + cur + cost = max for elapsed, then subtract what has passed.
  local needed_elapsed = w.window * (1 - room / w.prev)
  local wait = needed_elapsed - (now_ms - w.start)
  if wait < 0 then
    wait = 0
  end
  return wait
end

local function save(w, add)
  redis.call('HSET', w.key, 's', w.start, 'p', w.prev, 'c', w.cur + add)
  -- Two windows of TTL: enough for the prev bucket to stay meaningful, and an idle tenant's
  -- keys evaporate on their own.
  redis.call('PEXPIRE', w.key, w.window * 2)
end

local rps = load_window(KEYS[1], tonumber(ARGV[1]))
local tpm = load_window(KEYS[2], tonumber(ARGV[3]))
local rps_max = tonumber(ARGV[2])
local tpm_max = tonumber(ARGV[4])
local tokens = tonumber(ARGV[5])

local rps_ok = estimate(rps) + 1 <= rps_max
local tpm_ok = estimate(tpm) + tokens <= tpm_max

if rps_ok and tpm_ok then
  save(rps, 1)
  save(tpm, tokens)
  return {1, 0}
end

-- Denied: persist the rotation (normalization), consume nothing, report the longer wait.
save(rps, 0)
save(tpm, 0)
local wait = 0
if not rps_ok then
  wait = retry_after(rps, rps_max, 1)
end
if not tpm_ok then
  local t = retry_after(tpm, tpm_max, tokens)
  if t > wait then
    wait = t
  end
end
return {0, math.ceil(wait)}
