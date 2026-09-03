-- nack_retry.lua: Atomic retry path
--
-- Schedules a failed job for retry. Transitions to "retryable" state,
-- stores the error and full error history, increments the attempt counter,
-- and adds the job to the retry sorted set with a score representing the
-- next attempt time (computed by the caller using backoff strategy).
-- The promote.lua script later moves due retries back to available.
--
-- State transition: active → retryable
--
-- Pre-conditions:
--   - Job hash exists with state = "active"
--   - Caller has computed retry delay and next_attempt_at_ms
--   - Retries remaining (not exhausted — nack_discard handles that case)
--
-- Post-conditions:
--   - Job state = "retryable", attempt incremented, retry_delay_ms stored
--   - Error and error_history stored on job hash
--   - Removed from active set, visibility key deleted
--   - Added to ojs:retry ZSET with score = next_attempt_at_ms
--
-- Atomicity: Error recording + state change + retry scheduling are atomic.
-- Prevents duplicate retry entries or lost error history.
--
-- ARGV[1] = jobID
-- ARGV[2] = new_attempt (string)
-- ARGV[3] = error_json (empty string if none)
-- ARGV[4] = error_history_json
-- ARGV[5] = retry_delay_ms (string)
-- ARGV[6] = next_attempt_at_ms (score for retry sorted set)
-- Returns: {status, queue} or {status, current_state}
--   status 0 = success
--   status 1 = not found
--   status 2 = conflict (wrong state)

local job_id = ARGV[1]
local new_attempt = ARGV[2]
local error_json = ARGV[3]
local error_history_json = ARGV[4]
local retry_delay_ms = ARGV[5]
local next_attempt_at_ms = tonumber(ARGV[6])

local prefix = "ojs:"
local job_key = prefix .. "job:" .. job_id

local function key_type(key)
    return redis.call("TYPE", key).ok
end

local job_type = key_type(job_key)
if job_type == "none" then
    return {1}
end
if job_type ~= "hash" then
    return redis.error_reply("nack retry job key must be a hash")
end
local state = redis.call("HGET", job_key, "state")
if state ~= "active" then
    return {2, state}
end

local queue = redis.call("HGET", job_key, "queue")
local active_key = prefix .. "queue:" .. queue .. ":active"
local visibility_key = prefix .. "visibility:" .. job_id
local retry_key = prefix .. "retry"
local active_type = key_type(active_key)
if active_type ~= "none" and active_type ~= "set" then
    return redis.error_reply("nack retry active key must be a set")
end
local visibility_type = key_type(visibility_key)
if visibility_type ~= "none" and visibility_type ~= "string" then
    return redis.error_reply("nack retry visibility key must be a string")
end
local retry_type = key_type(retry_key)
if retry_type ~= "none" and retry_type ~= "zset" then
    return redis.error_reply("nack retry retry key must be a sorted set")
end
if next_attempt_at_ms == nil then
    return redis.error_reply("nack retry next-attempt score must be numeric")
end

-- Update job state
redis.call("HSET", job_key,
    "state", "retryable",
    "error_history", error_history_json,
    "attempt", new_attempt,
    "retry_delay_ms", retry_delay_ms)

if error_json ~= "" then
    redis.call("HSET", job_key, "error", error_json)
end

-- Remove from active, delete visibility
redis.call("SREM", active_key, job_id)
redis.call("DEL", visibility_key)

-- Add to retry sorted set
redis.call("ZADD", retry_key, next_attempt_at_ms, job_id)

return {0, queue}
