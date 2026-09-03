-- nack_discard.lua: Atomic discard path
--
-- Permanently marks a job as discarded after all retries are exhausted.
-- Records the final error and full error history. Optionally routes the
-- job to the dead letter queue for manual inspection/retry (controlled
-- by the on_exhaustion policy from the job's retry configuration).
--
-- State transition: active → discarded
--
-- Pre-conditions:
--   - Job hash exists with state = "active"
--   - Caller has determined max retries are exhausted
--
-- Post-conditions:
--   - Job state = "discarded", completed_at set, attempt updated
--   - Error and error_history stored on job hash
--   - Removed from active set, visibility key deleted
--   - If on_exhaustion = "dead_letter": job added to ojs:dead ZSET
--
-- Atomicity: Error recording + state transition + dead letter routing
-- happen in one Lua execution. Prevents partial updates where error is
-- stored but state isn't transitioned.
--
-- ARGV[1] = jobID
-- ARGV[2] = new_attempt (string)
-- ARGV[3] = error_json (empty string if none)
-- ARGV[4] = error_history_json
-- ARGV[5] = completed_at
-- ARGV[6] = on_exhaustion ("discard" or "dead_letter")
-- ARGV[7] = now_ms (for dead letter score)
-- Returns: {status, queue} or {status, current_state}
--   status 0 = success
--   status 1 = not found
--   status 2 = conflict (wrong state)

local job_id = ARGV[1]
local new_attempt = ARGV[2]
local error_json = ARGV[3]
local error_history_json = ARGV[4]
local completed_at = ARGV[5]
local on_exhaustion = ARGV[6]
local now_ms = tonumber(ARGV[7])

local prefix = "ojs:"
local job_key = prefix .. "job:" .. job_id
local pending_outcomes_key = prefix .. "workflows:pending-outcomes"

local function key_type(key)
    return redis.call("TYPE", key).ok
end

local job_type = key_type(job_key)
if job_type == "none" then
    return {1}
end
if job_type ~= "hash" then
    return redis.error_reply("nack discard job key must be a hash")
end

-- Read current state
local state = redis.call("HGET", job_key, "state")
if state ~= "active" then
    return {2, state}
end

local queue = redis.call("HGET", job_key, "queue")
local active_key = prefix .. "queue:" .. queue .. ":active"
local visibility_key = prefix .. "visibility:" .. job_id
local dead_key = prefix .. "dead"
local active_type = key_type(active_key)
if active_type ~= "none" and active_type ~= "set" then
    return redis.error_reply("nack discard active key must be a set")
end
local visibility_type = key_type(visibility_key)
if visibility_type ~= "none" and visibility_type ~= "string" then
    return redis.error_reply("nack discard visibility key must be a string")
end
local dead_type = key_type(dead_key)
if dead_type ~= "none" and dead_type ~= "zset" then
    return redis.error_reply("nack discard dead-letter key must be a sorted set")
end
local outcomes_type = key_type(pending_outcomes_key)
if outcomes_type ~= "none" and outcomes_type ~= "hash" then
    return redis.error_reply("workflow pending-outcomes key must be a hash")
end
if now_ms == nil then
    return redis.error_reply("nack discard now_ms must be numeric")
end

-- Update job state
redis.call("HSET", job_key,
    "state", "discarded",
    "completed_at", completed_at,
    "error_history", error_history_json,
    "attempt", new_attempt)

if error_json ~= "" then
    redis.call("HSET", job_key, "error", error_json)
end

-- Remove from active, delete visibility
redis.call("SREM", active_key, job_id)
redis.call("DEL", visibility_key)

-- Add to dead letter queue if configured
if on_exhaustion == "dead_letter" then
    redis.call("ZADD", dead_key, now_ms, job_id)
end

local workflow_id = redis.call("HGET", job_key, "workflow_id") or ""
if workflow_id ~= "" then
    redis.call("HSET", pending_outcomes_key, job_id, "discarded")
end

return {0, queue, workflow_id}
