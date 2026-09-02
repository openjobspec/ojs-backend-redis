-- retry_dead_letter.lua: Atomic DLQ retry
--
-- Resurrects a job from the dead letter queue back into the available queue.
-- Resets the attempt counter to 0, clears all error-related fields and
-- completion timestamp, giving the job a fresh start. Typically triggered
-- by an admin action via the Admin API or CLI.
--
-- State transition: discarded → available
--
-- Pre-conditions:
--   - Job ID exists in the dead letter sorted set (ojs:dead)
--   - Job hash exists with "queue" and "priority" fields
--
-- Post-conditions:
--   - Job state = "available", attempt reset to 0, enqueued_at updated
--   - Error, error_history, completed_at, retry_delay_ms fields cleared
--   - Removed from dead letter ZSET
--   - Added to queue's available ZSET with priority-based score
--
-- Atomicity: DLQ removal + state reset + available queue insertion are
-- atomic. Prevents double-retry of the same dead letter job.
--
-- ARGV[1] = jobID
-- ARGV[2] = enqueued_at
-- ARGV[3] = now_ms (for available queue score)
-- Returns: {status}
--   status 0 = success
--   status 1 = not found in dead letter queue

local job_id = ARGV[1]
local enqueued_at = ARGV[2]
local now_ms = tonumber(ARGV[3])

local prefix = "ojs:"
local job_key = prefix .. "job:" .. job_id
local dead_key = prefix .. "dead"

local function key_type(key)
    return redis.call("TYPE", key).ok
end

local dead_type = key_type(dead_key)
if dead_type ~= "none" and dead_type ~= "zset" then
    return redis.error_reply("dead-letter retry key must be a sorted set")
end
local job_type = key_type(job_key)
if job_type == "none" then
    return {1}
end
if job_type ~= "hash" then
    return redis.error_reply("dead-letter retry job key must be a hash")
end
if now_ms == nil then
    return redis.error_reply("dead-letter retry now_ms must be numeric")
end
local score = redis.call("ZSCORE", dead_key, job_id)
if not score or score == false then
    return {1}
end

-- Get queue from job hash
local queue = redis.call("HGET", job_key, "queue")
if not queue or queue == false then
    return {1}
end
local available_key = prefix .. "queue:" .. queue .. ":available"
local available_type = key_type(available_key)
if available_type ~= "none" and available_type ~= "zset" then
    return redis.error_reply("dead-letter retry available key must be a sorted set")
end

-- Compute score for available queue
local priority_str = redis.call("HGET", job_key, "priority")
local priority = tonumber(priority_str) or 0
local available_score = (100 - priority) * 1e15 + now_ms

-- Remove from dead letter queue
redis.call("ZREM", dead_key, job_id)

-- Update job state
redis.call("HSET", job_key,
    "state", "available",
    "attempt", "0",
    "enqueued_at", enqueued_at)

-- Clear error-related fields and completion timestamp
redis.call("HDEL", job_key, "error", "error_history", "completed_at", "retry_delay_ms")

-- Add to available queue
redis.call("ZADD", available_key, available_score, job_id)

return {0}
