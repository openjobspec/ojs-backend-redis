-- nack_requeue.lua: Atomic requeue path
--
-- Requeues an active job back to the available queue without incrementing
-- the attempt counter. Used when a worker cannot process the job but the
-- failure is transient (e.g., resource contention, graceful shutdown).
-- Clears worker assignment and recomputes priority-based score.
--
-- State transition: active → available
--
-- Pre-conditions:
--   - Job hash exists with state = "active"
--   - Job is in queue's active set
--
-- Post-conditions:
--   - Job state = "available", started_at and worker_id cleared
--   - Removed from active set, visibility key deleted
--   - Added to available ZSET with priority-based score
--
-- Atomicity: State transition + active set removal + available set insertion
-- are atomic. No window for the job to be "lost" between sets.
--
-- Priority scoring: score = (100 - priority) * 1e15 + now_ms
-- Lower score = higher priority; ties broken by requeue time (FIFO).
--
-- ARGV[1] = jobID
-- ARGV[2] = enqueued_at
-- ARGV[3] = now_ms (for score computation)
-- Returns: {status, queue} or {status, current_state}
--   status 0 = success
--   status 1 = not found
--   status 2 = conflict (wrong state)

local job_id = ARGV[1]
local enqueued_at = ARGV[2]
local now_ms = tonumber(ARGV[3])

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
    return redis.error_reply("nack requeue job key must be a hash")
end
local state = redis.call("HGET", job_key, "state")
if state ~= "active" then
    return {2, state}
end

local queue = redis.call("HGET", job_key, "queue")
local active_key = prefix .. "queue:" .. queue .. ":active"
local visibility_key = prefix .. "visibility:" .. job_id
local available_key = prefix .. "queue:" .. queue .. ":available"
local active_type = key_type(active_key)
if active_type ~= "none" and active_type ~= "set" then
    return redis.error_reply("nack requeue active key must be a set")
end
local visibility_type = key_type(visibility_key)
if visibility_type ~= "none" and visibility_type ~= "string" then
    return redis.error_reply("nack requeue visibility key must be a string")
end
local available_type = key_type(available_key)
if available_type ~= "none" and available_type ~= "zset" then
    return redis.error_reply("nack requeue available key must be a sorted set")
end
if now_ms == nil then
    return redis.error_reply("nack requeue now_ms must be numeric")
end
local priority_str = redis.call("HGET", job_key, "priority")
local priority = tonumber(priority_str) or 0
local score = (100 - priority) * 1e15 + now_ms

-- Update job state
redis.call("HSET", job_key,
    "state", "available",
    "started_at", "",
    "worker_id", "",
    "enqueued_at", enqueued_at)

-- Remove from active, delete visibility
redis.call("SREM", active_key, job_id)
redis.call("DEL", visibility_key)

-- Add to available queue
redis.call("ZADD", available_key, score, job_id)

return {0, queue}
