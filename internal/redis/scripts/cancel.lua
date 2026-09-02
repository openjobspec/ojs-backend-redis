-- cancel.lua: atomically cancel a job and persist workflow outcome evidence.

local job_id = ARGV[1]
local cancelled_at = ARGV[2]
local prefix = "ojs:"
local job_key = prefix .. "job:" .. job_id
local scheduled_key = prefix .. "scheduled"
local retry_key = prefix .. "retry"
local visibility_key = prefix .. "visibility:" .. job_id
local pending_outcomes_key = prefix .. "workflows:pending-outcomes"

local function key_type(key)
    return redis.call("TYPE", key).ok
end

local job_type = key_type(job_key)
if job_type == "none" then
    return {1}
end
if job_type ~= "hash" then
    return redis.error_reply("cancel job key must be a hash")
end

local state = redis.call("HGET", job_key, "state") or ""
local workflow_id = redis.call("HGET", job_key, "workflow_id") or ""
if state == "completed" or state == "discarded" or state == "cancelled" then
    return {2, state, workflow_id}
end
if state ~= "scheduled" and state ~= "available" and state ~= "pending" and
   state ~= "active" and state ~= "retryable" then
    return redis.error_reply("cancel job state is invalid")
end

local queue = redis.call("HGET", job_key, "queue") or ""
if queue == "" then
    return redis.error_reply("cancel job queue is missing")
end
local available_key = prefix .. "queue:" .. queue .. ":available"
local active_key = prefix .. "queue:" .. queue .. ":active"
local available_type = key_type(available_key)
if available_type ~= "none" and available_type ~= "zset" then
    return redis.error_reply("cancel available key must be a sorted set")
end
local active_type = key_type(active_key)
if active_type ~= "none" and active_type ~= "set" then
    return redis.error_reply("cancel active key must be a set")
end
local scheduled_type = key_type(scheduled_key)
if scheduled_type ~= "none" and scheduled_type ~= "zset" then
    return redis.error_reply("cancel scheduled key must be a sorted set")
end
local retry_type = key_type(retry_key)
if retry_type ~= "none" and retry_type ~= "zset" then
    return redis.error_reply("cancel retry key must be a sorted set")
end
local visibility_type = key_type(visibility_key)
if visibility_type ~= "none" and visibility_type ~= "string" then
    return redis.error_reply("cancel visibility key must be a string")
end
local outcomes_type = key_type(pending_outcomes_key)
if outcomes_type ~= "none" and outcomes_type ~= "hash" then
    return redis.error_reply("workflow pending-outcomes key must be a hash")
end

redis.call("HSET", job_key, "state", "cancelled", "cancelled_at", cancelled_at)
redis.call("ZREM", available_key, job_id)
redis.call("SREM", active_key, job_id)
redis.call("ZREM", scheduled_key, job_id)
redis.call("ZREM", retry_key, job_id)
redis.call("DEL", visibility_key)
if workflow_id ~= "" then
    redis.call("HSET", pending_outcomes_key, job_id, "cancelled")
end
return {0, queue, workflow_id}
