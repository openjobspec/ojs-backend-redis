-- ack.lua: atomically complete an active job and persist workflow evidence.

local job_id = ARGV[1]
local completed_at = ARGV[2]
local result = ARGV[3]
local prefix = "ojs:"
local job_key = prefix .. "job:" .. job_id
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
    return redis.error_reply("ack job key must be a hash")
end
local state = redis.call("HGET", job_key, "state") or ""
local workflow_id = redis.call("HGET", job_key, "workflow_id") or ""
if state ~= "active" then
    return {2, state, workflow_id}
end
local queue = redis.call("HGET", job_key, "queue") or ""
if queue == "" then
    return redis.error_reply("ack job queue is missing")
end
local active_key = prefix .. "queue:" .. queue .. ":active"
local completed_key = prefix .. "queue:" .. queue .. ":completed"
local active_type = key_type(active_key)
if active_type ~= "none" and active_type ~= "set" then
    return redis.error_reply("ack active key must be a set")
end
local visibility_type = key_type(visibility_key)
if visibility_type ~= "none" and visibility_type ~= "string" then
    return redis.error_reply("ack visibility key must be a string")
end
local completed_type = key_type(completed_key)
if completed_type ~= "none" and completed_type ~= "string" then
    return redis.error_reply("ack completed counter must be a string")
end
if completed_type == "string" then
    local completed_value = redis.call("GET", completed_key)
    if completed_value ~= false and string.match(completed_value, "^%-?%d+$") == nil then
        return redis.error_reply("ack completed counter must be an integer")
    end
end
local outcomes_type = key_type(pending_outcomes_key)
if outcomes_type ~= "none" and outcomes_type ~= "hash" then
    return redis.error_reply("workflow pending-outcomes key must be a hash")
end

redis.call("HSET", job_key, "state", "completed", "completed_at", completed_at)
if result ~= "" then
    redis.call("HSET", job_key, "result", result)
end
redis.call("HDEL", job_key, "error")
redis.call("SREM", active_key, job_id)
redis.call("DEL", visibility_key)
redis.call("INCR", completed_key)
if workflow_id ~= "" then
    redis.call("HSET", pending_outcomes_key, job_id, "completed")
end
return {0, queue, workflow_id}
