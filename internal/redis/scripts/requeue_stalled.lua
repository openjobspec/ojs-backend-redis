-- requeue_stalled.lua: atomically recover one expired active lease.
--
-- A timeout is a failed execution attempt. The job is requeued while attempts
-- remain, or discarded/dead-lettered once max_attempts is exhausted.

local job_id = ARGV[1]
local queue = ARGV[2]
local now_formatted = ARGV[3]
local now_ms = tonumber(ARGV[4])

local prefix = "ojs:"
local job_key = prefix .. "job:" .. job_id
local visibility_key = prefix .. "visibility:" .. job_id
local active_key = prefix .. "queue:" .. queue .. ":active"
local available_key = prefix .. "queue:" .. queue .. ":available"
local dead_key = prefix .. "dead"
local pending_outcomes_key = prefix .. "workflows:pending-outcomes"

local function key_type(key)
    return redis.call("TYPE", key).ok
end

local visibility_type = key_type(visibility_key)
if visibility_type == "none" then
    return {1}
end
if visibility_type ~= "string" then
    return redis.error_reply("visibility recovery lease key must be a string")
end
local job_type = key_type(job_key)
if job_type == "none" then
    return {2}
end
if job_type ~= "hash" then
    return redis.error_reply("visibility recovery job key must be a hash")
end
local active_type = key_type(active_key)
if active_type ~= "none" and active_type ~= "set" then
    return redis.error_reply("visibility recovery active key must be a set")
end
local available_type = key_type(available_key)
if available_type ~= "none" and available_type ~= "zset" then
    return redis.error_reply("visibility recovery available key must be a sorted set")
end
local dead_type = key_type(dead_key)
if dead_type ~= "none" and dead_type ~= "zset" then
    return redis.error_reply("visibility recovery dead-letter key must be a sorted set")
end
local outcomes_type = key_type(pending_outcomes_key)
if outcomes_type ~= "none" and outcomes_type ~= "hash" then
    return redis.error_reply("workflow pending-outcomes key must be a hash")
end
if now_ms == nil then
    return redis.error_reply("visibility recovery now_ms must be numeric")
end

local deadline_ms = tonumber(redis.call("GET", visibility_key))
if deadline_ms == nil or now_ms <= deadline_ms then
    return {1}
end
local state = redis.call("HGET", job_key, "state") or ""
if state ~= "active" then
    return {2, state}
end
local stored_queue = redis.call("HGET", job_key, "queue") or ""
if stored_queue ~= queue then
    return redis.error_reply("visibility recovery queue does not match job")
end

local attempt = tonumber(redis.call("HGET", job_key, "attempt") or "0") or 0
local max_attempts = tonumber(redis.call("HGET", job_key, "max_attempts") or "3") or 3
local timeout_error = {
    code = "visibility_timeout",
    type = "visibility_timeout",
    message = "Job visibility timeout expired before acknowledgment.",
    retryable = true,
    attempt = attempt,
    occurred_at = now_formatted,
}
local error_json = cjson.encode(timeout_error)
local history = {}
local history_json = redis.call("HGET", job_key, "error_history") or ""
if history_json ~= "" then
    local ok, decoded = pcall(cjson.decode, history_json)
    if not ok or type(decoded) ~= "table" then
        return redis.error_reply("visibility recovery error history is invalid JSON")
    end
    history = decoded
end
history[#history + 1] = timeout_error
local new_history_json = cjson.encode(history)

local retry_policy = {}
local retry_json = redis.call("HGET", job_key, "retry") or ""
if retry_json ~= "" then
    local ok, decoded = pcall(cjson.decode, retry_json)
    if not ok or type(decoded) ~= "table" then
        return redis.error_reply("visibility recovery retry policy is invalid JSON")
    end
    retry_policy = decoded
end
local on_exhaustion = retry_policy["on_exhaustion"] or "discard"
local exhausted = max_attempts > 0 and attempt >= max_attempts

redis.call("SREM", active_key, job_id)
redis.call("DEL", visibility_key)
if exhausted then
    redis.call("HSET", job_key,
        "state", "discarded",
        "completed_at", now_formatted,
        "error", error_json,
        "error_history", new_history_json)
    if on_exhaustion == "dead_letter" then
        redis.call("ZADD", dead_key, now_ms, job_id)
    end
    local workflow_id = redis.call("HGET", job_key, "workflow_id") or ""
    if workflow_id ~= "" then
        redis.call("HSET", pending_outcomes_key, job_id, "discarded")
    end
    return {0, "discarded", tostring(attempt), workflow_id}
end

local priority = tonumber(redis.call("HGET", job_key, "priority") or "0") or 0
local score = (100 - priority) * 1e15 + now_ms
redis.call("HSET", job_key,
    "state", "available",
    "started_at", "",
    "worker_id", "",
    "enqueued_at", now_formatted,
    "error", error_json,
    "error_history", new_history_json)
redis.call("ZADD", available_key, score, job_id)
return {0, "requeued", tostring(attempt), ""}
