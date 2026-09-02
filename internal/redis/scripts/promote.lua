-- promote.lua: atomically promote due scheduled/retryable jobs.
--
-- The full due batch is validated before any source entry is removed, so a
-- wrong-type destination cannot leave an earlier job partially promoted.

local source_key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local now_formatted = ARGV[2]
local prefix = "ojs:"

local function key_type(key)
    return redis.call("TYPE", key).ok
end

local source_type = key_type(source_key)
if source_type ~= "none" and source_type ~= "zset" then
    return redis.error_reply("promotion source key must be a sorted set")
end
if now_ms == nil then
    return redis.error_reply("promotion now_ms must be numeric")
end

local expected_state = "scheduled"
if source_key == prefix .. "retry" then
    expected_state = "retryable"
end

local ids = redis.call("ZRANGEBYSCORE", source_key, "0", tostring(now_ms))
local plans = {}
for _, job_id in ipairs(ids) do
    local job_key = prefix .. "job:" .. job_id
    local job_type = key_type(job_key)
    if job_type == "none" then
        plans[#plans + 1] = {id = job_id, stale = true}
    elseif job_type ~= "hash" then
        return redis.error_reply("promotion job key must be a hash")
    else
        local state = redis.call("HGET", job_key, "state") or ""
        if state ~= expected_state then
            plans[#plans + 1] = {id = job_id, stale = true}
        else
            local queue = redis.call("HGET", job_key, "queue") or ""
            if queue == "" then
                return redis.error_reply("promotion job queue is missing")
            end
            local available_key = prefix .. "queue:" .. queue .. ":available"
            local available_type = key_type(available_key)
            if available_type ~= "none" and available_type ~= "zset" then
                return redis.error_reply("promotion available key must be a sorted set")
            end
            local priority = tonumber(redis.call("HGET", job_key, "priority") or "0") or 0
            plans[#plans + 1] = {
                id = job_id,
                job_key = job_key,
                available_key = available_key,
                score = (100 - priority) * 1e15 + now_ms,
            }
        end
    end
end

local count = 0
for _, plan in ipairs(plans) do
    redis.call("ZREM", source_key, plan.id)
    if not plan.stale then
        redis.call("HSET", plan.job_key,
            "state", "available",
            "enqueued_at", now_formatted)
        redis.call("ZADD", plan.available_key, plan.score, plan.id)
        count = count + 1
    end
end
return {0, count}
