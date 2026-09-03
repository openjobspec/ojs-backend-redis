-- fetch.lua: atomically claim the highest-priority available job.
--
-- A successful available -> active transition increments attempt. Every key
-- needed for that candidate is type-checked before the first candidate
-- mutation, so WRONGTYPE cannot pop and lose the job.

local queue = ARGV[1]
local now_formatted = ARGV[2]
local worker_id = ARGV[3]
local now_ms = tonumber(ARGV[4])
local requested_visibility_ms = tonumber(ARGV[5])
local default_visibility_ms = tonumber(ARGV[6])

local prefix = "ojs:"
local available_key = prefix .. "queue:" .. queue .. ":available"
local active_key = prefix .. "queue:" .. queue .. ":active"

local function key_type(key)
    return redis.call("TYPE", key).ok
end

local available_type = key_type(available_key)
if available_type ~= "none" and available_type ~= "zset" then
    return redis.error_reply("fetch available key must be a sorted set")
end
local active_type = key_type(active_key)
if active_type ~= "none" and active_type ~= "set" then
    return redis.error_reply("fetch active key must be a set")
end
if now_ms == nil or requested_visibility_ms == nil or default_visibility_ms == nil then
    return redis.error_reply("fetch timing arguments must be numeric")
end

while true do
    local ids = redis.call("ZRANGE", available_key, 0, 0)
    if #ids == 0 then
        return {1}
    end

    local job_id = ids[1]
    local job_key = prefix .. "job:" .. job_id
    local job_type = key_type(job_key)
    if job_type == "none" then
        redis.call("ZREM", available_key, job_id)
    elseif job_type ~= "hash" then
        return redis.error_reply("fetch job key must be a hash")
    else
        local state = redis.call("HGET", job_key, "state") or ""
        if state ~= "available" then
            redis.call("ZREM", available_key, job_id)
        else
            local visibility_key = prefix .. "visibility:" .. job_id
            local visibility_type = key_type(visibility_key)
            if visibility_type ~= "none" and visibility_type ~= "string" then
                return redis.error_reply("fetch visibility key must be a string")
            end

            local expires_at = redis.call("HGET", job_key, "expires_at") or ""
            if expires_at ~= "" and expires_at < now_formatted then
                redis.call("ZREM", available_key, job_id)
                redis.call("HSET", job_key,
                    "state", "discarded",
                    "completed_at", now_formatted)
                return {3, job_id}
            end

            local effective_visibility_ms = requested_visibility_ms
            if effective_visibility_ms <= 0 then
                effective_visibility_ms =
                    tonumber(redis.call("HGET", job_key, "visibility_timeout_ms") or "0") or 0
            end
            if effective_visibility_ms <= 0 then
                effective_visibility_ms = default_visibility_ms
            end
            if effective_visibility_ms <= 0 then
                return redis.error_reply("fetch visibility timeout must be positive")
            end

            local attempt = (tonumber(redis.call("HGET", job_key, "attempt") or "0") or 0) + 1
            redis.call("ZREM", available_key, job_id)
            redis.call("HSET", job_key,
                "state", "active",
                "started_at", now_formatted,
                "worker_id", worker_id,
                "attempt", tostring(attempt))
            redis.call("SADD", active_key, job_id)
            redis.call("SET", visibility_key, tostring(now_ms + effective_visibility_ms))
            return {0, job_id, tostring(attempt)}
        end
    end
end
