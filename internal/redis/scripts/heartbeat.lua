-- heartbeat.lua: atomically validate and extend one active job lease.
--
-- ARGV[1] = job ID
-- ARGV[2] = worker ID
-- ARGV[3] = requested extension ms (0 = job/default visibility)
-- ARGV[4] = default visibility ms
-- ARGV[5] = now ms
-- Returns {status, deadline_ms, effective_ms} or {status, current_state/worker}

local job_id = ARGV[1]
local worker_id = ARGV[2]
local requested_ms = tonumber(ARGV[3])
local default_ms = tonumber(ARGV[4])
local now_ms = tonumber(ARGV[5])

local prefix = "ojs:"
local job_key = prefix .. "job:" .. job_id
local visibility_key = prefix .. "visibility:" .. job_id

local function key_type(key)
    return redis.call("TYPE", key).ok
end

local job_type = key_type(job_key)
if job_type == "none" then
    return {1}
end
if job_type ~= "hash" then
    return redis.error_reply("heartbeat job key must be a hash")
end
local visibility_type = key_type(visibility_key)
if visibility_type ~= "none" and visibility_type ~= "string" then
    return redis.error_reply("heartbeat visibility key must be a string")
end
if requested_ms == nil or default_ms == nil or now_ms == nil then
    return redis.error_reply("heartbeat arguments must be numeric")
end

local state = redis.call("HGET", job_key, "state") or ""
if state ~= "active" then
    return {2, state}
end
local owner = redis.call("HGET", job_key, "worker_id") or ""
if owner ~= "" and owner ~= worker_id then
    return {2, owner}
end

local effective_ms = requested_ms
if effective_ms <= 0 then
    effective_ms = tonumber(redis.call("HGET", job_key, "visibility_timeout_ms") or "0") or 0
end
if effective_ms <= 0 then
    effective_ms = default_ms
end
if effective_ms <= 0 then
    return redis.error_reply("heartbeat extension must be positive")
end

local deadline_ms = now_ms + effective_ms
redis.call("SET", visibility_key, tostring(deadline_ms))
return {0, tostring(deadline_ms), tostring(effective_ms)}
