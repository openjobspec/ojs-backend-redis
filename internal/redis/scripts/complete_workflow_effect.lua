-- complete_workflow_effect.lua: acknowledge one durably dispatched effect.
--
-- ARGV[1] = workflow ID
-- ARGV[2] = effect field
-- ARGV[3] = stable effect job ID
-- ARGV[4] = "1" when the job belongs in the workflow :jobs list

local workflow_id = ARGV[1]
local effect = ARGV[2]
local job_id = ARGV[3]
local track_job = ARGV[4] == "1"

local prefix = "ojs:"
local workflow_key = prefix .. "workflow:" .. workflow_id
local effects_key = workflow_key .. ":effects"
local jobs_key = workflow_key .. ":jobs"
local pending_key = prefix .. "workflows:pending-effects"

local function key_type(key)
    return redis.call("TYPE", key).ok
end

local effects_type = key_type(effects_key)
if effects_type == "none" then
    return {0, "gone"}
end
if effects_type ~= "hash" then
    return redis.error_reply("workflow effects key must be a hash")
end
local pending_type = key_type(pending_key)
if pending_type ~= "none" and pending_type ~= "set" then
    return redis.error_reply("workflow pending-effects key must be a set")
end
local jobs_type = key_type(jobs_key)
if jobs_type ~= "none" and jobs_type ~= "list" then
    return redis.error_reply("workflow jobs key must be a list")
end

if (redis.call("HGET", effects_key, effect) or "") ~= job_id then
    return {0, "changed"}
end
redis.call("HDEL", effects_key, effect)
if track_job and redis.call("LPOS", jobs_key, job_id) == false then
    redis.call("RPUSH", jobs_key, job_id)
end
if redis.call("HLEN", effects_key) == 0 then
    redis.call("SREM", pending_key, workflow_id)
end
return {0, "completed"}
