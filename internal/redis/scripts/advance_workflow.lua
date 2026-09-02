-- advance_workflow.lua: exactly-once workflow accounting with durable effects.
--
-- ARGV[1]  = workflow ID
-- ARGV[2]  = completed/cancelled/discarded job ID
-- ARGV[3]  = failed flag ("1" or "0")
-- ARGV[4]  = workflow step index
-- ARGV[5]  = result JSON (optional)
-- ARGV[6]  = completed_at
-- ARGV[7]  = preassigned next-chain job ID
-- ARGV[8]  = preassigned on_complete callback job ID
-- ARGV[9]  = preassigned on_success callback job ID
-- ARGV[10] = preassigned on_failure callback job ID

-- Backward-compatible direct-script contract retained for existing callers:
-- ARGV = workflow_id, failed_flag, step_index, result, completed_at.
if #ARGV == 5 then
    local workflow_id = ARGV[1]
    local is_failed = ARGV[2] == "1"
    local step_index = ARGV[3]
    local result = ARGV[4]
    local completed_at = ARGV[5]
    local workflow_key = "ojs:workflow:" .. workflow_id
    local results_key = workflow_key .. ":results"

    local workflow_type = redis.call("TYPE", workflow_key).ok
    if workflow_type == "none" then
        return {1}
    end
    if workflow_type ~= "hash" then
        return redis.error_reply("workflow key must be a hash")
    end
    local results_type = redis.call("TYPE", results_key).ok
    if results_type ~= "none" and results_type ~= "hash" then
        return redis.error_reply("workflow results key must be a hash")
    end

    local state = redis.call("HGET", workflow_key, "state") or ""
    if state ~= "running" then
        return {0, "in_progress"}
    end
    local workflow_kind = redis.call("HGET", workflow_key, "type") or ""
    local total = tonumber(redis.call("HGET", workflow_key, "total") or "0") or 0
    local completed = tonumber(redis.call("HGET", workflow_key, "completed") or "0") or 0
    local failed = tonumber(redis.call("HGET", workflow_key, "failed") or "0") or 0
    if total <= 0 then
        return redis.error_reply("workflow total must be positive")
    end

    if result ~= "" then
        redis.call("HSET", results_key, step_index, result)
    end
    if is_failed then
        failed = failed + 1
        redis.call("HSET", workflow_key, "failed", tostring(failed))
    else
        completed = completed + 1
        redis.call("HSET", workflow_key, "completed", tostring(completed))
    end
    local finished = completed + failed

    if workflow_kind == "chain" then
        if is_failed then
            redis.call("HSET", workflow_key, "state", "failed", "completed_at", completed_at)
            return {0, "chain_failed"}
        end
        if finished >= total then
            redis.call("HSET", workflow_key, "state", "completed", "completed_at", completed_at)
            return {0, "completed"}
        end
        return {0, "chain_next", tostring((tonumber(step_index) or 0) + 1)}
    end

    if finished >= total then
        local final_state = "completed"
        if failed > 0 then
            final_state = "failed"
        end
        redis.call("HSET", workflow_key, "state", final_state, "completed_at", completed_at)
        if workflow_kind == "batch" then
            return {0, "batch_" .. final_state, tostring(failed)}
        end
        return {0, final_state}
    end
    return {0, "in_progress"}
end

local workflow_id = ARGV[1]
local job_id = ARGV[2]
local is_failed = ARGV[3] == "1"
local step_index = ARGV[4]
local result = ARGV[5]
local completed_at = ARGV[6]

local prefix = "ojs:"
local workflow_key = prefix .. "workflow:" .. workflow_id
local applied_key = workflow_key .. ":applied"
local results_key = workflow_key .. ":results"
local effects_key = workflow_key .. ":effects"
local pending_key = prefix .. "workflows:pending-effects"

local function key_type(key)
    return redis.call("TYPE", key).ok
end

local workflow_type = key_type(workflow_key)
if workflow_type == "none" then
    return {1}
end
if workflow_type ~= "hash" then
    return redis.error_reply("workflow key must be a hash")
end
local applied_type = key_type(applied_key)
if applied_type ~= "none" and applied_type ~= "set" then
    return redis.error_reply("workflow applied key must be a set")
end
local results_type = key_type(results_key)
if results_type ~= "none" and results_type ~= "hash" then
    return redis.error_reply("workflow results key must be a hash")
end
local effects_type = key_type(effects_key)
if effects_type ~= "none" and effects_type ~= "hash" then
    return redis.error_reply("workflow effects key must be a hash")
end
local pending_type = key_type(pending_key)
if pending_type ~= "none" and pending_type ~= "set" then
    return redis.error_reply("workflow pending-effects key must be a set")
end

if redis.call("SISMEMBER", applied_key, job_id) == 1 then
    if redis.call("HLEN", effects_key) > 0 then
        return {0, "pending"}
    end
    return {0, "already_applied"}
end

local state = redis.call("HGET", workflow_key, "state") or ""
if state ~= "running" then
    return {0, "not_running"}
end

local workflow_kind = redis.call("HGET", workflow_key, "type") or ""
local total = tonumber(redis.call("HGET", workflow_key, "total") or "0") or 0
local completed = tonumber(redis.call("HGET", workflow_key, "completed") or "0") or 0
local failed = tonumber(redis.call("HGET", workflow_key, "failed") or "0") or 0
if total <= 0 then
    return redis.error_reply("workflow total must be positive")
end
local callbacks = nil
local callbacks_json = redis.call("HGET", workflow_key, "callbacks") or ""
if callbacks_json ~= "" then
    local ok, decoded = pcall(cjson.decode, callbacks_json)
    if not ok or type(decoded) ~= "table" then
        return redis.error_reply("workflow callbacks are invalid JSON")
    end
    callbacks = decoded
end

redis.call("SADD", applied_key, job_id)
if result ~= "" then
    redis.call("HSET", results_key, step_index, result)
end
if is_failed then
    failed = failed + 1
    redis.call("HSET", workflow_key, "failed", tostring(failed))
else
    completed = completed + 1
    redis.call("HSET", workflow_key, "completed", tostring(completed))
end

local action = "in_progress"
local effects_added = 0
local finished = completed + failed

if workflow_kind == "chain" then
    if is_failed then
        redis.call("HSET", workflow_key, "state", "failed", "completed_at", completed_at)
        action = "chain_failed"
    elseif finished >= total then
        redis.call("HSET", workflow_key, "state", "completed", "completed_at", completed_at)
        action = "completed"
    else
        local next_index = tostring((tonumber(step_index) or 0) + 1)
        redis.call("HSET", effects_key, "chain:" .. next_index, ARGV[7])
        redis.call("SADD", pending_key, workflow_id)
        effects_added = effects_added + 1
        action = "chain_next"
    end
elseif finished >= total then
    local final_state = "completed"
    if failed > 0 then
        final_state = "failed"
    end
    redis.call("HSET", workflow_key, "state", final_state, "completed_at", completed_at)
    action = final_state

    if workflow_kind == "batch" then
        if callbacks ~= nil then
            if callbacks["on_complete"] ~= nil then
                redis.call("HSET", effects_key, "callback:on_complete", ARGV[8])
                effects_added = effects_added + 1
            end
            if final_state == "completed" and callbacks["on_success"] ~= nil then
                redis.call("HSET", effects_key, "callback:on_success", ARGV[9])
                effects_added = effects_added + 1
            end
            if final_state == "failed" and callbacks["on_failure"] ~= nil then
                redis.call("HSET", effects_key, "callback:on_failure", ARGV[10])
                effects_added = effects_added + 1
            end
            if effects_added > 0 then
                redis.call("SADD", pending_key, workflow_id)
            end
        end
        action = "batch_" .. final_state
    end
end

return {0, action, tostring(effects_added)}
