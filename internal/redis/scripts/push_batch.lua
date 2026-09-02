-- push_batch.lua: all-or-nothing job creation, indexing, and unique claims.
--
-- ARGV[1] is a JSON object with a "jobs" array. Every key touched by every
-- item is type-checked before the first mutation. Unique reject/ignore/replace
-- decisions are also completed during the read-only planning phase.

local request = cjson.decode(ARGV[1])
local jobs = request["jobs"] or {}
local prefix = "ojs:"

local function key_type(key)
    return redis.call("TYPE", key).ok
end

local function require_type(key, expected, label)
    local actual = key_type(key)
    if actual ~= "none" and actual ~= expected then
        return redis.error_reply(label .. " must be a " .. expected)
    end
end

local function state_relevant(state, states)
    if state == nil or state == false or state == "" then
        return false
    end
    if states ~= nil and #states > 0 then
        for _, candidate in ipairs(states) do
            if candidate == state then
                return true
            end
        end
        return false
    end
    return state ~= "completed" and state ~= "cancelled" and state ~= "discarded"
end

local plans = {}
local virtual_claims = {}
local virtual_states = {}
local seen_job_ids = {}
local pending_outcomes_key = prefix .. "workflows:pending-outcomes"
local pending_outcomes_type = key_type(pending_outcomes_key)
if pending_outcomes_type ~= "none" and pending_outcomes_type ~= "hash" then
    return redis.error_reply("workflow pending-outcomes key must be a hash")
end

-- Phase 1: validate new-job destinations and plan every unique decision.
for index, item in ipairs(jobs) do
    local job_id = item["id"] or ""
    local queue = item["queue"] or ""
    local state = item["state"] or ""
    local score = tonumber(item["score"])
    if job_id == "" or queue == "" or score == nil then
        return redis.error_reply("batch enqueue arguments are invalid")
    end
    if seen_job_ids[job_id] then
        return {2, "duplicate_id", tostring(index), job_id}
    end
    seen_job_ids[job_id] = true

    local new_job_key = prefix .. "job:" .. job_id
    if key_type(new_job_key) ~= "none" then
        return {2, "duplicate_id", tostring(index), job_id}
    end

    local destination_key = prefix .. "queue:" .. queue .. ":available"
    if state == "scheduled" then
        destination_key = prefix .. "scheduled"
    end
    local destination_type = key_type(destination_key)
    if destination_type ~= "none" and destination_type ~= "zset" then
        return redis.error_reply("batch enqueue destination key must be a zset")
    end
    local queues_type = key_type(prefix .. "queues")
    if queues_type ~= "none" and queues_type ~= "set" then
        return redis.error_reply("batch enqueue queues key must be a set")
    end
    if item["rate_limit"] ~= nil and tonumber(item["rate_limit"]) > 0 then
        local rate_type = key_type(prefix .. "queue:" .. queue .. ":ratelimit")
        if rate_type ~= "none" and rate_type ~= "string" then
            return redis.error_reply("batch enqueue rate-limit key must be a string")
        end
    end
    local parent_id = item["parent_id"] or ""
    if parent_id ~= "" then
        local children_type = key_type(prefix .. "children:" .. parent_id)
        if children_type ~= "none" and children_type ~= "set" then
            return redis.error_reply("batch enqueue children key must be a set")
        end
    end

    local plan = {
        action = "create",
        id = job_id,
        destination = destination_key,
        score = score,
        replaced = "",
    }
    local unique = item["unique"]
    if unique ~= nil then
        local fingerprint = unique["fingerprint"] or ""
        local unique_key = prefix .. "unique:" .. fingerprint
        local unique_type = key_type(unique_key)
        if unique_type ~= "none" and unique_type ~= "string" then
            return redis.error_reply("unique claim key must be a string")
        end

        local actual_id = virtual_claims[fingerprint]
        if actual_id == nil then
            actual_id = redis.call("GET", unique_key) or ""
        end

        local conflict = unique["conflict"] or "reject"
        if (conflict == "replace" or conflict == "replace_except_schedule") and
           actual_id ~= (unique["expected_id"] or "") then
            return {2, "replace_race", tostring(index), actual_id, fingerprint}
        end

        local existing_state = ""
        local existing_is_virtual = false
        if actual_id ~= "" then
            if virtual_states[actual_id] ~= nil then
                existing_state = virtual_states[actual_id]
                existing_is_virtual = true
            else
                local existing_job_key = prefix .. "job:" .. actual_id
                local existing_job_type = key_type(existing_job_key)
                if existing_job_type ~= "none" and existing_job_type ~= "hash" then
                    return redis.error_reply("unique predecessor job key must be a hash")
                end
                if existing_job_type == "hash" then
                    existing_state = redis.call("HGET", existing_job_key, "state") or ""
                end
            end
        end

        if actual_id ~= "" and state_relevant(existing_state, unique["states"]) then
            if conflict == "reject" then
                return {2, "reject", tostring(index), actual_id, fingerprint}
            elseif conflict == "ignore" then
                plan.action = "ignore"
                plan.id = actual_id
            elseif conflict == "replace" or conflict == "replace_except_schedule" then
                if existing_is_virtual then
                    return {2, "replace_race", tostring(index), actual_id, fingerprint}
                end
                if existing_state ~= "available" and existing_state ~= "scheduled" and
                   existing_state ~= "retryable" and existing_state ~= "pending" then
                    return {2, "replace_ineligible", tostring(index), actual_id, fingerprint, existing_state}
                end
                local replace_lock = unique_key .. ":replace-lock"
                local replace_lock_type = key_type(replace_lock)
                if replace_lock_type ~= "none" and replace_lock_type ~= "string" then
                    return redis.error_reply("unique replacement lock must be a string")
                end
                if replace_lock_type == "string" then
                    return {2, "replace_race", tostring(index), actual_id, fingerprint}
                end

                local old_job_key = prefix .. "job:" .. actual_id
                local old_queue = redis.call("HGET", old_job_key, "queue") or ""
                if old_queue == "" then
                    return redis.error_reply("unique predecessor queue is missing")
                end
                local old_available = prefix .. "queue:" .. old_queue .. ":available"
                local old_active = prefix .. "queue:" .. old_queue .. ":active"
                local old_visibility = prefix .. "visibility:" .. actual_id
                local old_available_type = key_type(old_available)
                if old_available_type ~= "none" and old_available_type ~= "zset" then
                    return redis.error_reply("unique predecessor available key must be a zset")
                end
                local old_active_type = key_type(old_active)
                if old_active_type ~= "none" and old_active_type ~= "set" then
                    return redis.error_reply("unique predecessor active key must be a set")
                end
                local old_visibility_type = key_type(old_visibility)
                if old_visibility_type ~= "none" and old_visibility_type ~= "string" then
                    return redis.error_reply("unique predecessor visibility key must be a string")
                end
                local scheduled_type = key_type(prefix .. "scheduled")
                if scheduled_type ~= "none" and scheduled_type ~= "zset" then
                    return redis.error_reply("scheduled key must be a zset")
                end
                local retry_type = key_type(prefix .. "retry")
                if retry_type ~= "none" and retry_type ~= "zset" then
                    return redis.error_reply("retry key must be a zset")
                end

                plan.replaced = actual_id
                plan.old_queue = old_queue
                plan.replace_lock = replace_lock
                if conflict == "replace_except_schedule" and existing_state == "scheduled" then
                    local old_score = redis.call("ZSCORE", prefix .. "scheduled", actual_id)
                    local old_scheduled_at = redis.call("HGET", old_job_key, "scheduled_at") or ""
                    if old_score ~= false then
                        plan.destination = prefix .. "scheduled"
                        plan.score = tonumber(old_score)
                        item["state"] = "scheduled"
                        item["hash"]["state"] = "scheduled"
                        item["hash"]["scheduled_at"] = old_scheduled_at
                    end
                end
            else
                return redis.error_reply("unknown unique conflict policy")
            end
        end

        if plan.action == "create" then
            virtual_claims[fingerprint] = job_id
            virtual_states[job_id] = item["state"]
        end
    else
        virtual_states[job_id] = state
    end
    plans[index] = plan
end

-- A replace-except-schedule plan may have redirected a replacement to the
-- global scheduled set; validate those final destinations before mutation.
for _, plan in ipairs(plans) do
    if plan.action == "create" then
        local destination_type = key_type(plan.destination)
        if destination_type ~= "none" and destination_type ~= "zset" then
            return redis.error_reply("batch enqueue final destination key must be a zset")
        end
    end
end

-- Scripts execute serially in Redis. Once every lock is observed free, taking
-- all planned locks here is race-free and still occurs before any job/index
-- mutation. The short lease groups one concurrent replacement burst without
-- changing the persistent unique-key format.
for _, plan in ipairs(plans) do
    if plan.replace_lock ~= nil then
        redis.call("SET", plan.replace_lock, plan.replaced, "PX", 250)
    end
end

-- Phase 2: every decision and key type is known safe; commit all mutations.
local results = {}
for index, item in ipairs(jobs) do
    local plan = plans[index]
    if plan.action == "create" then
        if plan.replaced ~= "" then
            local old_job_key = prefix .. "job:" .. plan.replaced
            redis.call("HSET", old_job_key,
                "state", "cancelled",
                "cancelled_at", item["cancelled_at"])
            redis.call("ZREM", prefix .. "queue:" .. plan.old_queue .. ":available", plan.replaced)
            redis.call("SREM", prefix .. "queue:" .. plan.old_queue .. ":active", plan.replaced)
            redis.call("ZREM", prefix .. "scheduled", plan.replaced)
            redis.call("ZREM", prefix .. "retry", plan.replaced)
            redis.call("DEL", prefix .. "visibility:" .. plan.replaced)
            local workflow_id = redis.call("HGET", old_job_key, "workflow_id") or ""
            if workflow_id ~= "" then
                redis.call("HSET", pending_outcomes_key, plan.replaced, "cancelled")
            end
        end

        local fields = {}
        for field, value in pairs(item["hash"]) do
            fields[#fields + 1] = field
            fields[#fields + 1] = tostring(value)
        end
        if #fields > 0 then
            redis.call("HSET", prefix .. "job:" .. item["id"], unpack(fields))
        end
        redis.call("ZADD", plan.destination, plan.score, item["id"])
        redis.call("SADD", prefix .. "queues", item["queue"])
        if item["rate_limit"] ~= nil and tonumber(item["rate_limit"]) > 0 then
            redis.call("SET", prefix .. "queue:" .. item["queue"] .. ":ratelimit", tostring(item["rate_limit"]))
        end
        local parent_id = item["parent_id"] or ""
        if parent_id ~= "" then
            redis.call("SADD", prefix .. "children:" .. parent_id, item["id"])
        end

        local unique = item["unique"]
        if unique ~= nil then
            local unique_key = prefix .. "unique:" .. unique["fingerprint"]
            local ttl_ms = tonumber(unique["ttl_ms"]) or 0
            if ttl_ms > 0 then
                redis.call("SET", unique_key, item["id"], "PX", ttl_ms)
            else
                redis.call("SET", unique_key, item["id"])
            end
        end
    end
    results[#results + 1] = {plan.action, plan.id, plan.replaced}
end

local response = {0}
for _, result in ipairs(results) do
    response[#response + 1] = result
end
return response
