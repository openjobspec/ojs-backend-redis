-- unique_check.lua: Atomic unique job dedup
--
-- Enforces job uniqueness by fingerprint. Before a new job is enqueued,
-- this script checks if an existing job with the same fingerprint is in a
-- "relevant" state. The relevance check and conflict resolution happen
-- atomically to prevent race conditions where two identical jobs could
-- both pass the uniqueness check.
--
-- Unique key: ojs:unique:<fingerprint> → job_id (with TTL)
-- The TTL controls how long the uniqueness constraint is enforced.
--
-- Conflict resolution policies:
--   reject:  Return error, don't enqueue (caller returns 409 Conflict)
--   ignore:  Silently return existing job ID (idempotent enqueue)
--   replace: Update unique key to new job, caller cancels existing job
--
-- State relevance:
--   Default: any non-terminal state (not completed/discarded/cancelled)
--   Custom:  caller provides JSON array of states to check against
--
-- Pre-conditions:
--   - Fingerprint is a deterministic hash of job type + args + queue
--
-- Post-conditions (proceed):
--   - Unique key set with TTL, new job can be enqueued
-- Post-conditions (reject/ignore):
--   - No changes to unique key, existing job returned
-- Post-conditions (replace):
--   - Unique key updated to new job ID, existing job ID returned for cancellation
--
-- Atomicity: GET + state check + SET are atomic. Two concurrent enqueues
-- with the same fingerprint cannot both get "proceed" — one will always
-- see the other's unique key.
--
-- ARGV[1] = fingerprint
-- ARGV[2] = new_job_id
-- ARGV[3] = ttl_seconds
-- ARGV[4] = conflict_policy ("reject", "ignore", "replace")
-- ARGV[5] = states_json (JSON array of states, empty string for default behavior)
-- Returns: {status, action, [existing_job_id, [fingerprint]]}
--   status 0 = success
--   action values:
--     "proceed" = no conflict, unique key set for the new job
--     "reject"  = duplicate exists, reject new job (extra: existing_id, fingerprint)
--     "ignore"  = duplicate exists, return existing job (extra: existing_id)
--     "replace" = duplicate exists, cancel existing and proceed (extra: existing_id)

local fingerprint = ARGV[1]
local new_job_id = ARGV[2]
local ttl_seconds = tonumber(ARGV[3])
local conflict_policy = ARGV[4]
local states_json = ARGV[5]

local prefix = "ojs:"
local unique_key = prefix .. "unique:" .. fingerprint

local function key_type(key)
    return redis.call("TYPE", key).ok
end

local unique_type = key_type(unique_key)
if unique_type ~= "none" and unique_type ~= "string" then
    return redis.error_reply("unique key must be a string")
end
if ttl_seconds == nil then
    return redis.error_reply("unique TTL must be numeric")
end

local function set_claim()
    if ttl_seconds > 0 then
        redis.call("SET", unique_key, new_job_id, "EX", ttl_seconds)
    else
        redis.call("SET", unique_key, new_job_id)
    end
end

-- Check for existing unique job
local existing_id = redis.call("GET", unique_key)
if not existing_id or existing_id == false then
    -- No existing job, set unique key and proceed
    set_claim()
    return {0, "proceed"}
end

-- Check existing job's state
local existing_job_key = prefix .. "job:" .. existing_id
local existing_job_type = key_type(existing_job_key)
if existing_job_type ~= "none" and existing_job_type ~= "hash" then
    return redis.error_reply("unique predecessor job key must be a hash")
end
local existing_state = false
if existing_job_type == "hash" then
    existing_state = redis.call("HGET", existing_job_key, "state")
end
if not existing_state or existing_state == false then
    -- Existing job no longer exists, set unique key and proceed
    set_claim()
    return {0, "proceed"}
end

-- Check if the existing job's state is relevant
local is_relevant = false
if states_json ~= "" then
    local ok, states = pcall(cjson.decode, states_json)
    if not ok or type(states) ~= "table" then
        return redis.error_reply("unique states must be valid JSON")
    end
    for _, state in ipairs(states) do
        if state == existing_state then
            is_relevant = true
            break
        end
    end
else
    -- Default: any non-terminal state is relevant
    if existing_state ~= "completed" and existing_state ~= "discarded" and existing_state ~= "cancelled" then
        is_relevant = true
    end
end

if not is_relevant then
    -- Existing job is not in a relevant state, set unique key and proceed
    set_claim()
    return {0, "proceed"}
end

-- Conflict detected
if conflict_policy == "reject" then
    return {0, "reject", existing_id, fingerprint}
elseif conflict_policy == "ignore" then
    return {0, "ignore", existing_id}
elseif conflict_policy == "replace" then
    -- Set the unique key to the new job ID (actual cancel stays in Go)
    set_claim()
    return {0, "replace", existing_id}
end

-- Unknown policy, default to reject
return {0, "reject", existing_id, fingerprint}
