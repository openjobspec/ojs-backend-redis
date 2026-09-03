package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	goredis "github.com/redis/go-redis/v9"

	ojsotel "github.com/openjobspec/ojs-go-backend-common/otel"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
)

type batchScriptRequest struct {
	Jobs []batchScriptJob `json:"jobs"`
}

type batchScriptJob struct {
	ID          string             `json:"id"`
	Queue       string             `json:"queue"`
	State       string             `json:"state"`
	Score       float64            `json:"score"`
	Hash        map[string]string  `json:"hash"`
	Unique      *batchScriptUnique `json:"unique,omitempty"`
	RateLimit   int                `json:"rate_limit,omitempty"`
	ParentID    string             `json:"parent_id,omitempty"`
	CancelledAt string             `json:"cancelled_at"`

	job *core.Job
}

type batchScriptUnique struct {
	Fingerprint string   `json:"fingerprint"`
	ExpectedID  string   `json:"expected_id,omitempty"`
	TTLMS       int64    `json:"ttl_ms"`
	Conflict    string   `json:"conflict"`
	States      []string `json:"states,omitempty"`
}

// Push enqueues a single job through the same atomic script used by PushBatch.
func (b *RedisBackend) Push(ctx context.Context, job *core.Job) (*core.Job, error) {
	if job == nil {
		return nil, core.NewInvalidRequestError("Job is required.", nil)
	}
	ctx, span := ojsotel.StartJobSpan(ctx, "push", job.ID, job.Type, job.Queue)
	defer span.End()

	now := time.Now()
	prepared, err := b.prepareBatchScriptJob(ctx, job, now)
	if err != nil {
		return nil, err
	}
	results, err := b.commitPreparedJobs(ctx, []batchScriptJob{prepared})
	if err != nil {
		return nil, err
	}
	return results[0], nil
}

func (b *RedisBackend) prepareBatchScriptJob(
	ctx context.Context,
	job *core.Job,
	now time.Time,
) (batchScriptJob, error) {
	score, err := initializeJobForEnqueue(job, now)
	if err != nil {
		return batchScriptJob{}, err
	}
	hash, err := scriptJobHash(job)
	if err != nil {
		return batchScriptJob{}, err
	}
	unique, err := b.prepareScriptUnique(ctx, job)
	if err != nil {
		return batchScriptJob{}, err
	}
	prepared := batchScriptJob{
		ID:          job.ID,
		Queue:       job.Queue,
		State:       job.State,
		Score:       score,
		Hash:        hash,
		Unique:      unique,
		ParentID:    job.ParentID,
		CancelledAt: core.FormatTime(now),
		job:         job,
	}
	if job.RateLimit != nil {
		prepared.RateLimit = job.RateLimit.MaxPerSecond
	}
	return prepared, nil
}

func initializeJobForEnqueue(job *core.Job, now time.Time) (float64, error) {
	if job.ID == "" {
		job.ID = core.NewUUIDv7()
	}
	if job.Queue == "" {
		job.Queue = "default"
	}
	job.CreatedAt = core.FormatTime(now)
	job.Attempt = 0
	job.EnqueuedAt = core.FormatTime(now)

	score := computeScore(job.Priority, now)
	job.State = core.StateAvailable
	if job.ScheduledAt != "" {
		scheduledTime, err := time.Parse(time.RFC3339, job.ScheduledAt)
		if err != nil {
			return 0, core.NewInvalidRequestError(
				fmt.Sprintf("Invalid scheduled_at timestamp %q.", job.ScheduledAt),
				map[string]any{"field": "options.scheduled_at"},
			)
		}
		if scheduledTime.After(now) {
			job.State = core.StateScheduled
			score = float64(scheduledTime.UnixMilli())
		}
	}
	return score, nil
}

func scriptJobHash(job *core.Job) (map[string]string, error) {
	hashValues, err := jobToHash(job)
	if err != nil {
		return nil, fmt.Errorf("serialize job: %w", err)
	}
	hash := make(map[string]string, len(hashValues))
	for field, value := range hashValues {
		hash[field] = fmt.Sprint(value)
	}
	return hash, nil
}

func (b *RedisBackend) prepareScriptUnique(
	ctx context.Context,
	job *core.Job,
) (*batchScriptUnique, error) {
	if job.Unique == nil {
		return nil, nil
	}
	if err := validateUniquePolicy(job); err != nil {
		return nil, err
	}
	fingerprint, err := canonicalFingerprint(job)
	if err != nil {
		return nil, err
	}
	conflict := job.Unique.OnConflict
	if conflict == "" {
		conflict = "reject"
	}
	ttlMs := int64(0)
	if job.Unique.Period != "" {
		period, _ := core.ParseISO8601Duration(job.Unique.Period)
		ttlMs = period.Milliseconds()
	}
	expectedID := ""
	if conflict == "replace" || conflict == "replace_except_schedule" {
		expectedID, err = b.client.Get(ctx, uniqueKey(fingerprint)).Result()
		if err == goredis.Nil {
			err = nil
			expectedID = ""
		}
		if err != nil {
			return nil, fmt.Errorf("read unique predecessor: %w", err)
		}
	}
	return &batchScriptUnique{
		Fingerprint: fingerprint,
		ExpectedID:  expectedID,
		TTLMS:       ttlMs,
		Conflict:    conflict,
		States:      append([]string(nil), job.Unique.States...),
	}, nil
}

// PushBatch prevalidates every item, then commits every job, index, and unique
// reservation in one Lua transaction.
func (b *RedisBackend) PushBatch(ctx context.Context, jobs []*core.Job) ([]*core.Job, error) {
	for index, job := range jobs {
		if job == nil {
			return nil, core.NewInvalidRequestError(
				fmt.Sprintf("Batch job at index %d is required.", index),
				map[string]any{"index": index},
			)
		}
		if err := core.ValidateEnqueueRequest(&core.EnqueueRequest{
			Type: job.Type,
			Args: job.Args,
		}); err != nil {
			return nil, err
		}
	}

	now := time.Now()
	prepared := make([]batchScriptJob, 0, len(jobs))
	for _, job := range jobs {
		item, err := b.prepareBatchScriptJob(ctx, job, now)
		if err != nil {
			return nil, err
		}
		prepared = append(prepared, item)
	}
	return b.commitPreparedJobs(ctx, prepared)
}

func (b *RedisBackend) commitPreparedJobs(
	ctx context.Context,
	prepared []batchScriptJob,
) ([]*core.Job, error) {
	if len(prepared) == 0 {
		return []*core.Job{}, nil
	}
	encoded, err := json.Marshal(batchScriptRequest{Jobs: prepared})
	if err != nil {
		return nil, fmt.Errorf("marshal batch enqueue: %w", err)
	}
	result, err := pushBatchScript.Run(ctx, b.client, nil, string(encoded)).Result()
	if err != nil {
		return nil, fmt.Errorf("atomic batch enqueue: %w", err)
	}
	statusCode, data := parseLuaResult(result)
	if statusCode == luaStatusConflict {
		return nil, batchConflictError(data)
	}
	if statusCode != luaStatusOK || len(data) != len(prepared) {
		return nil, fmt.Errorf("atomic batch enqueue: unexpected script result %v", result)
	}

	items, err := parseCommittedItems(data)
	if err != nil {
		return nil, err
	}
	results := make([]*core.Job, 0, len(prepared))
	for index, item := range items {
		preparedItem, ok := preparedJobAt(prepared, index)
		if !ok {
			return nil, fmt.Errorf("atomic batch enqueue: result index %d is out of range", index)
		}
		job, materializeErr := b.materializeCommittedJob(ctx, preparedItem, item)
		if materializeErr != nil {
			return nil, materializeErr
		}
		if item.replacedID != "" {
			if _, advanceErr := b.recoverWorkflowOutcome(ctx, item.replacedID); advanceErr != nil {
				slog.Error("unique replace: failed to advance predecessor workflow",
					"job_id", item.replacedID, "error", advanceErr)
			}
			if eventErr := b.RecordEvent(ctx, core.NewHistoryEvent(
				item.replacedID,
				core.HistoryEventCancelled,
				core.SystemActor(),
				map[string]any{"reason": "unique_replaced"},
			)); eventErr != nil {
				slog.Warn("unique replace: failed to record predecessor cancellation",
					"job_id", item.replacedID, "error", eventErr)
			}
		}
		results = append(results, job)
	}
	return results, nil
}

type committedItem struct {
	action     string
	id         string
	replacedID string
}

func parseCommittedItems(data []interface{}) ([]committedItem, error) {
	items := make([]committedItem, 0, len(data))
	for _, raw := range data {
		fields, ok := raw.([]interface{})
		if !ok || len(fields) < 2 {
			return nil, fmt.Errorf("atomic batch enqueue: malformed item result %v", raw)
		}
		item := committedItem{}
		item.action, _ = fields[0].(string)
		item.id, _ = fields[1].(string)
		if len(fields) > 2 {
			item.replacedID, _ = fields[2].(string)
		}
		items = append(items, item)
	}
	return items, nil
}

func preparedJobAt(prepared []batchScriptJob, index int) (batchScriptJob, bool) {
	if index < 0 || index >= len(prepared) {
		return batchScriptJob{}, false
	}
	return prepared[index], true
}

func (b *RedisBackend) materializeCommittedJob(
	ctx context.Context,
	prepared batchScriptJob,
	item committedItem,
) (*core.Job, error) {
	switch item.action {
	case "create":
		job := prepared.job
		if committed, err := b.Info(ctx, item.id); err == nil {
			job = committed
		}
		if err := b.RecordEvent(ctx, core.NewHistoryEvent(job.ID, core.HistoryEventJobCreated,
			core.ClientActor(""), map[string]any{"queue": job.Queue, "type": job.Type})); err != nil {
			slog.Warn("failed to record job created event", "job_id", job.ID, "error", err)
		}
		return job, nil
	case "ignore":
		job, err := b.Info(ctx, item.id)
		if err != nil {
			return nil, fmt.Errorf("load ignored unique job %q: %w", item.id, err)
		}
		job.IsExisting = true
		return job, nil
	default:
		return nil, fmt.Errorf("atomic batch enqueue: unknown item action %q", item.action)
	}
}

func batchConflictError(data []interface{}) error {
	action := ""
	index := ""
	existingID := ""
	fingerprint := ""
	state := ""
	if len(data) > 0 {
		action, _ = data[0].(string)
	}
	if len(data) > 1 {
		index, _ = data[1].(string)
	}
	if len(data) > 2 {
		existingID, _ = data[2].(string)
	}
	if len(data) > 3 {
		fingerprint, _ = data[3].(string)
	}
	if len(data) > 4 {
		state, _ = data[4].(string)
	}
	details := map[string]any{
		"index":           index,
		"existing_job_id": existingID,
	}
	if fingerprint != "" {
		details["unique_key"] = fingerprint
	}
	if state != "" {
		details["current_state"] = state
	}
	if action == "replace_ineligible" {
		return core.NewConflictError("Cannot replace an active or terminal unique job.", details)
	}
	if action == "replace_race" {
		return core.NewConflictError("The unique job changed during replacement.", details)
	}
	if action == "duplicate_id" {
		return &core.OJSError{
			Code:    core.ErrCodeDuplicate,
			Message: "A job with this ID already exists.",
			Details: details,
		}
	}
	return &core.OJSError{
		Code:    core.ErrCodeDuplicate,
		Message: "A job with the same unique key already exists.",
		Details: details,
	}
}

// fetchParams bundles the per-call string arguments passed to fetch.lua so the
// per-queue fetch loop keeps a small signature.
type fetchParams struct {
	nowFormatted string
	nowMs        string
	visMs        string
	defaultVisMs string
	workerID     string
}

// Fetch claims jobs from the specified queues using atomic Lua scripts.
func (b *RedisBackend) Fetch(ctx context.Context, queues []string, count int, workerID string, visibilityTimeoutMs int) ([]*core.Job, error) {
	ctx, span := ojsotel.StartStorageSpan(ctx, "fetch", "redis")
	defer span.End()

	now := time.Now()
	fp := fetchParams{
		nowFormatted: core.FormatTime(now),
		nowMs:        strconv.FormatInt(now.UnixMilli(), 10),
		visMs:        strconv.Itoa(visibilityTimeoutMs),
		defaultVisMs: strconv.Itoa(core.DefaultVisibilityTimeoutMs),
		workerID:     workerID,
	}
	var jobs []*core.Job

	for _, queue := range queues {
		if len(jobs) >= count {
			break
		}
		if b.isQueuePaused(ctx, queue) || b.isQueueRateLimited(ctx, queue, now) {
			continue
		}
		remaining := count - len(jobs)
		fetched, err := b.fetchJobsFromQueue(ctx, queue, remaining, fp)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, fetched...)
	}

	return jobs, nil
}

// isQueuePaused reports whether the queue is currently paused.
func (b *RedisBackend) isQueuePaused(ctx context.Context, queue string) bool {
	paused, _ := b.client.Exists(ctx, queuePausedKey(queue)).Result()
	return paused > 0
}

// isQueueRateLimited reports whether the queue's fetch rate window is still open.
func (b *RedisBackend) isQueueRateLimited(ctx context.Context, queue string, now time.Time) bool {
	rateLimitStr, rlErr := b.client.Get(ctx, queueRateLimitKey(queue)).Result()
	if rlErr != nil || rateLimitStr == "" {
		return false
	}
	maxPerSec, _ := strconv.Atoi(rateLimitStr)
	if maxPerSec <= 0 {
		return false
	}
	windowMs := int64(1000 / maxPerSec)
	lastFetchStr, _ := b.client.Get(ctx, queueRateLimitLastKey(queue)).Result()
	if lastFetchStr == "" {
		return false
	}
	lastFetchMs, _ := strconv.ParseInt(lastFetchStr, 10, 64)
	return now.UnixMilli()-lastFetchMs < windowMs
}

// fetchJobsFromQueue pops up to `remaining` jobs from a single queue, applying
// the atomic pop + expiry check + state transition via fetch.lua.
func (b *RedisBackend) fetchJobsFromQueue(
	ctx context.Context,
	queue string,
	remaining int,
	fp fetchParams,
) ([]*core.Job, error) {
	var jobs []*core.Job
	for i := 0; i < remaining; i++ {
		// Atomic pop + expiry check + state transition via Lua
		res, err := fetchScript.Run(ctx, b.client, nil,
			queue, fp.nowFormatted, fp.workerID, fp.nowMs, fp.visMs, fp.defaultVisMs,
		).Result()
		if err != nil {
			return nil, fmt.Errorf("fetch from queue %q: %w", queue, err)
		}

		status, data := parseLuaResult(res)
		if status == luaStatusNotFound {
			break // No more jobs in this queue
		}
		if status == luaStatusExpired {
			continue // Job was expired and discarded, try next
		}
		if status != luaStatusOK || len(data) == 0 {
			return nil, fmt.Errorf("fetch from queue %q: unexpected script result %v", queue, res)
		}

		jobID, ok := data[0].(string)
		if !ok {
			continue
		}

		// Record rate limit timestamp for this queue
		if err := b.client.Set(ctx, queueRateLimitLastKey(queue), strconv.FormatInt(time.Now().UnixMilli(), 10), 0).Err(); err != nil {
			slog.Error("fetch: error recording rate limit timestamp", "queue", queue, "error", err)
		}

		// Get the full job
		job, err := b.Info(ctx, jobID)
		if err != nil {
			return nil, fmt.Errorf("load fetched job %q: %w", jobID, err)
		}

		jobs = append(jobs, job)
	}
	return jobs, nil
}

// Ack acknowledges a job as completed using an atomic Lua script.
func (b *RedisBackend) Ack(ctx context.Context, jobID string, result []byte) (*core.AckResponse, error) {
	ctx, span := ojsotel.StartJobSpan(ctx, "ack", jobID, "", "")
	defer span.End()

	now := core.NowFormatted()

	resultStr := ""
	if len(result) > 0 {
		resultStr = string(result)
	}

	res, err := ackScript.Run(ctx, b.client, nil, jobID, now, resultStr).Result()
	if err != nil {
		return nil, fmt.Errorf("ack job: %w", err)
	}

	status, data := parseLuaResult(res)
	switch status {
	case luaStatusNotFound:
		return nil, core.NewNotFoundError("Job", jobID)
	case luaStatusConflict:
		currentState := ""
		if len(data) > 0 {
			currentState, _ = data[0].(string)
		}
		if currentState == core.StateCompleted {
			recovered, recoveryErr := b.recoverWorkflowOutcome(ctx, jobID)
			if recoveryErr != nil {
				return nil, core.NewInternalError(
					fmt.Sprintf("job completed but workflow recovery failed: %v", recoveryErr),
				)
			}
			if recovered {
				job, infoErr := b.Info(ctx, jobID)
				if infoErr != nil {
					return nil, infoErr
				}
				return &core.AckResponse{
					Acknowledged: true,
					ID:           jobID,
					State:        core.StateCompleted,
					CompletedAt:  job.CompletedAt,
					Job:          job,
				}, nil
			}
		}
		return nil, core.NewConflictError(
			fmt.Sprintf("Cannot acknowledge job not in 'active' state. Current state: '%s'.", currentState),
			map[string]any{
				"job_id":         jobID,
				"current_state":  currentState,
				"expected_state": "active",
			},
		)
	}

	if _, err := b.recoverWorkflowOutcome(ctx, jobID); err != nil {
		return nil, core.NewInternalError(
			fmt.Sprintf("job completed but workflow advancement failed: %v", err),
		)
	}

	// Fetch the full updated job for the response (best-effort; state already committed by Lua)
	job, infoErr := b.Info(ctx, jobID)
	if infoErr != nil {
		slog.Warn("ack: failed to fetch job after completion", "job_id", jobID, "error", infoErr)
	}

	// Delete checkpoint on completion
	if err := b.DeleteCheckpoint(ctx, jobID); err != nil {
		slog.Warn("failed to delete checkpoint after ack", "job_id", jobID, "error", err)
	}

	// Record history
	if err := b.RecordEvent(ctx, core.NewHistoryEvent(jobID, core.HistoryEventAttemptCompleted,
		core.SystemActor(), map[string]any{"state": core.StateCompleted})); err != nil {
		slog.Warn("failed to record completion event", "job_id", jobID, "error", err)
	}

	return &core.AckResponse{
		Acknowledged: true,
		ID:           jobID,
		State:        core.StateCompleted,
		CompletedAt:  now,
		Job:          job,
	}, nil
}

// Nack reports a job failure. Retry decision logic stays in Go;
// state transitions use atomic Lua scripts. Nack itself only reads the job,
// validates state, and dispatches to the requeue / discard / retry path.
func (b *RedisBackend) Nack(ctx context.Context, jobID string, jobErr *core.JobError, requeue bool) (*core.NackResponse, error) {
	ctx, span := ojsotel.StartJobSpan(ctx, "nack", jobID, "", "")
	defer span.End()

	// Read job data for retry decision logic
	data, err := b.client.HGetAll(ctx, jobKey(jobID)).Result()
	if err != nil || len(data) == 0 {
		return nil, core.NewNotFoundError("Job", jobID)
	}

	if currentState := data["state"]; currentState != core.StateActive {
		if recovered, recoveryErr := b.recoverDiscardedNack(ctx, jobID, data, requeue); recoveryErr != nil || recovered != nil {
			return recovered, recoveryErr
		}
		return nil, nackStateConflictError(jobID, currentState)
	}

	now := time.Now()
	attempt, _ := strconv.Atoi(data["attempt"])
	maxAttempts := 3
	if v, ok := data["max_attempts"]; ok && v != "" {
		maxAttempts, _ = strconv.Atoi(v)
	}

	// Handle requeue: return job to available state immediately via Lua.
	if requeue {
		return b.nackRequeue(ctx, jobID, now, attempt, maxAttempts)
	}

	// Attempt is incremented atomically when Fetch claims the job.
	newAttempt := attempt

	errJSON, err := buildNackErrorJSON(jobErr, attempt)
	if err != nil {
		return nil, err
	}
	histJSON := b.mergeErrorHistory(jobID, data, errJSON)
	retryPolicy := b.parseJobRetryPolicy(jobID, data)

	// Discard path: non-retryable or max attempts reached.
	if isNackNonRetryable(jobErr, retryPolicy) || maxAttempts > 0 && newAttempt >= maxAttempts {
		return b.nackDiscard(ctx, jobID, now, newAttempt, maxAttempts, errJSON, histJSON, nackExhaustionPolicy(retryPolicy))
	}

	// Retry path.
	return b.nackRetry(ctx, jobID, now, newAttempt, maxAttempts, jobErr, errJSON, histJSON, retryPolicy)
}

func (b *RedisBackend) recoverDiscardedNack(
	ctx context.Context,
	jobID string,
	data map[string]string,
	requeue bool,
) (*core.NackResponse, error) {
	if requeue || data["state"] != core.StateDiscarded {
		return nil, nil
	}
	recovered, err := b.recoverWorkflowOutcome(ctx, jobID)
	if err != nil {
		return nil, core.NewInternalError(
			fmt.Sprintf("job discarded but workflow recovery failed: %v", err),
		)
	}
	if !recovered {
		return nil, nil
	}
	job := hashToJob(data)
	maxAttempts := 3
	if job.MaxAttempts != nil {
		maxAttempts = *job.MaxAttempts
	}
	return &core.NackResponse{
		ID:          jobID,
		State:       core.StateDiscarded,
		Attempt:     job.Attempt,
		MaxAttempts: maxAttempts,
		CompletedAt: job.CompletedAt,
		DiscardedAt: job.CompletedAt,
		Job:         job,
	}, nil
}

// nackStateConflictError builds the standard "not in active state" conflict.
func nackStateConflictError(jobID, currentState string) *core.OJSError {
	return core.NewConflictError(
		fmt.Sprintf("Cannot fail job not in 'active' state. Current state: '%s'.", currentState),
		map[string]any{
			"job_id":         jobID,
			"current_state":  currentState,
			"expected_state": "active",
		},
	)
}

// buildNackErrorJSON serializes a JobError into the stored error object.
// Returns (nil, nil) when there is no error to record.
func buildNackErrorJSON(jobErr *core.JobError, attempt int) ([]byte, error) {
	if jobErr == nil {
		return nil, nil
	}
	errObj := map[string]any{
		"message": jobErr.Message,
		"attempt": attempt,
	}
	if jobErr.Code != "" {
		errObj["type"] = jobErr.Code
	}
	if jobErr.Type != "" {
		errObj["type"] = jobErr.Type
	}
	if jobErr.Retryable != nil {
		errObj["retryable"] = *jobErr.Retryable
	}
	if jobErr.Details != nil {
		errObj["details"] = jobErr.Details
	}
	errJSON, err := json.Marshal(errObj)
	if err != nil {
		return nil, fmt.Errorf("marshal job error: %w", err)
	}
	return errJSON, nil
}

// mergeErrorHistory appends the new error to the job's error history and returns
// the serialized array. Parse/marshal failures are logged but non-fatal.
func (b *RedisBackend) mergeErrorHistory(jobID string, data map[string]string, errJSON []byte) string {
	var errorHistory []json.RawMessage
	if hist, ok := data["error_history"]; ok && hist != "" {
		if err := json.Unmarshal([]byte(hist), &errorHistory); err != nil {
			slog.Error("nack: error parsing error history", "job_id", jobID, "error", err)
		}
	}
	if errJSON != nil {
		errorHistory = append(errorHistory, json.RawMessage(errJSON))
	}
	histJSON, err := json.Marshal(errorHistory)
	if err != nil {
		slog.Error("nack: error marshaling error history", "job_id", jobID, "error", err)
	}
	return string(histJSON)
}

// parseJobRetryPolicy decodes the stored retry policy, or nil if absent/invalid.
func (b *RedisBackend) parseJobRetryPolicy(jobID string, data map[string]string) *core.RetryPolicy {
	v, ok := data["retry"]
	if !ok || v == "" {
		return nil
	}
	var rp core.RetryPolicy
	if err := json.Unmarshal([]byte(v), &rp); err != nil {
		slog.Error("nack: error parsing retry policy", "job_id", jobID, "error", err)
		return nil
	}
	return &rp
}

// isNackNonRetryable reports whether the failure must not be retried, based on
// the explicit retryable flag and the retry policy's non-retryable patterns.
func isNackNonRetryable(jobErr *core.JobError, retryPolicy *core.RetryPolicy) bool {
	if jobErr != nil && jobErr.Retryable != nil && !*jobErr.Retryable {
		return true
	}
	if jobErr == nil || retryPolicy == nil {
		return false
	}
	for _, pattern := range retryPolicy.NonRetryableErrors {
		errType := jobErr.Code
		if jobErr.Type != "" {
			errType = jobErr.Type
		}
		if matchesPattern(errType, pattern) || matchesPattern(jobErr.Message, pattern) {
			return true
		}
	}
	return false
}

// nackExhaustionPolicy returns the on-exhaustion behavior ("discard" default).
func nackExhaustionPolicy(retryPolicy *core.RetryPolicy) string {
	if retryPolicy != nil && retryPolicy.OnExhaustion != "" {
		return retryPolicy.OnExhaustion
	}
	return "discard"
}

// nackRequeue returns an active job to available without counting the attempt.
func (b *RedisBackend) nackRequeue(ctx context.Context, jobID string, now time.Time, attempt, maxAttempts int) (*core.NackResponse, error) {
	nowMs := strconv.FormatInt(now.UnixMilli(), 10)

	res, scriptErr := nackRequeueScript.Run(ctx, b.client, nil,
		jobID, core.FormatTime(now), nowMs,
	).Result()
	if scriptErr != nil {
		return nil, fmt.Errorf("requeue job: %w", scriptErr)
	}

	status, luaData := parseLuaResult(res)
	if status == luaStatusNotFound {
		return nil, core.NewNotFoundError("Job", jobID)
	}
	if status == luaStatusConflict {
		curState := ""
		if len(luaData) > 0 {
			curState, _ = luaData[0].(string)
		}
		return nil, nackStateConflictError(jobID, curState)
	}

	job, infoErr := b.Info(ctx, jobID)
	if infoErr != nil {
		slog.Warn("nack-requeue: failed to fetch job after requeue", "job_id", jobID, "error", infoErr)
	}
	return &core.NackResponse{
		ID:          jobID,
		State:       core.StateAvailable,
		Attempt:     attempt,
		MaxAttempts: maxAttempts,
		Job:         job,
	}, nil
}

// nackDiscard permanently discards a job after retries are exhausted or the
// error is non-retryable, optionally routing to the dead letter queue.
func (b *RedisBackend) nackDiscard(ctx context.Context, jobID string, now time.Time, newAttempt, maxAttempts int, errJSON []byte, histJSON, onExhaustion string) (*core.NackResponse, error) {
	discardedAt := core.FormatTime(now)
	errJSONStr := ""
	if errJSON != nil {
		errJSONStr = string(errJSON)
	}
	nowMs := strconv.FormatInt(now.UnixMilli(), 10)

	res, scriptErr := nackDiscardScript.Run(ctx, b.client, nil,
		jobID,
		strconv.Itoa(newAttempt),
		errJSONStr,
		histJSON,
		discardedAt,
		onExhaustion,
		nowMs,
	).Result()
	if scriptErr != nil {
		return nil, fmt.Errorf("discard job: %w", scriptErr)
	}

	status, _ := parseLuaResult(res)
	if status != luaStatusOK {
		return nil, fmt.Errorf("discard job: unexpected status %d", status)
	}

	if _, err := b.recoverWorkflowOutcome(ctx, jobID); err != nil {
		return nil, core.NewInternalError(
			fmt.Sprintf("job discarded but workflow advancement failed: %v", err),
		)
	}

	job, infoErr := b.Info(ctx, jobID)
	if infoErr != nil {
		slog.Warn("nack-discard: failed to fetch job after discard", "job_id", jobID, "error", infoErr)
	}
	return &core.NackResponse{
		ID:          jobID,
		State:       core.StateDiscarded,
		Attempt:     newAttempt,
		MaxAttempts: maxAttempts,
		CompletedAt: discardedAt,
		DiscardedAt: discardedAt,
		Job:         job,
	}, nil
}

// nackRetry schedules a failed job for a future retry with backoff.
func (b *RedisBackend) nackRetry(ctx context.Context, jobID string, now time.Time, newAttempt, maxAttempts int, jobErr *core.JobError, errJSON []byte, histJSON string, retryPolicy *core.RetryPolicy) (*core.NackResponse, error) {
	backoff := core.CalculateBackoff(retryPolicy, newAttempt)
	backoffMs := backoff.Milliseconds()
	nextAttemptAt := now.Add(backoff)

	errJSONStr := ""
	if errJSON != nil {
		errJSONStr = string(errJSON)
	}

	res, scriptErr := nackRetryScript.Run(ctx, b.client, nil,
		jobID,
		strconv.Itoa(newAttempt),
		errJSONStr,
		histJSON,
		strconv.FormatInt(backoffMs, 10),
		strconv.FormatInt(nextAttemptAt.UnixMilli(), 10),
	).Result()
	if scriptErr != nil {
		return nil, fmt.Errorf("retry job: %w", scriptErr)
	}

	status, _ := parseLuaResult(res)
	if status != luaStatusOK {
		return nil, fmt.Errorf("retry job: unexpected status %d", status)
	}

	retryJob, infoErr := b.Info(ctx, jobID)
	if infoErr != nil {
		slog.Warn("nack-retry: failed to fetch job after retry scheduling", "job_id", jobID, "error", infoErr)
	}

	errMsg := ""
	if jobErr != nil {
		errMsg = jobErr.Message
	}
	if err := b.RecordEvent(ctx, core.NewHistoryEvent(jobID, core.HistoryEventAttemptFailed,
		core.SystemActor(), map[string]any{
			"attempt": newAttempt, "will_retry": true, "error": errMsg,
		})); err != nil {
		slog.Warn("failed to record failure event", "job_id", jobID, "error", err)
	}

	return &core.NackResponse{
		ID:            jobID,
		State:         core.StateRetryable,
		Attempt:       newAttempt,
		MaxAttempts:   maxAttempts,
		NextAttemptAt: core.FormatTime(nextAttemptAt),
		Job:           retryJob,
	}, nil
}

// Info retrieves job details.
func (b *RedisBackend) Info(ctx context.Context, jobID string) (*core.Job, error) {
	data, err := b.client.HGetAll(ctx, jobKey(jobID)).Result()
	if err != nil {
		return nil, fmt.Errorf("get job: %w", err)
	}
	if len(data) == 0 {
		return nil, core.NewNotFoundError("Job", jobID)
	}

	return hashToJob(data), nil
}

// Cancel cancels a job using an atomic Lua script.
func (b *RedisBackend) Cancel(ctx context.Context, jobID string) (*core.Job, error) {
	now := core.NowFormatted()

	result, err := cancelScript.Run(ctx, b.client, nil, jobID, now).Result()
	if err != nil {
		return nil, fmt.Errorf("cancel job: %w", err)
	}

	status, data := parseLuaResult(result)
	switch status {
	case luaStatusNotFound:
		return nil, core.NewNotFoundError("Job", jobID)
	case luaStatusConflict:
		currentState := ""
		if len(data) > 0 {
			currentState, _ = data[0].(string)
		}
		if currentState == core.StateCancelled {
			recovered, recoveryErr := b.recoverWorkflowOutcome(ctx, jobID)
			if recoveryErr != nil {
				return nil, core.NewInternalError(
					fmt.Sprintf("job cancelled but workflow recovery failed: %v", recoveryErr),
				)
			}
			if recovered {
				return b.Info(ctx, jobID)
			}
		}
		return nil, core.NewConflictError(
			fmt.Sprintf("Cannot cancel job in terminal state '%s'.", currentState),
			map[string]any{
				"job_id":        jobID,
				"current_state": currentState,
			},
		)
	}

	if _, err := b.recoverWorkflowOutcome(ctx, jobID); err != nil {
		return nil, core.NewInternalError(
			fmt.Sprintf("job cancelled but workflow advancement failed: %v", err),
		)
	}

	if err := b.RecordEvent(ctx, core.NewHistoryEvent(jobID, core.HistoryEventCancelled,
		core.ClientActor(""), nil)); err != nil {
		slog.Warn("failed to record cancellation event", "job_id", jobID, "error", err)
	}

	return b.Info(ctx, jobID)
}
