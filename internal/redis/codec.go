package redis

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
)

// jobToHash converts a Job to a map for Redis HSET. The hash field names form
// part of the on-disk storage contract and must not change. Field groups are
// split into focused writers to keep each unit small and independently testable.
func jobToHash(job *core.Job) (map[string]any, error) {
	h := map[string]any{
		"id":      job.ID,
		"type":    job.Type,
		"state":   job.State,
		"queue":   job.Queue,
		"attempt": strconv.Itoa(job.Attempt),
	}

	writeJobBlobFields(h, job)
	writeJobTimestampFields(h, job)
	writeJobNumberFields(h, job)
	writeJobWorkflowFields(h, job)
	if err := writeJobJSONFields(h, job); err != nil {
		return nil, err
	}

	// Store unknown fields
	for k, v := range job.UnknownFields {
		h["x:"+k] = string(v)
	}

	return h, nil
}

// writeJobBlobFields writes raw/string payload fields that are stored verbatim.
func writeJobBlobFields(h map[string]any, job *core.Job) {
	if job.Args != nil {
		h["args"] = string(job.Args)
	}
	if job.WorkerID != "" {
		h["worker_id"] = job.WorkerID
	}
	if len(job.Meta) > 0 {
		h["meta"] = string(job.Meta)
	}
	if len(job.Result) > 0 {
		h["result"] = string(job.Result)
	}
	if len(job.Error) > 0 {
		h["error"] = string(job.Error)
	}
}

// writeJobTimestampFields writes the RFC3339 timestamp fields when set.
func writeJobTimestampFields(h map[string]any, job *core.Job) {
	if job.CreatedAt != "" {
		h["created_at"] = job.CreatedAt
	}
	if job.EnqueuedAt != "" {
		h["enqueued_at"] = job.EnqueuedAt
	}
	if job.StartedAt != "" {
		h["started_at"] = job.StartedAt
	}
	if job.CompletedAt != "" {
		h["completed_at"] = job.CompletedAt
	}
	if job.CancelledAt != "" {
		h["cancelled_at"] = job.CancelledAt
	}
	if job.ScheduledAt != "" {
		h["scheduled_at"] = job.ScheduledAt
	}
	if job.ExpiresAt != "" {
		h["expires_at"] = job.ExpiresAt
	}
}

// writeJobNumberFields writes the optional integer-pointer fields when set.
func writeJobNumberFields(h map[string]any, job *core.Job) {
	if job.Priority != nil {
		h["priority"] = strconv.Itoa(*job.Priority)
	}
	if job.MaxAttempts != nil {
		h["max_attempts"] = strconv.Itoa(*job.MaxAttempts)
	}
	if job.TimeoutMs != nil {
		h["timeout_ms"] = strconv.Itoa(*job.TimeoutMs)
	}
	if job.VisibilityTimeoutMs != nil {
		h["visibility_timeout_ms"] = strconv.Itoa(*job.VisibilityTimeoutMs)
	}
}

// writeJobWorkflowFields writes workflow linkage fields.
func writeJobWorkflowFields(h map[string]any, job *core.Job) {
	if job.WorkflowID != "" {
		h["workflow_id"] = job.WorkflowID
	}
	if job.WorkflowStep >= 0 && job.WorkflowID != "" {
		h["workflow_step"] = strconv.Itoa(job.WorkflowStep)
	}
}

// writeJobJSONFields marshals the structured fields, returning the first error.
func writeJobJSONFields(h map[string]any, job *core.Job) error {
	if len(job.Tags) > 0 {
		tagsJSON, err := json.Marshal(job.Tags)
		if err != nil {
			return fmt.Errorf("marshal tags: %w", err)
		}
		h["tags"] = string(tagsJSON)
	}
	if job.Retry != nil {
		retryJSON, err := json.Marshal(job.Retry)
		if err != nil {
			return fmt.Errorf("marshal retry policy: %w", err)
		}
		h["retry"] = string(retryJSON)
	}
	if job.Unique != nil {
		uniqueJSON, err := json.Marshal(job.Unique)
		if err != nil {
			return fmt.Errorf("marshal unique policy: %w", err)
		}
		h["unique"] = string(uniqueJSON)
	}
	if len(job.ParentResults) > 0 {
		prJSON, err := json.Marshal(job.ParentResults)
		if err != nil {
			return fmt.Errorf("marshal parent results: %w", err)
		}
		h["parent_results"] = string(prJSON)
	}
	return nil
}

// hashToJob converts a Redis hash map to a Job. Reading is split by field type
// (blobs, timestamps, numbers, JSON, workflow, unknown) to keep each mapper
// small; the field names must stay in sync with jobToHash.
func hashToJob(data map[string]string) *core.Job {
	if len(data) == 0 {
		return nil
	}

	job := &core.Job{
		ID:    data["id"],
		Type:  data["type"],
		State: data["state"],
		Queue: data["queue"],
	}

	readJobBlobFields(job, data)
	readJobTimestampFields(job, data)
	readJobIntPtrFields(job, data)
	readJobCounterFields(job, data)
	readJobPolicyFields(job, data)
	readJobRawArrayFields(job, data)
	readJobWorkflowFields(job, data)
	readJobUnknownFields(job, data)

	return job
}

// readJobBlobFields restores raw/string payload fields stored verbatim.
func readJobBlobFields(job *core.Job, data map[string]string) {
	if v, ok := data["args"]; ok {
		job.Args = json.RawMessage(v)
	}
	if v, ok := data["worker_id"]; ok && v != "" {
		job.WorkerID = v
	}
	if v, ok := data["meta"]; ok && v != "" {
		job.Meta = json.RawMessage(v)
	}
	if v, ok := data["result"]; ok && v != "" {
		job.Result = json.RawMessage(v)
	}
	if v, ok := data["error"]; ok && v != "" {
		job.Error = json.RawMessage(v)
	}
}

// readJobTimestampFields restores the RFC3339 timestamp fields.
func readJobTimestampFields(job *core.Job, data map[string]string) {
	if v, ok := data["created_at"]; ok {
		job.CreatedAt = v
	}
	if v, ok := data["enqueued_at"]; ok {
		job.EnqueuedAt = v
	}
	if v, ok := data["started_at"]; ok && v != "" {
		job.StartedAt = v
	}
	if v, ok := data["completed_at"]; ok && v != "" {
		job.CompletedAt = v
	}
	if v, ok := data["cancelled_at"]; ok && v != "" {
		job.CancelledAt = v
	}
	if v, ok := data["scheduled_at"]; ok && v != "" {
		job.ScheduledAt = v
	}
	if v, ok := data["expires_at"]; ok && v != "" {
		job.ExpiresAt = v
	}
}

// readJobIntPtrFields restores the optional *int fields.
func readJobIntPtrFields(job *core.Job, data map[string]string) {
	if v, ok := data["priority"]; ok && v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			job.Priority = &n
		}
	}
	if v, ok := data["max_attempts"]; ok && v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			job.MaxAttempts = &n
		}
	}
	if v, ok := data["timeout_ms"]; ok && v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			job.TimeoutMs = &n
		}
	}
	if v, ok := data["visibility_timeout_ms"]; ok && v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			job.VisibilityTimeoutMs = &n
		}
	}
}

// readJobCounterFields restores the attempt counter and retry delay.
func readJobCounterFields(job *core.Job, data map[string]string) {
	if v, ok := data["attempt"]; ok {
		n, err := strconv.Atoi(v)
		if err != nil {
			slog.Warn("codec: invalid attempt value", "job_id", job.ID, "value", v, "error", err)
		}
		job.Attempt = n
	}
	if v, ok := data["retry_delay_ms"]; ok && v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			job.RetryDelayMs = &n
		}
	}
}

// readJobPolicyFields restores the structured policy fields, logging parse errors.
func readJobPolicyFields(job *core.Job, data map[string]string) {
	if v, ok := data["tags"]; ok && v != "" {
		var tags []string
		if err := json.Unmarshal([]byte(v), &tags); err != nil {
			slog.Error("codec: error parsing tags", "job_id", job.ID, "error", err)
		} else {
			job.Tags = tags
		}
	}
	if v, ok := data["retry"]; ok && v != "" {
		var retry core.RetryPolicy
		if err := json.Unmarshal([]byte(v), &retry); err != nil {
			slog.Error("codec: error parsing retry policy", "job_id", job.ID, "error", err)
		} else {
			job.Retry = &retry
		}
	}
	if v, ok := data["unique"]; ok && v != "" {
		var unique core.UniquePolicy
		if err := json.Unmarshal([]byte(v), &unique); err != nil {
			slog.Error("codec: error parsing unique policy", "job_id", job.ID, "error", err)
		} else {
			job.Unique = &unique
		}
	}
}

// readJobRawArrayFields restores the raw JSON-array fields (best-effort).
func readJobRawArrayFields(job *core.Job, data map[string]string) {
	if v, ok := data["error_history"]; ok && v != "" {
		var errors []json.RawMessage
		if json.Unmarshal([]byte(v), &errors) == nil {
			job.Errors = errors
		}
	}
	if v, ok := data["parent_results"]; ok && v != "" {
		var pr []json.RawMessage
		if json.Unmarshal([]byte(v), &pr) == nil {
			job.ParentResults = pr
		}
	}
}

// readJobWorkflowFields restores workflow linkage fields.
func readJobWorkflowFields(job *core.Job, data map[string]string) {
	if v, ok := data["workflow_id"]; ok && v != "" {
		job.WorkflowID = v
	}
	if v, ok := data["workflow_step"]; ok && v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			slog.Warn("codec: invalid workflow_step value", "job_id", job.ID, "value", v, "error", err)
		}
		job.WorkflowStep = n
	}
}

// readJobUnknownFields restores forward-compatible unknown fields (x: prefix).
func readJobUnknownFields(job *core.Job, data map[string]string) {
	job.UnknownFields = make(map[string]json.RawMessage)
	for k, v := range data {
		if len(k) > 2 && k[:2] == "x:" {
			job.UnknownFields[k[2:]] = json.RawMessage(v)
		}
	}
	if len(job.UnknownFields) == 0 {
		job.UnknownFields = nil
	}
}
