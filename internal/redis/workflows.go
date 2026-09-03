package redis

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
	goredis "github.com/redis/go-redis/v9"
)

// CreateWorkflow creates and starts a workflow.
func (b *RedisBackend) CreateWorkflow(ctx context.Context, req *core.WorkflowRequest) (*core.Workflow, error) {
	now := time.Now()
	wfID := core.NewUUIDv7()

	// Determine job list (chain uses Steps, group/batch uses Jobs)
	jobs := req.Jobs
	if req.Type == "chain" {
		jobs = req.Steps
	}

	total := len(jobs)

	// Build the workflow response
	wf := &core.Workflow{
		ID:        wfID,
		Name:      req.Name,
		Type:      req.Type,
		State:     "running",
		CreatedAt: core.FormatTime(now),
	}

	if req.Type == "chain" {
		wf.StepsTotal = &total
		zero := 0
		wf.StepsCompleted = &zero
	} else {
		wf.JobsTotal = &total
		zero := 0
		wf.JobsCompleted = &zero
	}

	// Store workflow metadata in Redis hash
	wfHash := map[string]any{
		"id":         wfID,
		"type":       req.Type,
		"name":       req.Name,
		"state":      "running",
		"total":      strconv.Itoa(total),
		"completed":  "0",
		"failed":     "0",
		"created_at": core.FormatTime(now),
	}
	if req.Callbacks != nil {
		cbJSON, err := json.Marshal(req.Callbacks)
		if err != nil {
			return nil, fmt.Errorf("marshal workflow callbacks: %w", err)
		}
		wfHash["callbacks"] = string(cbJSON)
	}

	// Store workflow job definitions for chain (needed to enqueue later steps)
	jobDefs, err := json.Marshal(jobs)
	if err != nil {
		return nil, fmt.Errorf("marshal workflow job definitions: %w", err)
	}
	wfHash["job_defs"] = string(jobDefs)

	if err := b.client.HSet(ctx, workflowKey(wfID), wfHash).Err(); err != nil {
		return nil, fmt.Errorf("store workflow: %w", err)
	}

	if req.Type == "chain" {
		// Chain: only enqueue the first step
		job := workflowJobToJob(jobs[0], wfID, 0)
		created, err := b.Push(ctx, job)
		if err != nil {
			return nil, err
		}
		if err := b.client.RPush(ctx, workflowKey(wfID)+":jobs", created.ID).Err(); err != nil {
			slog.Error("workflow: error tracking job", "job_id", created.ID, "workflow_id", wfID, "error", err)
		}
	} else {
		// Group/Batch: enqueue all jobs immediately
		for i, step := range jobs {
			job := workflowJobToJob(step, wfID, i)
			created, err := b.Push(ctx, job)
			if err != nil {
				return nil, err
			}
			if err := b.client.RPush(ctx, workflowKey(wfID)+":jobs", created.ID).Err(); err != nil {
				slog.Error("workflow: error tracking job", "job_id", created.ID, "workflow_id", wfID, "error", err)
			}
		}
	}

	return wf, nil
}

// GetWorkflow retrieves a workflow by ID.
func (b *RedisBackend) GetWorkflow(ctx context.Context, id string) (*core.Workflow, error) {
	data, err := b.client.HGetAll(ctx, workflowKey(id)).Result()
	if err != nil || len(data) == 0 {
		return nil, core.NewNotFoundError("Workflow", id)
	}

	wf := &core.Workflow{
		ID:        data["id"],
		Name:      data["name"],
		Type:      data["type"],
		State:     data["state"],
		CreatedAt: data["created_at"],
	}
	if v, ok := data["completed_at"]; ok && v != "" {
		wf.CompletedAt = v
	}

	total, _ := strconv.Atoi(data["total"])
	completed, _ := strconv.Atoi(data["completed"])

	if wf.Type == "chain" {
		wf.StepsTotal = &total
		wf.StepsCompleted = &completed
	} else {
		wf.JobsTotal = &total
		wf.JobsCompleted = &completed
	}

	return wf, nil
}

// CancelWorkflow cancels a workflow and its active/pending jobs.
func (b *RedisBackend) CancelWorkflow(ctx context.Context, id string) (*core.Workflow, error) {
	wf, err := b.GetWorkflow(ctx, id)
	if err != nil {
		return nil, err
	}

	if wf.State == "completed" || wf.State == "failed" || wf.State == "cancelled" {
		return nil, core.NewConflictError(
			fmt.Sprintf("Cannot cancel workflow in state '%s'.", wf.State),
			nil,
		)
	}

	wf.State = "cancelled"
	wf.CompletedAt = core.NowFormatted()
	if err := b.client.HSet(ctx, workflowKey(id), map[string]any{
		"state":        "cancelled",
		"completed_at": wf.CompletedAt,
	}).Err(); err != nil {
		return nil, fmt.Errorf("mark workflow cancelled: %w", err)
	}

	// Fence the workflow first, then cancel all of its jobs. Their durable
	// outcome markers see a non-running workflow and cannot fire callbacks.
	jobIDs, _ := b.client.LRange(ctx, workflowKey(id)+":jobs", 0, -1).Result()
	for _, jobID := range jobIDs {
		jobState, _ := b.client.HGet(ctx, jobKey(jobID), "state").Result()
		if jobState != "" && !core.IsTerminalState(jobState) {
			if _, err := b.Cancel(ctx, jobID); err != nil {
				slog.Error("workflow: error cancelling job", "job_id", jobID, "workflow_id", id, "error", err)
			}
		}
	}

	return wf, nil
}

// AdvanceWorkflow records one job outcome exactly once and drains any durable
// next-step/callback effects.
func (b *RedisBackend) AdvanceWorkflow(
	ctx context.Context,
	workflowID, jobID string,
	result json.RawMessage,
	failed bool,
) error {
	_, err := b.advanceWorkflowJob(ctx, workflowID, jobID, result, failed)
	return err
}

func (b *RedisBackend) advanceWorkflowJob(
	ctx context.Context,
	workflowID, jobID string,
	result json.RawMessage,
	failed bool,
) (bool, error) {
	step, err := b.client.HGet(ctx, jobKey(jobID), "workflow_step").Result()
	if err == goredis.Nil {
		step = "0"
	} else if err != nil {
		return false, fmt.Errorf("read workflow step: %w", err)
	}
	failedFlag := "0"
	if failed {
		failedFlag = "1"
	}

	response, err := advanceWorkflowScript.Run(ctx, b.client, nil,
		workflowID,
		jobID,
		failedFlag,
		step,
		string(result),
		core.NowFormatted(),
		core.NewUUIDv7(),
		core.NewUUIDv7(),
		core.NewUUIDv7(),
		core.NewUUIDv7(),
	).Result()
	if err != nil {
		return false, fmt.Errorf("advance workflow: %w", err)
	}
	statusCode, data := parseLuaResult(response)
	if statusCode == luaStatusNotFound {
		return false, nil
	}
	if statusCode != luaStatusOK || len(data) == 0 {
		return false, fmt.Errorf("advance workflow: unexpected script result %v", response)
	}
	action, _ := data[0].(string)
	applied := action != "already_applied" && action != "not_running"
	drained, drainErr := b.drainWorkflowEffects(ctx, workflowID)
	return applied || drained, drainErr
}

// DrainWorkflowEffects recovers durable workflow outcomes and dispatch effects.
// It is safe to run concurrently and repeatedly.
func (b *RedisBackend) DrainWorkflowEffects(ctx context.Context) error {
	var drainErrors []error
	outcomes, err := b.client.HGetAll(ctx, workflowPendingOutcomesKey()).Result()
	if err != nil {
		drainErrors = append(drainErrors, fmt.Errorf("list pending workflow outcomes: %w", err))
	} else {
		jobIDs := make([]string, 0, len(outcomes))
		for jobID := range outcomes {
			jobIDs = append(jobIDs, jobID)
		}
		sort.Strings(jobIDs)
		for _, jobID := range jobIDs {
			if _, outcomeErr := b.drainWorkflowOutcome(ctx, jobID, outcomes[jobID]); outcomeErr != nil {
				drainErrors = append(drainErrors, outcomeErr)
			}
		}
	}

	workflowIDs, err := b.client.SMembers(ctx, workflowPendingEffectsKey()).Result()
	if err != nil {
		drainErrors = append(drainErrors, fmt.Errorf("list pending workflow effects: %w", err))
	} else {
		sort.Strings(workflowIDs)
		for _, workflowID := range workflowIDs {
			if _, effectErr := b.drainWorkflowEffects(ctx, workflowID); effectErr != nil {
				drainErrors = append(drainErrors, effectErr)
			}
		}
	}
	return errors.Join(drainErrors...)
}

func (b *RedisBackend) drainWorkflowOutcome(
	ctx context.Context,
	jobID, outcome string,
) (bool, error) {
	job, err := b.Info(ctx, jobID)
	if err != nil {
		return false, fmt.Errorf("load pending workflow outcome job %q: %w", jobID, err)
	}
	failed := outcome == core.StateCancelled || outcome == core.StateDiscarded
	applied, err := b.advanceWorkflowJob(ctx, job.WorkflowID, jobID, job.Result, failed)
	if err != nil {
		return false, err
	}
	if err := b.client.HDel(ctx, workflowPendingOutcomesKey(), jobID).Err(); err != nil {
		return applied, fmt.Errorf("complete workflow outcome %q: %w", jobID, err)
	}
	return true, nil
}

func (b *RedisBackend) recoverWorkflowOutcome(ctx context.Context, jobID string) (bool, error) {
	outcome, err := b.client.HGet(ctx, workflowPendingOutcomesKey(), jobID).Result()
	if err == goredis.Nil {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read pending workflow outcome: %w", err)
	}
	return b.drainWorkflowOutcome(ctx, jobID, outcome)
}

func (b *RedisBackend) drainWorkflowEffects(
	ctx context.Context,
	workflowID string,
) (bool, error) {
	effects, err := b.client.HGetAll(ctx, workflowEffectsKey(workflowID)).Result()
	if err != nil {
		return false, fmt.Errorf("read workflow effects: %w", err)
	}
	if len(effects) == 0 {
		if err := b.client.SRem(ctx, workflowPendingEffectsKey(), workflowID).Err(); err != nil {
			return false, err
		}
		return false, nil
	}
	workflow, err := b.client.HGetAll(ctx, workflowKey(workflowID)).Result()
	if err != nil || len(workflow) == 0 {
		return false, fmt.Errorf("read workflow %q for effects: %w", workflowID, err)
	}

	fields := make([]string, 0, len(effects))
	for field := range effects {
		fields = append(fields, field)
	}
	sort.Strings(fields)

	drained := false
	var effectErrors []error
	for _, field := range fields {
		job, track, buildErr := b.workflowEffectJob(ctx, workflowID, workflow, field, effects[field])
		if buildErr != nil {
			effectErrors = append(effectErrors, buildErr)
			continue
		}
		if dispatchErr := b.dispatchWorkflowEffect(ctx, job); dispatchErr != nil {
			effectErrors = append(effectErrors, dispatchErr)
			continue
		}
		trackFlag := "0"
		if track {
			trackFlag = "1"
		}
		if _, completeErr := completeWorkflowEffectScript.Run(
			ctx,
			b.client,
			nil,
			workflowID,
			field,
			job.ID,
			trackFlag,
		).Result(); completeErr != nil {
			effectErrors = append(effectErrors, fmt.Errorf("complete workflow effect %q: %w", field, completeErr))
			continue
		}
		drained = true
	}
	return drained, errors.Join(effectErrors...)
}

func (b *RedisBackend) workflowEffectJob(
	ctx context.Context,
	workflowID string,
	workflow map[string]string,
	field, jobID string,
) (*core.Job, bool, error) {
	if strings.HasPrefix(field, "chain:") {
		step, err := strconv.Atoi(strings.TrimPrefix(field, "chain:"))
		if err != nil {
			return nil, false, fmt.Errorf("invalid chain effect %q", field)
		}
		var definitions []core.WorkflowJobRequest
		if err := json.Unmarshal([]byte(workflow["job_defs"]), &definitions); err != nil {
			return nil, false, fmt.Errorf("decode workflow definitions: %w", err)
		}
		if step < 0 || step >= len(definitions) {
			return nil, false, fmt.Errorf("chain effect step %d is out of range", step)
		}
		job := workflowJobToJob(definitions[step], workflowID, step)
		job.ID = jobID
		results, err := b.client.HGetAll(ctx, workflowKey(workflowID)+":results").Result()
		if err != nil {
			return nil, false, fmt.Errorf("read workflow results: %w", err)
		}
		for index := 0; index < step; index++ {
			if result, ok := results[strconv.Itoa(index)]; ok {
				job.ParentResults = append(job.ParentResults, json.RawMessage(result))
			}
		}
		return job, true, nil
	}

	if strings.HasPrefix(field, "callback:") {
		var callbacks core.WorkflowCallbacks
		if err := json.Unmarshal([]byte(workflow["callbacks"]), &callbacks); err != nil {
			return nil, false, fmt.Errorf("decode workflow callbacks: %w", err)
		}
		var callback *core.WorkflowCallback
		switch strings.TrimPrefix(field, "callback:") {
		case "on_complete":
			callback = callbacks.OnComplete
		case "on_success":
			callback = callbacks.OnSuccess
		case "on_failure":
			callback = callbacks.OnFailure
		}
		if callback == nil {
			return nil, false, fmt.Errorf("workflow callback effect %q has no definition", field)
		}
		job := &core.Job{ID: jobID, Type: callback.Type, Args: callback.Args, Queue: "default"}
		applyStoredEnqueueOptions(job, callback.Options)
		return job, false, nil
	}
	return nil, false, fmt.Errorf("unknown workflow effect %q", field)
}

func (b *RedisBackend) dispatchWorkflowEffect(ctx context.Context, expected *core.Job) error {
	_, err := b.Push(ctx, expected)
	if err == nil {
		return nil
	}
	var ojsErr *core.OJSError
	if !errors.As(err, &ojsErr) || ojsErr.Code != core.ErrCodeDuplicate {
		return fmt.Errorf("dispatch workflow effect %q: %w", expected.ID, err)
	}
	existing, infoErr := b.Info(ctx, expected.ID)
	if infoErr != nil {
		return fmt.Errorf("reconcile workflow effect %q: %w", expected.ID, infoErr)
	}
	if existing.Type != expected.Type || existing.Queue != expected.Queue ||
		existing.WorkflowID != expected.WorkflowID || existing.WorkflowStep != expected.WorkflowStep ||
		!bytes.Equal(existing.Args, expected.Args) {
		return fmt.Errorf("workflow effect job ID %q belongs to a different job", expected.ID)
	}
	return nil
}

func applyStoredEnqueueOptions(job *core.Job, options *core.EnqueueOptions) {
	if options == nil {
		return
	}
	if options.Queue != "" {
		job.Queue = options.Queue
	}
	job.Priority = options.Priority
	job.TimeoutMs = options.TimeoutMs
	job.Tags = append([]string(nil), options.Tags...)
	job.VisibilityTimeoutMs = options.VisibilityTimeoutMs
	job.RateLimit = options.RateLimit
	if options.ScheduledAt != "" {
		job.ScheduledAt = options.ScheduledAt
	} else if options.DelayUntil != "" {
		job.ScheduledAt = options.DelayUntil
	}
	job.ExpiresAt = options.ExpiresAt
	if len(options.Metadata) > 0 {
		job.Meta = append(json.RawMessage(nil), options.Metadata...)
	}
	job.Retry = options.RetryPolicy
	if job.Retry == nil {
		job.Retry = options.Retry
	}
	if job.Retry != nil {
		maxAttempts := job.Retry.MaxAttempts
		job.MaxAttempts = &maxAttempts
	}
	job.Unique = options.Unique
}
