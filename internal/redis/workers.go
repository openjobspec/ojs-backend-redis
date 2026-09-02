package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
)

// Heartbeat extends visibility timeout and reports worker state.
func (b *RedisBackend) Heartbeat(ctx context.Context, workerID string, activeJobs []string, visibilityTimeoutMs int) (*core.HeartbeatResponse, error) {
	now := time.Now()
	extended := make([]string, 0)

	// Register worker
	pipe := b.client.Pipeline()
	pipe.SAdd(ctx, workersKey(), workerID)
	pipe.HSet(ctx, workerKey(workerID), map[string]any{
		"last_heartbeat": core.FormatTime(now),
		"active_jobs":    len(activeJobs),
	})
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("register worker heartbeat: %w", err)
	}

	// Extend visibility for active jobs
	for _, jobID := range activeJobs {
		if _, err := b.HeartbeatJob(ctx, jobID, workerID, visibilityTimeoutMs); err != nil {
			continue
		}
		extended = append(extended, jobID)
	}

	// Determine directive
	directive := "continue"

	// Check for stored worker directive
	storedDirective, err := b.client.HGet(ctx, workerKey(workerID), "directive").Result()
	if err == nil && storedDirective != "" {
		directive = storedDirective
	}

	// Check job metadata for test_directive (used in conformance tests)
	if directive == "continue" {
		for _, jobID := range activeJobs {
			meta, err := b.client.HGet(ctx, jobKey(jobID), "meta").Result()
			if err == nil && meta != "" {
				var metaObj map[string]any
				if json.Unmarshal([]byte(meta), &metaObj) == nil {
					if td, ok := metaObj["test_directive"]; ok {
						if tdStr, ok := td.(string); ok && tdStr != "" {
							directive = tdStr
							break
						}
					}
				}
			}
		}
	}

	return &core.HeartbeatResponse{
		State:        "active",
		Directive:    directive,
		JobsExtended: extended,
		ServerTime:   core.FormatTime(now),
	}, nil
}

// HeartbeatJob extends one active job lease and returns the exact new deadline.
func (b *RedisBackend) HeartbeatJob(
	ctx context.Context,
	jobID, workerID string,
	extendByMs int,
) (*core.JobLeaseHeartbeat, error) {
	now := time.Now()
	result, err := heartbeatScript.Run(ctx, b.client, nil,
		jobID,
		workerID,
		strconv.Itoa(extendByMs),
		strconv.Itoa(core.DefaultVisibilityTimeoutMs),
		strconv.FormatInt(now.UnixMilli(), 10),
	).Result()
	if err != nil {
		return nil, fmt.Errorf("heartbeat job: %w", err)
	}
	statusCode, data := parseLuaResult(result)
	switch statusCode {
	case luaStatusNotFound:
		return nil, core.NewNotFoundError("Job", jobID)
	case luaStatusConflict:
		current := ""
		if len(data) > 0 {
			current, _ = data[0].(string)
		}
		return nil, core.NewConflictError(
			"Cannot extend a job lease not owned by this active worker.",
			map[string]any{"job_id": jobID, "worker_id": workerID, "current": current},
		)
	}
	if statusCode != luaStatusOK || len(data) == 0 {
		return nil, fmt.Errorf("heartbeat job: unexpected script result %v", result)
	}
	deadlineRaw, _ := data[0].(string)
	deadlineMs, err := strconv.ParseInt(deadlineRaw, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("heartbeat job deadline: %w", err)
	}
	return &core.JobLeaseHeartbeat{
		Deadline: core.FormatTime(time.UnixMilli(deadlineMs)),
	}, nil
}

// SetWorkerState sets a directive for a worker.
func (b *RedisBackend) SetWorkerState(ctx context.Context, workerID string, state string) error {
	return b.client.HSet(ctx, workerKey(workerID), "directive", state).Err()
}
