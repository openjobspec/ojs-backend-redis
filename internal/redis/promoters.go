package redis

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
)

// PromoteScheduled moves due scheduled jobs to their available queues using an atomic Lua script.
func (b *RedisBackend) PromoteScheduled(ctx context.Context) error {
	now := time.Now()
	_, err := promoteScript.Run(ctx, b.client,
		[]string{scheduledKey()},
		strconv.FormatInt(now.UnixMilli(), 10),
		core.FormatTime(now),
	).Result()
	if err != nil {
		return fmt.Errorf("promote scheduled: %w", err)
	}
	return nil
}

// PromoteRetries moves due retry jobs to their available queues using an atomic Lua script.
func (b *RedisBackend) PromoteRetries(ctx context.Context) error {
	now := time.Now()
	_, err := promoteScript.Run(ctx, b.client,
		[]string{retryKey()},
		strconv.FormatInt(now.UnixMilli(), 10),
		core.FormatTime(now),
	).Result()
	if err != nil {
		return fmt.Errorf("promote retries: %w", err)
	}
	return nil
}

// RequeueStalled finds and requeues jobs that exceeded their visibility timeout
// using per-job atomic Lua scripts.
func (b *RedisBackend) RequeueStalled(ctx context.Context) error {
	// Get all known queues
	queues, err := b.client.SMembers(ctx, queuesKey()).Result()
	if err != nil {
		return err
	}

	now := time.Now()
	nowMs := strconv.FormatInt(now.UnixMilli(), 10)
	nowFormatted := core.FormatTime(now)
	var recoveryErrors []error

	for _, queue := range queues {
		activeJobs, err := b.client.SMembers(ctx, queueActiveKey(queue)).Result()
		if err != nil {
			recoveryErrors = append(recoveryErrors, fmt.Errorf("list active jobs for %q: %w", queue, err))
			continue
		}

		for _, jobID := range activeJobs {
			result, err := requeueStalledScript.Run(ctx, b.client, nil,
				jobID, queue, nowFormatted, nowMs,
			).Result()
			if err != nil {
				recoveryErrors = append(recoveryErrors, fmt.Errorf("recover stalled job %q: %w", jobID, err))
				continue
			}
			statusCode, data := parseLuaResult(result)
			if statusCode != luaStatusOK || len(data) < 2 {
				continue
			}
			action, _ := data[0].(string)
			attempt, _ := data[1].(string)
			if eventErr := b.RecordEvent(ctx, core.NewHistoryEvent(
				jobID,
				core.HistoryEventAttemptFailed,
				core.SystemActor(),
				map[string]any{
					"attempt":    attempt,
					"will_retry": action == "requeued",
					"error":      "visibility timeout",
				},
			)); eventErr != nil {
				slog.Warn("failed to record visibility-timeout event", "job_id", jobID, "error", eventErr)
			}
			if action == "discarded" {
				if _, workflowErr := b.recoverWorkflowOutcome(ctx, jobID); workflowErr != nil {
					recoveryErrors = append(recoveryErrors,
						fmt.Errorf("advance workflow for timed-out job %q: %w", jobID, workflowErr))
				}
			}
		}
	}

	return errors.Join(recoveryErrors...)
}
