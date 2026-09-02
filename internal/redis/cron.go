package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
)

// newCronParser creates a standard cron parser with the fields we support.
func newCronParser() cron.Parser {
	return cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
}

// parseCronScheduleTZ parses a cron expression, honoring an optional timezone.
// The timezone is applied via robfig/cron's CRON_TZ= prefix; if the prefixed
// form fails to parse (e.g. for @descriptor expressions) it falls back to the
// bare expression. Both registration and next-run recomputation route through
// this helper so a cron's timezone is applied consistently across every fire.
func parseCronScheduleTZ(parser cron.Parser, expr, timezone string) (cron.Schedule, error) {
	if timezone != "" {
		loc, err := time.LoadLocation(timezone)
		if err != nil {
			return nil, err
		}
		if schedule, perr := parser.Parse("CRON_TZ=" + loc.String() + " " + expr); perr == nil {
			return schedule, nil
		}
	}
	return parser.Parse(expr)
}

// RegisterCron registers a cron job.
func (b *RedisBackend) RegisterCron(ctx context.Context, cronJob *core.CronJob) (*core.CronJob, error) {
	// Use Expression field (or fall back to Schedule)
	expr := cronJob.Expression
	if expr == "" {
		expr = cronJob.Schedule
	}

	parser := newCronParser()

	// Validate the timezone up front so callers get a precise error message.
	if cronJob.Timezone != "" {
		if _, locErr := time.LoadLocation(cronJob.Timezone); locErr != nil {
			return nil, core.NewInvalidRequestError(
				fmt.Sprintf("Invalid timezone: %s", cronJob.Timezone),
				map[string]any{"timezone": cronJob.Timezone},
			)
		}
	}

	schedule, err := parseCronScheduleTZ(parser, expr, cronJob.Timezone)
	if err != nil {
		return nil, core.NewInvalidRequestError(
			fmt.Sprintf("Invalid cron expression: %s", expr),
			map[string]any{"expression": expr, "error": err.Error()},
		)
	}

	now := time.Now()
	cronJob.CreatedAt = core.FormatTime(now)
	cronJob.NextRunAt = core.FormatTime(schedule.Next(now))
	cronJob.Schedule = expr
	cronJob.Expression = expr

	if cronJob.Queue == "" {
		cronJob.Queue = "default"
	}
	if cronJob.OverlapPolicy == "" {
		cronJob.OverlapPolicy = "allow"
	}
	cronJob.Enabled = true

	data, err := json.Marshal(cronJob)
	if err != nil {
		return nil, fmt.Errorf("marshal cron job: %w", err)
	}
	pipe := b.client.Pipeline()
	pipe.Set(ctx, cronKey(cronJob.Name), string(data), 0)
	pipe.SAdd(ctx, cronNamesKey(), cronJob.Name)
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("register cron: %w", err)
	}

	return cronJob, nil
}

// ListCron lists all registered cron jobs.
func (b *RedisBackend) ListCron(ctx context.Context) ([]*core.CronJob, error) {
	names, err := b.client.SMembers(ctx, cronNamesKey()).Result()
	if err != nil {
		return nil, err
	}

	sort.Strings(names)
	var crons []*core.CronJob
	for _, name := range names {
		data, err := b.client.Get(ctx, cronKey(name)).Result()
		if err != nil {
			continue
		}
		var cj core.CronJob
		if err := json.Unmarshal([]byte(data), &cj); err == nil {
			crons = append(crons, &cj)
		}
	}
	return crons, nil
}

// DeleteCron removes a cron job and returns it.
func (b *RedisBackend) DeleteCron(ctx context.Context, name string) (*core.CronJob, error) {
	data, err := b.client.Get(ctx, cronKey(name)).Result()
	if err != nil {
		return nil, core.NewNotFoundError("Cron job", name)
	}

	var cj core.CronJob
	if err := json.Unmarshal([]byte(data), &cj); err != nil {
		return nil, fmt.Errorf("unmarshal cron job %s: %w", name, err)
	}

	pipe := b.client.Pipeline()
	pipe.Del(ctx, cronKey(name))
	pipe.SRem(ctx, cronNamesKey(), name)
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("delete cron: %w", err)
	}

	return &cj, nil
}

// FireCronJobs checks cron schedules and fires due jobs.
func (b *RedisBackend) FireCronJobs(ctx context.Context) error {
	names, err := b.client.SMembers(ctx, cronNamesKey()).Result()
	if err != nil {
		return err
	}

	now := time.Now()
	parser := newCronParser()

	for _, name := range names {
		b.processDueCronJob(ctx, name, now, parser)
	}

	return nil
}

// processDueCronJob evaluates a single cron job and fires it if due. Firing is
// guarded by a per-tick leader-election lock so multiple server instances do
// not double-fire, and it respects the "skip" overlap policy.
func (b *RedisBackend) processDueCronJob(ctx context.Context, name string, now time.Time, parser cron.Parser) {
	data, err := b.client.Get(ctx, cronKey(name)).Result()
	if err != nil {
		return
	}

	var cronJob core.CronJob
	if err := json.Unmarshal([]byte(data), &cronJob); err != nil {
		return
	}

	if cronJob.NextRunAt == "" {
		return
	}

	nextRun, err := time.Parse(core.TimeFormat, cronJob.NextRunAt)
	if err != nil || now.Before(nextRun) {
		return
	}

	// Leader election with SET NX
	lockKey := fmt.Sprintf("ojs:cron_lock:%s:%d", name, nextRun.Unix())
	//nolint:staticcheck // SA1019: SetNX is the correct atomic primitive for cron leader-election; the Set+NX replacement changes the bool acquisition contract.
	acquired, err := b.client.SetNX(ctx, lockKey, "1", CronLockTTL).Result()
	if err != nil || !acquired {
		return
	}

	// Check overlap policy
	if cronJob.OverlapPolicy == "skip" && b.shouldSkipCronFiring(ctx, name) {
		b.updateCronNextRun(ctx, name, &cronJob, parser, now)
		return
	}

	// Fire the cron job
	created, pushErr := b.Push(ctx, cronTemplateJob(&cronJob))
	if pushErr != nil {
		slog.Error("cron: error firing job", "name", name, "error", pushErr)
		return
	}

	// Track the instance for overlap checking
	if cronJob.OverlapPolicy == "skip" {
		if err := b.client.Set(ctx, cronInstanceKey(name), created.ID, 0).Err(); err != nil {
			slog.Error("cron: error tracking instance", "name", name, "error", err)
		}
	}

	b.updateCronNextRun(ctx, name, &cronJob, parser, now)
}

// cronTemplateJob builds the job to enqueue from a cron job's template,
// defaulting the queue and applying the cron visibility timeout.
func cronTemplateJob(cronJob *core.CronJob) *core.Job {
	var jobType string
	var args json.RawMessage
	var queue string
	if cronJob.JobTemplate != nil {
		jobType = cronJob.JobTemplate.Type
		args = cronJob.JobTemplate.Args
		if cronJob.JobTemplate.Options != nil {
			queue = cronJob.JobTemplate.Options.Queue
		}
	}
	if queue == "" {
		queue = "default"
	}

	cronVisTimeout := CronVisibilityTimeoutMs
	return &core.Job{
		Type:                jobType,
		Args:                args,
		Queue:               queue,
		VisibilityTimeoutMs: &cronVisTimeout,
	}
}

// shouldSkipCronFiring checks if a cron job should be skipped due to overlap policy.
func (b *RedisBackend) shouldSkipCronFiring(ctx context.Context, name string) bool {
	instanceJobID, err := b.client.Get(ctx, cronInstanceKey(name)).Result()
	if err != nil || instanceJobID == "" {
		return false
	}
	jobState, stateErr := b.client.HGet(ctx, jobKey(instanceJobID), "state").Result()
	return stateErr == nil && !core.IsTerminalState(jobState)
}

// updateCronNextRun updates the next run time for a cron job.
func (b *RedisBackend) updateCronNextRun(ctx context.Context, name string, cronJob *core.CronJob, parser cron.Parser, now time.Time) {
	expr := cronJob.Expression
	if expr == "" {
		expr = cronJob.Schedule
	}
	schedule, err := parseCronScheduleTZ(parser, expr, cronJob.Timezone)
	if err != nil {
		slog.Error("cron: error parsing expression", "name", name, "error", err)
		return
	}
	cronJob.LastRunAt = core.FormatTime(now)
	cronJob.NextRunAt = core.FormatTime(schedule.Next(now))
	cronData, marshalErr := json.Marshal(cronJob)
	if marshalErr != nil {
		slog.Error("cron: error marshaling job", "name", name, "error", marshalErr)
		return
	}
	if err := b.client.Set(ctx, cronKey(name), string(cronData), 0).Err(); err != nil {
		slog.Error("cron: error updating next run", "name", name, "error", err)
	}
}
