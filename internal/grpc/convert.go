package grpc

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"time"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
	ojsv1 "github.com/openjobspec/ojs-proto/gen/go/ojs/v1"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
)

func clampInt32(v int) int32 {
	switch {
	case v > math.MaxInt32:
		return math.MaxInt32
	case v < math.MinInt32:
		return math.MinInt32
	default:
		return int32(v)
	}
}

var stateToProto = map[string]ojsv1.JobState{
	core.StateScheduled: ojsv1.JobState_JOB_STATE_SCHEDULED,
	core.StateAvailable: ojsv1.JobState_JOB_STATE_AVAILABLE,
	core.StatePending:   ojsv1.JobState_JOB_STATE_PENDING,
	core.StateActive:    ojsv1.JobState_JOB_STATE_ACTIVE,
	core.StateCompleted: ojsv1.JobState_JOB_STATE_COMPLETED,
	core.StateRetryable: ojsv1.JobState_JOB_STATE_RETRYABLE,
	core.StateCancelled: ojsv1.JobState_JOB_STATE_CANCELLED,
	core.StateDiscarded: ojsv1.JobState_JOB_STATE_DISCARDED,
}

var protoToState = map[ojsv1.JobState]string{
	ojsv1.JobState_JOB_STATE_SCHEDULED: core.StateScheduled,
	ojsv1.JobState_JOB_STATE_AVAILABLE: core.StateAvailable,
	ojsv1.JobState_JOB_STATE_PENDING:   core.StatePending,
	ojsv1.JobState_JOB_STATE_ACTIVE:    core.StateActive,
	ojsv1.JobState_JOB_STATE_COMPLETED: core.StateCompleted,
	ojsv1.JobState_JOB_STATE_RETRYABLE: core.StateRetryable,
	ojsv1.JobState_JOB_STATE_CANCELLED: core.StateCancelled,
	ojsv1.JobState_JOB_STATE_DISCARDED: core.StateDiscarded,
}

func jobToProto(job *core.Job) *ojsv1.Job {
	if job == nil {
		return nil
	}

	result := &ojsv1.Job{
		Id:                job.ID,
		Type:              job.Type,
		Queue:             job.Queue,
		State:             stateToProto[job.State],
		Attempt:           clampInt32(job.Attempt),
		Args:              protoJobArgs(job.Args),
		Meta:              jsonToProtoStruct(job.Meta),
		Result:            jsonToProtoStruct(job.Result),
		CreatedAt:         parseRFC3339(job.CreatedAt),
		EnqueuedAt:        parseRFC3339(job.EnqueuedAt),
		ScheduledAt:       parseRFC3339(job.ScheduledAt),
		StartedAt:         parseRFC3339(job.StartedAt),
		CompletedAt:       parseRFC3339(jobTerminalTimestamp(job)),
		ExpiresAt:         parseRFC3339(job.ExpiresAt),
		Timeout:           durationFromMilliseconds(job.TimeoutMs),
		VisibilityTimeout: durationFromMilliseconds(job.VisibilityTimeoutMs),
		Tags:              append([]string(nil), job.Tags...),
		TraceId:           traceIDFromMeta(job.Meta),
		WorkflowId:        job.WorkflowID,
		Specversion:       core.OJSVersion,
		RetryPolicy:       jobRetryToProto(job.Retry),
		UniquePolicy:      jobUniqueToProto(job.Unique),
		Errors:            errorsToProto(job.Errors, job.Error),
	}
	if job.Priority != nil {
		result.Priority = clampInt32(*job.Priority)
	}
	if job.MaxAttempts != nil {
		result.MaxAttempts = clampInt32(*job.MaxAttempts)
	}
	return result
}

func protoJobArgs(raw json.RawMessage) []*structpb.Value {
	if len(raw) == 0 {
		return nil
	}
	var args []any
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil
	}
	out := make([]*structpb.Value, 0, len(args))
	for _, arg := range args {
		value, err := structpb.NewValue(arg)
		if err == nil {
			out = append(out, value)
		}
	}
	return out
}

func jsonToProtoStruct(raw json.RawMessage) *structpb.Struct {
	if len(raw) == 0 {
		return nil
	}
	var object map[string]any
	if err := json.Unmarshal(raw, &object); err != nil {
		return nil
	}
	value, err := structpb.NewStruct(object)
	if err != nil {
		return nil
	}
	return value
}

func jobRetryToProto(retry *core.RetryPolicy) *ojsv1.RetryPolicy {
	if retry == nil {
		return nil
	}
	result := &ojsv1.RetryPolicy{
		MaxAttempts:        clampInt32(retry.MaxAttempts),
		BackoffCoefficient: retry.BackoffCoefficient,
		Jitter:             retry.Jitter,
		NonRetryableErrors: append([]string(nil), retry.NonRetryableErrors...),
		OnExhaustion:       retry.OnExhaustion,
	}
	if duration, err := parseCoreDuration(retry.InitialInterval); err == nil {
		result.InitialInterval = durationpb.New(duration)
	}
	if duration, err := parseCoreDuration(retry.MaxInterval); err == nil {
		result.MaxInterval = durationpb.New(duration)
	}
	return result
}

func jobUniqueToProto(unique *core.UniquePolicy) *ojsv1.UniquePolicy {
	if unique == nil {
		return nil
	}
	dimensions, argsKeys, metaKeys := core.UniquePolicyParts(unique)
	result := &ojsv1.UniquePolicy{
		Key:        append([]string(nil), dimensions...),
		ArgsKeys:   append([]string(nil), argsKeys...),
		MetaKeys:   append([]string(nil), metaKeys...),
		OnConflict: uniqueConflictToProto(unique.OnConflict),
	}
	for _, state := range unique.States {
		if protoState, ok := stateToProto[state]; ok {
			result.States = append(result.States, protoState)
		}
	}
	if duration, err := parseCoreDuration(unique.Period); err == nil {
		result.Period = durationpb.New(duration)
	}
	return result
}

func durationFromMilliseconds(milliseconds *int) *durationpb.Duration {
	if milliseconds == nil || *milliseconds <= 0 {
		return nil
	}
	return durationpb.New(time.Duration(*milliseconds) * time.Millisecond)
}

func parseCoreDuration(value string) (time.Duration, error) {
	if value == "" {
		return 0, fmt.Errorf("duration is empty")
	}
	if duration, err := core.ParseISO8601Duration(value); err == nil {
		return duration, nil
	}
	return time.ParseDuration(value)
}

func jobTerminalTimestamp(job *core.Job) string {
	if job.CompletedAt != "" {
		return job.CompletedAt
	}
	return job.CancelledAt
}

func traceIDFromMeta(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var meta map[string]any
	if err := json.Unmarshal(raw, &meta); err != nil {
		return ""
	}
	traceID, _ := meta["trace_id"].(string)
	return traceID
}

type storedJobError struct {
	Code       string         `json:"code"`
	Type       string         `json:"type"`
	Message    string         `json:"message"`
	Retryable  *bool          `json:"retryable"`
	Attempt    *int           `json:"attempt"`
	OccurredAt string         `json:"occurred_at"`
	Backtrace  string         `json:"backtrace"`
	Details    map[string]any `json:"details"`
}

func errorsToProto(history []json.RawMessage, current json.RawMessage) []*ojsv1.JobError {
	rawErrors := append([]json.RawMessage(nil), history...)
	if len(current) > 0 && (len(rawErrors) == 0 || !sameJSON(rawErrors[len(rawErrors)-1], current)) {
		rawErrors = append(rawErrors, current)
	}
	out := make([]*ojsv1.JobError, 0, len(rawErrors))
	for _, raw := range rawErrors {
		var stored storedJobError
		if json.Unmarshal(raw, &stored) != nil {
			continue
		}
		code := stored.Type
		if code == "" {
			code = stored.Code
		}
		protoError := &ojsv1.JobError{
			Code:      code,
			Message:   stored.Message,
			Backtrace: stored.Backtrace,
		}
		if stored.Retryable != nil {
			protoError.Retryable = *stored.Retryable
		}
		if stored.Attempt != nil {
			protoError.Attempt = clampInt32(*stored.Attempt)
		}
		if stored.OccurredAt != "" {
			protoError.OccurredAt = parseRFC3339(stored.OccurredAt)
		}
		if len(stored.Details) > 0 {
			protoError.Details, _ = structpb.NewStruct(stored.Details)
		}
		if protoError.Code != "" || protoError.Message != "" || protoError.Details != nil {
			out = append(out, protoError)
		}
	}
	return out
}

func sameJSON(left, right json.RawMessage) bool {
	var a, b any
	if json.Unmarshal(left, &a) != nil || json.Unmarshal(right, &b) != nil {
		return string(left) == string(right)
	}
	return reflect.DeepEqual(a, b)
}

func enqueueRequestToJob(req *ojsv1.EnqueueRequest) (*core.Job, error) {
	if req == nil {
		return nil, fmt.Errorf("enqueue request is required")
	}
	return enqueueFieldsToJob(req.Type, req.Args, req.Options, time.Now())
}

func enqueueJobRequestToJob(
	req *ojsv1.BatchJobEntry,
	defaults *ojsv1.EnqueueOptions,
	now time.Time,
) (*core.Job, error) {
	if req == nil {
		return nil, fmt.Errorf("batch job entry is required")
	}
	return enqueueFieldsToJob(req.Type, req.Args, mergeEnqueueOptions(defaults, req.Options), now)
}

func enqueueFieldsToJob(
	jobType string,
	args []*structpb.Value,
	options *ojsv1.EnqueueOptions,
	now time.Time,
) (*core.Job, error) {
	argsJSON, err := json.Marshal(valuesToInterface(args))
	if err != nil {
		return nil, fmt.Errorf("marshal args: %w", err)
	}
	job := &core.Job{
		Type:  jobType,
		Args:  argsJSON,
		Queue: "default",
	}
	if options != nil {
		if err := applyEnqueueOptionsToJob(job, options, now); err != nil {
			return nil, err
		}
	}

	validationOptions := &core.EnqueueOptions{
		Queue:       job.Queue,
		Priority:    job.Priority,
		TimeoutMs:   job.TimeoutMs,
		RetryPolicy: job.Retry,
	}
	if validationErr := core.ValidateEnqueueRequest(&core.EnqueueRequest{
		Type:    job.Type,
		Args:    job.Args,
		Meta:    job.Meta,
		Options: validationOptions,
	}); validationErr != nil {
		return nil, validationErr
	}
	return job, nil
}

func applyEnqueueOptionsToJob(job *core.Job, options *ojsv1.EnqueueOptions, now time.Time) error {
	if err := applyEnqueueRoutingAndTiming(job, options); err != nil {
		return err
	}
	if err := applyEnqueueReliability(job, options, now); err != nil {
		return err
	}
	return applyEnqueueMetadata(job, options)
}

func applyEnqueueRoutingAndTiming(job *core.Job, options *ojsv1.EnqueueOptions) error {
	if options.Queue != "" {
		job.Queue = options.Queue
	}
	if options.Priority != 0 {
		priority := int(options.Priority)
		job.Priority = &priority
	}
	if options.DelayUntil != nil {
		if err := options.DelayUntil.CheckValid(); err != nil {
			return fmt.Errorf("delay_until: %w", err)
		}
		job.ScheduledAt = core.FormatTime(options.DelayUntil.AsTime())
	}
	if options.Timeout != nil {
		timeoutMs, err := positiveDurationMilliseconds("timeout", options.Timeout)
		if err != nil {
			return err
		}
		job.TimeoutMs = &timeoutMs
	}
	return nil
}

func applyEnqueueReliability(job *core.Job, options *ojsv1.EnqueueOptions, now time.Time) error {
	if options.Retry != nil {
		retry, err := protoRetryToCore(options.Retry)
		if err != nil {
			return err
		}
		job.Retry = retry
		maxAttempts := retry.MaxAttempts
		job.MaxAttempts = &maxAttempts
	} else if options.MaxAttempts != 0 {
		if options.MaxAttempts < 0 {
			return fmt.Errorf("max_attempts must be non-negative")
		}
		maxAttempts := int(options.MaxAttempts)
		job.MaxAttempts = &maxAttempts
	}
	if options.Unique != nil {
		unique, err := protoUniqueToCore(options.Unique)
		if err != nil {
			return err
		}
		job.Unique = unique
	}
	if options.Ttl != nil {
		ttl, err := positiveDuration("ttl", options.Ttl)
		if err != nil {
			return err
		}
		job.ExpiresAt = core.FormatTime(now.Add(ttl))
	}
	if options.VisibilityTimeout != nil {
		visibilityMs, err := positiveDurationMilliseconds("visibility_timeout", options.VisibilityTimeout)
		if err != nil {
			return err
		}
		job.VisibilityTimeoutMs = &visibilityMs
	}
	return nil
}

func applyEnqueueMetadata(job *core.Job, options *ojsv1.EnqueueOptions) error {
	if len(options.Tags) > 0 {
		job.Tags = append([]string(nil), options.Tags...)
	}
	meta, err := protoMetadata(options.Meta, options.TraceId)
	if err != nil {
		return fmt.Errorf("marshal meta: %w", err)
	}
	job.Meta = meta
	return nil
}

func protoMetadata(meta *structpb.Struct, traceID string) (json.RawMessage, error) {
	var values map[string]any
	if meta != nil {
		values = meta.AsMap()
	}
	if traceID != "" {
		if values == nil {
			values = make(map[string]any)
		}
		values["trace_id"] = traceID
	}
	if values == nil {
		return nil, nil
	}
	return json.Marshal(values)
}

func mergeEnqueueOptions(defaults, overrides *ojsv1.EnqueueOptions) *ojsv1.EnqueueOptions {
	if defaults == nil && overrides == nil {
		return nil
	}
	merged := &ojsv1.EnqueueOptions{}
	mergeOptionFields(merged, defaults)
	mergeOptionFields(merged, overrides)
	return merged
}

func mergeOptionFields(destination, source *ojsv1.EnqueueOptions) {
	if source == nil {
		return
	}
	if source.Queue != "" {
		destination.Queue = source.Queue
	}
	if source.Priority != 0 {
		destination.Priority = source.Priority
	}
	if source.DelayUntil != nil {
		destination.DelayUntil = source.DelayUntil
	}
	if source.Timeout != nil {
		destination.Timeout = source.Timeout
	}
	if source.Retry != nil {
		destination.Retry = source.Retry
	}
	if source.Unique != nil {
		destination.Unique = source.Unique
	}
	if source.Ttl != nil {
		destination.Ttl = source.Ttl
	}
	if len(source.Tags) > 0 {
		destination.Tags = append([]string(nil), source.Tags...)
	}
	if source.TraceId != "" {
		destination.TraceId = source.TraceId
	}
	if source.Meta != nil {
		destination.Meta = source.Meta
	}
	if source.MaxAttempts != 0 {
		destination.MaxAttempts = source.MaxAttempts
	}
	if source.VisibilityTimeout != nil {
		destination.VisibilityTimeout = source.VisibilityTimeout
	}
}

func protoRetryToCore(retry *ojsv1.RetryPolicy) (*core.RetryPolicy, error) {
	if retry == nil {
		return nil, nil
	}
	if retry.MaxAttempts < 0 {
		return nil, fmt.Errorf("retry.max_attempts must be non-negative")
	}
	if retry.BackoffCoefficient != 0 && retry.BackoffCoefficient < 1 {
		return nil, fmt.Errorf("retry.backoff_coefficient must be at least 1")
	}
	switch retry.OnExhaustion {
	case "", "discard", "dead_letter":
	default:
		return nil, fmt.Errorf("retry.on_exhaustion %q is unsupported", retry.OnExhaustion)
	}

	result := &core.RetryPolicy{
		MaxAttempts:        int(retry.MaxAttempts),
		BackoffCoefficient: retry.BackoffCoefficient,
		Jitter:             retry.Jitter,
		NonRetryableErrors: append([]string(nil), retry.NonRetryableErrors...),
		OnExhaustion:       retry.OnExhaustion,
	}
	var initial, maximum time.Duration
	if retry.InitialInterval != nil {
		duration, err := positiveDuration("retry.initial_interval", retry.InitialInterval)
		if err != nil {
			return nil, err
		}
		initial = duration
		result.InitialInterval = core.FormatISO8601Duration(duration)
	}
	if retry.MaxInterval != nil {
		duration, err := positiveDuration("retry.max_interval", retry.MaxInterval)
		if err != nil {
			return nil, err
		}
		maximum = duration
		result.MaxInterval = core.FormatISO8601Duration(duration)
	}
	if initial > 0 && maximum > 0 && maximum < initial {
		return nil, fmt.Errorf("retry.max_interval must be at least retry.initial_interval")
	}
	return result, nil
}

func protoUniqueToCore(unique *ojsv1.UniquePolicy) (*core.UniquePolicy, error) {
	if unique == nil {
		return nil, nil
	}
	switch unique.OnConflict {
	case ojsv1.UniqueConflictAction_UNIQUE_CONFLICT_ACTION_UNSPECIFIED,
		ojsv1.UniqueConflictAction_UNIQUE_CONFLICT_ACTION_REJECT,
		ojsv1.UniqueConflictAction_UNIQUE_CONFLICT_ACTION_REPLACE,
		ojsv1.UniqueConflictAction_UNIQUE_CONFLICT_ACTION_IGNORE,
		ojsv1.UniqueConflictAction_UNIQUE_CONFLICT_ACTION_REPLACE_EXCEPT_SCHEDULE:
	default:
		return nil, fmt.Errorf("unique.on_conflict contains an unknown value")
	}

	result := &core.UniquePolicy{
		Keys:       append([]string(nil), unique.Key...),
		OnConflict: uniqueConflictFromProto(unique.OnConflict),
	}
	core.SetUniqueSelectors(result, unique.ArgsKeys, unique.MetaKeys)
	for _, state := range unique.States {
		coreState, ok := protoToState[state]
		if !ok {
			return nil, fmt.Errorf("unique.states contains unsupported state %q", state.String())
		}
		result.States = append(result.States, coreState)
	}
	if unique.Period != nil {
		period, err := positiveDuration("unique.period", unique.Period)
		if err != nil {
			return nil, err
		}
		result.Period = core.FormatISO8601Duration(period)
	}
	return result, nil
}

func uniqueConflictFromProto(action ojsv1.UniqueConflictAction) string {
	switch action {
	case ojsv1.UniqueConflictAction_UNIQUE_CONFLICT_ACTION_REPLACE:
		return "replace"
	case ojsv1.UniqueConflictAction_UNIQUE_CONFLICT_ACTION_IGNORE:
		return "ignore"
	case ojsv1.UniqueConflictAction_UNIQUE_CONFLICT_ACTION_REPLACE_EXCEPT_SCHEDULE:
		return "replace_except_schedule"
	default:
		return "reject"
	}
}

func uniqueConflictToProto(action string) ojsv1.UniqueConflictAction {
	switch action {
	case "replace":
		return ojsv1.UniqueConflictAction_UNIQUE_CONFLICT_ACTION_REPLACE
	case "ignore":
		return ojsv1.UniqueConflictAction_UNIQUE_CONFLICT_ACTION_IGNORE
	case "replace_except_schedule":
		return ojsv1.UniqueConflictAction_UNIQUE_CONFLICT_ACTION_REPLACE_EXCEPT_SCHEDULE
	default:
		return ojsv1.UniqueConflictAction_UNIQUE_CONFLICT_ACTION_REJECT
	}
}

func positiveDurationMilliseconds(field string, value *durationpb.Duration) (int, error) {
	duration, err := positiveDuration(field, value)
	if err != nil {
		return 0, err
	}
	milliseconds := duration.Milliseconds()
	if milliseconds == 0 {
		return 0, fmt.Errorf("%s must be at least one millisecond", field)
	}
	if milliseconds > int64(math.MaxInt) {
		return 0, fmt.Errorf("%s exceeds the supported duration", field)
	}
	return int(milliseconds), nil
}

func positiveDuration(field string, value *durationpb.Duration) (time.Duration, error) {
	if value == nil {
		return 0, fmt.Errorf("%s is required", field)
	}
	if err := value.CheckValid(); err != nil {
		return 0, fmt.Errorf("%s: %w", field, err)
	}
	duration := value.AsDuration()
	if duration <= 0 {
		return 0, fmt.Errorf("%s must be positive", field)
	}
	return duration, nil
}

var stateToWorkflowProto = map[string]ojsv1.WorkflowState{
	"running":   ojsv1.WorkflowState_WORKFLOW_STATE_RUNNING,
	"completed": ojsv1.WorkflowState_WORKFLOW_STATE_COMPLETED,
	"failed":    ojsv1.WorkflowState_WORKFLOW_STATE_FAILED,
	"cancelled": ojsv1.WorkflowState_WORKFLOW_STATE_CANCELLED,
}

func workflowToProto(workflow *core.Workflow) *ojsv1.Workflow {
	if workflow == nil {
		return nil
	}
	return &ojsv1.Workflow{
		Id:          workflow.ID,
		Name:        workflow.Name,
		State:       stateToWorkflowProto[workflow.State],
		CreatedAt:   parseRFC3339(workflow.CreatedAt),
		CompletedAt: parseRFC3339(workflow.CompletedAt),
	}
}

func protoToWorkflowRequest(req *ojsv1.CreateWorkflowRequest) *core.WorkflowRequest {
	result := &core.WorkflowRequest{Name: req.Name, Type: "chain"}
	for _, step := range req.Steps {
		converted := core.WorkflowJobRequest{
			Name: step.Id,
			Type: step.Type,
		}
		converted.Args, _ = json.Marshal(valuesToInterface(step.Args))
		result.Steps = append(result.Steps, converted)
	}
	return result
}
