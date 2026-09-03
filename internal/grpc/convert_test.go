package grpc

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
	ojsv1 "github.com/openjobspec/ojs-proto/gen/go/ojs/v1"
)

func intVal(v int) *int { return &v }

// TestJobToProto guards the refactored core.Job -> proto conversion, ensuring
// scalar, blob, timestamp, retry, and unique fields all round-trip.
func TestJobToProto(t *testing.T) {
	if jobToProto(nil) != nil {
		t.Fatal("jobToProto(nil) should be nil")
	}

	j := &core.Job{
		ID:       "job-1",
		Type:     "test.job",
		Queue:    "q1",
		State:    "active",
		Attempt:  2,
		Priority: intVal(5),
		Args:     json.RawMessage(`["a", 1, true]`),
		Meta:     json.RawMessage(`{"k":"v"}`),
		Result:   json.RawMessage(`{"ok":true}`),
		Retry: &core.RetryPolicy{
			MaxAttempts:        4,
			BackoffCoefficient: 2.0,
			Jitter:             true,
			InitialInterval:    "1s",
			MaxInterval:        "30s",
		},
		Unique: &core.UniquePolicy{
			Keys:   []string{"type", "args"},
			Period: "5m",
		},
	}

	pj := jobToProto(j)
	if pj.Id != "job-1" || pj.Type != "test.job" || pj.Queue != "q1" {
		t.Errorf("scalar fields wrong: %+v", pj)
	}
	if pj.State != ojsv1.JobState_JOB_STATE_ACTIVE {
		t.Errorf("state = %v, want ACTIVE", pj.State)
	}
	if pj.Attempt != 2 || pj.Priority != 5 {
		t.Errorf("attempt/priority = %d/%d, want 2/5", pj.Attempt, pj.Priority)
	}
	if len(pj.Args) != 3 {
		t.Errorf("args len = %d, want 3", len(pj.Args))
	}
	if pj.Meta == nil || pj.Meta.Fields["k"].GetStringValue() != "v" {
		t.Errorf("meta not mapped: %+v", pj.Meta)
	}
	if pj.Result == nil || !pj.Result.Fields["ok"].GetBoolValue() {
		t.Errorf("result not mapped: %+v", pj.Result)
	}
	if pj.RetryPolicy == nil || pj.RetryPolicy.MaxAttempts != 4 {
		t.Fatalf("retry policy not mapped: %+v", pj.RetryPolicy)
	}
	if pj.RetryPolicy.InitialInterval.AsDuration() != time.Second {
		t.Errorf("initial interval = %v, want 1s", pj.RetryPolicy.InitialInterval.AsDuration())
	}
	if pj.UniquePolicy == nil || len(pj.UniquePolicy.Key) != 2 {
		t.Fatalf("unique policy not mapped: %+v", pj.UniquePolicy)
	}
	if pj.UniquePolicy.Period.AsDuration() != 5*time.Minute {
		t.Errorf("unique period = %v, want 5m", pj.UniquePolicy.Period.AsDuration())
	}
}

func TestProtoJobArgs(t *testing.T) {
	if protoJobArgs(nil) != nil {
		t.Error("nil args should yield nil")
	}
	if protoJobArgs(json.RawMessage(`{bad`)) != nil {
		t.Error("invalid args should yield nil")
	}
	got := protoJobArgs(json.RawMessage(`["x", 2]`))
	if len(got) != 2 {
		t.Errorf("args len = %d, want 2", len(got))
	}
}

func TestJSONToProtoStruct(t *testing.T) {
	if jsonToProtoStruct(nil) != nil {
		t.Error("nil should yield nil")
	}
	if jsonToProtoStruct(json.RawMessage(`[1,2]`)) != nil {
		t.Error("non-object should yield nil")
	}
	s := jsonToProtoStruct(json.RawMessage(`{"a":1}`))
	if s == nil || s.Fields["a"].GetNumberValue() != 1 {
		t.Errorf("object not mapped: %+v", s)
	}
}

func TestJobRetryAndUniqueToProto(t *testing.T) {
	if jobRetryToProto(nil) != nil || jobUniqueToProto(nil) != nil {
		t.Error("nil policies should yield nil")
	}
	r := jobRetryToProto(&core.RetryPolicy{MaxAttempts: 3, InitialInterval: "bad"})
	if r == nil || r.MaxAttempts != 3 || r.InitialInterval != nil {
		t.Errorf("retry mapping wrong: %+v", r)
	}
	u := jobUniqueToProto(&core.UniquePolicy{Keys: []string{"type"}})
	if u == nil || len(u.Key) != 1 || u.Period != nil {
		t.Errorf("unique mapping wrong: %+v", u)
	}
}

func TestStreamEventMatches(t *testing.T) {
	ev := &core.JobEvent{Queue: "q1", EventType: "job.completed"}
	if !streamEventMatches(ev, nil, nil) {
		t.Error("empty filters should match")
	}
	if streamEventMatches(ev, map[string]bool{"q2": true}, nil) {
		t.Error("queue filter should exclude q1")
	}
	if !streamEventMatches(ev, map[string]bool{"q1": true}, map[string]bool{"job.completed": true}) {
		t.Error("matching filters should pass")
	}
	if streamEventMatches(ev, nil, map[string]bool{"job.failed": true}) {
		t.Error("type filter should exclude")
	}
}

func TestToStringSet(t *testing.T) {
	set := toStringSet([]string{"a", "b", "a"})
	if len(set) != 2 || !set["a"] || !set["b"] {
		t.Errorf("set = %+v", set)
	}
	if len(toStringSet(nil)) != 0 {
		t.Error("nil should yield empty set")
	}
}

func TestClampInt32(t *testing.T) {
	if clampInt32(5) != 5 {
		t.Error("in-range value should pass through")
	}
	if clampInt32(math.MaxInt32+1) != math.MaxInt32 {
		t.Error("overflow should clamp to MaxInt32")
	}
	if clampInt32(math.MinInt32-1) != math.MinInt32 {
		t.Error("underflow should clamp to MinInt32")
	}
}
