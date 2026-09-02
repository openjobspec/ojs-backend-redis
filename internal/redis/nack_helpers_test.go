package redis

import (
	"encoding/json"
	"testing"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
)

func boolPtr(b bool) *bool { return &b }

func TestIsNackNonRetryable(t *testing.T) {
	cases := []struct {
		name   string
		jobErr *core.JobError
		policy *core.RetryPolicy
		want   bool
	}{
		{"nil error and policy", nil, nil, false},
		{"explicit retryable=false", &core.JobError{Retryable: boolPtr(false)}, nil, true},
		{"explicit retryable=true", &core.JobError{Retryable: boolPtr(true)}, nil, false},
		{"no policy no flag", &core.JobError{Message: "boom"}, nil, false},
		{
			"pattern matches type",
			&core.JobError{Type: "fatal.error"},
			&core.RetryPolicy{NonRetryableErrors: []string{"fatal.error"}},
			true,
		},
		{
			"pattern matches message",
			&core.JobError{Message: "permanent failure"},
			&core.RetryPolicy{NonRetryableErrors: []string{"permanent failure"}},
			true,
		},
		{
			"pattern no match",
			&core.JobError{Type: "transient"},
			&core.RetryPolicy{NonRetryableErrors: []string{"fatal"}},
			false,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := isNackNonRetryable(c.jobErr, c.policy); got != c.want {
				t.Errorf("isNackNonRetryable = %v, want %v", got, c.want)
			}
		})
	}
}

func TestNackExhaustionPolicy(t *testing.T) {
	if got := nackExhaustionPolicy(nil); got != "discard" {
		t.Errorf("nil policy = %q, want discard", got)
	}
	if got := nackExhaustionPolicy(&core.RetryPolicy{}); got != "discard" {
		t.Errorf("empty policy = %q, want discard", got)
	}
	if got := nackExhaustionPolicy(&core.RetryPolicy{OnExhaustion: "dead_letter"}); got != "dead_letter" {
		t.Errorf("policy = %q, want dead_letter", got)
	}
}

func TestBuildNackErrorJSON(t *testing.T) {
	if b, err := buildNackErrorJSON(nil, 0); b != nil || err != nil {
		t.Errorf("nil error should yield (nil, nil), got (%s, %v)", b, err)
	}

	b, err := buildNackErrorJSON(&core.JobError{
		Message:   "boom",
		Type:      "app.error",
		Retryable: boolPtr(false),
	}, 2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var obj map[string]any
	if err := json.Unmarshal(b, &obj); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if obj["message"] != "boom" || obj["type"] != "app.error" {
		t.Errorf("unexpected error object: %v", obj)
	}
	if obj["attempt"].(float64) != 2 {
		t.Errorf("attempt = %v, want 2", obj["attempt"])
	}
	if obj["retryable"].(bool) != false {
		t.Errorf("retryable = %v, want false", obj["retryable"])
	}
}
