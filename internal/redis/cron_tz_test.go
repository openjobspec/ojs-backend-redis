package redis

import (
	"testing"
	"time"
)

// TestParseCronScheduleTZ verifies the shared parser honors an explicit
// timezone. Both RegisterCron and updateCronNextRun route through this helper,
// so this is the regression guard for recurring cron jobs previously losing
// their timezone after the first fire (next-run was recomputed in server-local
// time instead of the configured zone).
func TestParseCronScheduleTZ(t *testing.T) {
	parser := newCronParser()
	// A fixed reference instant in January (EST = UTC-5, no DST ambiguity).
	from := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

	t.Run("timezone honored", func(t *testing.T) {
		sched, err := parseCronScheduleTZ(parser, "0 9 * * *", "America/New_York")
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		// 09:00 America/New_York (EST) == 14:00 UTC.
		got := sched.Next(from).UTC()
		want := time.Date(2024, 1, 1, 14, 0, 0, 0, time.UTC)
		if !got.Equal(want) {
			t.Errorf("next run = %s, want %s (timezone not applied)", got, want)
		}
	})

	t.Run("no timezone uses expression as-is", func(t *testing.T) {
		sched, err := parseCronScheduleTZ(parser, "0 9 * * *", "")
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		got := sched.Next(from).UTC()
		want := time.Date(2024, 1, 1, 9, 0, 0, 0, time.UTC)
		if !got.Equal(want) {
			t.Errorf("next run = %s, want %s", got, want)
		}
	})

	t.Run("descriptor expression with timezone falls back cleanly", func(t *testing.T) {
		sched, err := parseCronScheduleTZ(parser, "@daily", "America/New_York")
		if err != nil {
			t.Fatalf("parse @daily: %v", err)
		}
		if sched.Next(from).IsZero() {
			t.Error("expected a valid next run for @daily")
		}
	})

	t.Run("invalid timezone errors", func(t *testing.T) {
		if _, err := parseCronScheduleTZ(parser, "0 9 * * *", "Not/AZone"); err == nil {
			t.Error("expected error for invalid timezone")
		}
	})
}
