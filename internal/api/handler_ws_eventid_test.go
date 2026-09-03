package api

import "testing"

// TestFormatEventID verifies event IDs are unique and non-truncating.
// Regression test for a previous 4-digit zero-padded formatter that wrapped
// (and collided) once the monotonic counter exceeded 9999.
func TestFormatEventID(t *testing.T) {
	cases := []struct {
		id   uint64
		want string
	}{
		{1, "evt_1"},
		{9999, "evt_9999"},
		{10000, "evt_10000"},
		{12345, "evt_12345"},
		{1 << 40, "evt_1099511627776"},
	}
	for _, c := range cases {
		if got := formatEventID(c.id); got != c.want {
			t.Errorf("formatEventID(%d) = %q, want %q", c.id, got, c.want)
		}
	}
}

// TestFormatEventIDUnique ensures distinct counter values never collide,
// including across the former 4-digit truncation boundary.
func TestFormatEventIDUnique(t *testing.T) {
	seen := make(map[string]uint64, 20005)
	for id := uint64(0); id <= 20003; id++ {
		got := formatEventID(id)
		if prev, dup := seen[got]; dup {
			t.Fatalf("formatEventID collision: id %d and %d both produced %q", prev, id, got)
		}
		seen[got] = id
	}
}
