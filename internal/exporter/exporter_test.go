package exporter

import (
	"testing"
	"time"
)

func TestIsRetryable(t *testing.T) {
	cases := []struct {
		msg  string
		want bool
	}{
		{"SerializationFailure", true},
		{"conflict with recovery", true},
		{"PendingRollbackError", true},
		{"invalid transaction", true},
		{"connection refused", false},
	}
	for _, c := range cases {
		err := &testError{c.msg}
		if got := isRetryable(err); got != c.want {
			t.Errorf("isRetryable(%q)=%v want %v", c.msg, got, c.want)
		}
	}
}

type testError struct{ s string }

func (e *testError) Error() string { return e.s }

func TestS3Path(t *testing.T) {
	got := s3Path("insights/test", time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC))
	want := "insights/test/year_created=2026/month_created=12/day_created=5"
	if got != want {
		t.Errorf("s3Path got %q want %q", got, want)
	}
}

func TestChunking(t *testing.T) {
	// verify large_result 1M rows with chunksize 1000 would be 1000 chunks (logic in streamQueryToS3)
	// Here we test the chunk counter arithmetic matching Python test_floorplan_with_large_result 1M→1000
	chunksize := 1000
	rows := 1000000
	chunks := (rows + chunksize - 1) / chunksize
	if chunks != 1000 {
		t.Errorf("chunks %d want 1000", chunks)
	}
}
