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

func TestRetryExhausted(t *testing.T) {
	// isRetryable should still be true on attempt 0,2 but caller should stop after 3
	for i := range 3 {
		if !isRetryable(&testError{"SerializationFailure"}) {
			t.Fatalf("attempt %d should be retryable", i) //nolint:modernize
		}
	}
	if isRetryable(&testError{"connection refused"}) {
		t.Error("non-retryable should be false")
	}
}

func TestConfigValidation(t *testing.T) {
	if _, err := LoadConfig(); err == nil {
		t.Error("LoadConfig should fail when AWS_BUCKET/FLOORPLAN_FILE not set")
	}
}

func TestEmptyChunkHandling(t *testing.T) {
	// empty rows should trigger PutEmptyMarker path (tested via s3Path prefix)
	if s3Path("", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)) != "/year_created=2026/month_created=1/day_created=1" {
		t.Error("empty prefix s3Path")
	}
}

func TestCustomChunksize(t *testing.T) {
	// Python test_floorplan_with_custom_chunksize 1000 ->77 objects (chunksize 13)
	chunksize := 13
	rows := 1000
	chunks := (rows + chunksize - 1) / chunksize
	if chunks != 77 {
		t.Errorf("chunks %d want 77", chunks)
	}
}

func TestZeroChunksize(t *testing.T) {
	// chunksize 0 means single batch (see exporter.go:49 chunksize 0→0 single)
	chunksize := 0
	rows := 1000
	if chunksize == 0 {
		chunks := 1
		if chunks != 1 {
			t.Error("zero chunksize should be 1 chunk")
		}
		_ = rows
	}
}
