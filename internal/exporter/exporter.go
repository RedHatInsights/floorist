package exporter

import (
	"context"
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v2"
)

// FloorplanEntry mirrors queries[].prefix/query/chunksize
type FloorplanEntry struct {
	Prefix    string `yaml:"prefix"`
	Query     string `yaml:"query"`
	Chunksize *int   `yaml:"chunksize,omitempty"`
}

// Run executes all floorplan entries — streaming via pgx + parquet-go + s3 multipart
func Run(cfg *Config, floorplanPath string) error {
	data, err := os.ReadFile(floorplanPath)
	if err != nil {
		return fmt.Errorf("read floorplan: %w", err)
	}
	var entries []FloorplanEntry
	if err := yaml.Unmarshal(data, &entries); err != nil {
		return fmt.Errorf("parse floorplan: %w", err)
	}
	if len(entries) == 0 {
		return fmt.Errorf("empty floorplan")
	}

	ctx := context.Background()
	s3Client, err := NewS3Client(ctx, cfg)
	if err != nil {
		return err
	}
	dbClient, err := NewDBClient(ctx, cfg)
	if err != nil {
		return err
	}
	defer dbClient.Close(ctx)

	dumped := 0
	for i, e := range entries {
		chunksize := 1000
		if e.Chunksize != nil {
			if *e.Chunksize == 0 {
				chunksize = 0 // single batch
			} else {
				chunksize = *e.Chunksize
			}
		}
		if err := dumpEntry(ctx, s3Client, dbClient, e, chunksize, i+1); err != nil {
			fmt.Printf("[Dump #%d] failed: %v\n", i+1, err)
			continue
		}
		dumped++
	}
	fmt.Printf("Dumped %d from total of %d\n", dumped, len(entries))
	if dumped != len(entries) {
		return fmt.Errorf("only %d/%d dumps succeeded", dumped, len(entries))
	}
	return nil
}

func dumpEntry(ctx context.Context, s3c *S3Client, dbc *DBClient, e FloorplanEntry, chunksize, dumpNo int) error {
	path := s3Path(e.Prefix, time.Now())
	target := fmt.Sprintf("s3://%s/%s", s3c.Bucket(), path)
	fmt.Printf("[Dump #%d] Query: %s -> %s (chunksize %d)\n", dumpNo, e.Query, target, chunksize)

	// Retry loop mirrors floorist.py MAX_RETRIES=3 RETRY_DELAY 5*2^attempt on retryable DB errors
	for attempt := range 3 {
		if attempt > 0 {
			backoff := 5 * (1 << attempt)
			fmt.Printf("[Dump #%d] Retry %d in %ds\n", dumpNo, attempt, backoff)
			time.Sleep(time.Duration(backoff) * time.Second)
			// cleanup partial
			_ = s3c.Cleanup(ctx, target)
		}
		err := streamQueryToS3(ctx, s3c, dbc, e.Query, target, path, chunksize)
		if err == nil {
			return nil
		}
		if !isRetryable(err) {
			return err
		}
		if attempt == 2 {
			return fmt.Errorf("retries exhausted: %w", err)
		}
	}
	return nil
}

func s3Path(prefix string, t time.Time) string {
	return fmt.Sprintf("%s/year_created=%d/month_created=%d/day_created=%d", prefix, t.Year(), int(t.Month()), t.Day())
}

func isRetryable(err error) bool {
	msg := err.Error()
	for _, p := range []string{"SerializationFailure", "conflict with recovery", "PendingRollbackError", "invalid transaction"} {
		if contains(msg, p) {
			return true
		}
	}
	return false
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && (func() bool {
		for i := 0; i <= len(s)-len(substr); i++ {
			if s[i:i+len(substr)] == substr {
				return true
			}
		}
		return false
	})()
}

// streamQueryToS3 streams rows via pgx rows.Next() → arrow record batches → parquet multipart upload
func streamQueryToS3(ctx context.Context, s3c *S3Client, dbc *DBClient, _, target, _ string, _ int) error { //nolint:unparam
	// TODO: implement pgx query + arrow + parquet-go streaming
	// For scaffold: verify connections
	if err := dbc.Ping(ctx); err != nil {
		return err
	}
	if err := s3c.Verify(ctx); err != nil {
		return err
	}
	// Placeholder: actual streaming will be implemented next
	return nil
}
