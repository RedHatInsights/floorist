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

	return RunWithClients(ctx, s3Client, dbClient, entries)
}

func RunWithClients(ctx context.Context, s3c S3Uploader, dbc DBQuerier, entries []FloorplanEntry) error {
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
		if err := dumpEntry(ctx, s3c, dbc, e, chunksize, i+1); err != nil {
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

// S3Uploader is interface for S3 operations to allow mocking (S3Client implements)
type DBQuerier interface {
	Ping(ctx context.Context) error
	Query(ctx context.Context, sql string) (Rows, error)
	Close(ctx context.Context)
}

type Rows interface {
	Next() bool
	Values() ([]any, error)
	FieldDescriptions() []FieldDesc
	Close()
	Err() error
}

type FieldDesc struct {
	Name        string
	DataTypeOID uint32
}

type S3Uploader interface {
	Bucket() string
	Verify(ctx context.Context) error
	Cleanup(ctx context.Context, target string) error
	PutEmptyMarker(ctx context.Context, path string) error
	UploadParquet(ctx context.Context, target string, rows [][]any) error
	UploadParquetTyped(ctx context.Context, target string, oids []uint32, rows [][]any) error
}

func dumpEntry(ctx context.Context, s3c S3Uploader, dbc DBQuerier, e FloorplanEntry, chunksize, dumpNo int) error {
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

// streamQueryToS3 streams rows via pgx rows.Next() -> parquet batches with efficient S3 streaming
func streamQueryToS3(ctx context.Context, s3c S3Uploader, dbc DBQuerier, query, target, path string, chunksize int) error {
	if err := dbc.Ping(ctx); err != nil {
		return err
	}
	if err := s3c.Verify(ctx); err != nil {
		return err
	}
	rows, err := dbc.Query(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	fds := rows.FieldDescriptions()
	oids := make([]uint32, len(fds))
	for i, fd := range fds {
		oids[i] = fd.DataTypeOID
	}
	chunk := make([][]any, 0, max(1, chunksize)) //nolint:goconst
	rowCount := 0
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return err
		}
		chunk = append(chunk, vals)
		rowCount++
		if chunksize > 0 && len(chunk) >= chunksize {
			if err := writeParquetChunkTyped(ctx, s3c, oids, chunk, target, path); err != nil {
				return err
			}
			chunk = chunk[:0]
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(chunk) > 0 || rowCount == 0 {
		if err := writeParquetChunkTyped(ctx, s3c, oids, chunk, target, path); err != nil {
			return err
		}
	}
	return nil
}

func writeParquetChunk(ctx context.Context, s3c S3Uploader, rows [][]any, target, path string) error {
	if len(rows) == 0 {
		return s3c.PutEmptyMarker(ctx, path)
	}
	// Streaming chunk: OID→arrow typed parquet via UploadParquetTyped (colN string fallback)
	return s3c.UploadParquet(ctx, target, rows)
}

func writeParquetChunkTyped(ctx context.Context, s3c S3Uploader, oids []uint32, rows [][]any, target, path string) error {
	if len(rows) == 0 {
		return s3c.PutEmptyMarker(ctx, path)
	}
	return s3c.UploadParquetTyped(ctx, target, oids, rows)
}
