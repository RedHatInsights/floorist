package exporter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"
	"time"

	// The exporter partitions by the local date, and the runtime image (ubi-micro) ships
	// no zoneinfo database. Embedding it keeps `TZ` behaving like it did in the Python
	// image instead of silently falling back to UTC.
	_ "time/tzdata"

	"github.com/jackc/pgx/v5/pgconn"
	"gopkg.in/yaml.v2"
)

const (
	// defaultChunksize is the number of rows per object when a floorplan entry does not
	// set `chunksize`.
	defaultChunksize = 1000

	// maxAttempts is the number of times a single dump is tried (the initial attempt plus
	// two retries), matching the Python exporter's MAX_RETRIES.
	maxAttempts = 3

	// retryBaseDelay is the backoff base: retry 1 waits 5s, retry 2 waits 10s.
	retryBaseDelay = 5 * time.Second

	// sqlstateSerializationFailure and sqlstateDeadlockDetected are the transaction
	// rollback SQLSTATEs worth retrying: the statement failed because of a concurrent
	// transaction, not because of the query itself.
	sqlstateSerializationFailure = "40001"
	sqlstateDeadlockDetected     = "40P01"
)

// FloorplanEntry is one entry of the floorplan YAML:
//
//   - prefix: s3://bucket/key_prefix
//     query: SELECT ...
//     chunksize: 1000
type FloorplanEntry struct {
	Prefix    string `yaml:"prefix"`
	Query     string `yaml:"query"`
	Chunksize *int   `yaml:"chunksize,omitempty"`
}

// SetupLogging configures the default slog logger. Log lines go to stderr so they never
// mix with the machine-readable output of the process, and every line carries a severity
// and a timestamp.
func SetupLogging(level string) {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(strings.ToUpper(strings.TrimSpace(level)))); err != nil {
		lvl = slog.LevelInfo
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lvl})))
}

// Run loads the floorplan, connects to S3 and the database, and dumps every entry.
func Run(ctx context.Context, cfg *Config) error {
	entries, err := LoadFloorplan(cfg.FloorplanFile)
	if err != nil {
		return err
	}

	s3Client, err := NewS3Client(ctx, cfg)
	if err != nil {
		return err
	}
	// Check connectivity once at startup: a bad bucket or endpoint fails the run before
	// the first dump instead of once per entry.
	if err := s3Client.Verify(ctx); err != nil {
		return err
	}

	dbClient, err := NewDBClient(ctx, cfg)
	if err != nil {
		return err
	}
	defer dbClient.Close(ctx)

	return RunWithClients(ctx, s3Client, dbClient, entries)
}

// LoadFloorplan reads and parses the floorplan file.
func LoadFloorplan(path string) ([]FloorplanEntry, error) {
	data, err := os.ReadFile(path) //nolint:gosec // path comes from the deployment configuration
	if err != nil {
		return nil, fmt.Errorf("read floorplan: %w", err)
	}
	var entries []FloorplanEntry
	if err := yaml.Unmarshal(data, &entries); err != nil {
		return nil, fmt.Errorf("parse floorplan %s: %w", path, err)
	}
	return entries, nil
}

// DBQuerier is the database surface the exporter needs.
type DBQuerier interface {
	Ping(ctx context.Context) error
	Query(ctx context.Context, query string, fetchSize int) (Rows, error)
	Close(ctx context.Context)
}

// Rows iterates a result set in fetched batches.
type Rows interface {
	Next() bool
	Values() ([]any, error)
	FieldDescriptions() []FieldDesc
	Close()
	Err() error
}

// FieldDesc describes one result set column.
type FieldDesc struct {
	Name        string
	DataTypeOID uint32
}

// S3Uploader is the S3 surface the exporter needs: housekeeping around a partition plus
// the single parquet write path.
type S3Uploader interface {
	Bucket() string
	Cleanup(ctx context.Context, target string) error
	PutEmptyMarker(ctx context.Context, target string) error
	StreamParquet(ctx context.Context, target string, fields []FieldDesc, iter RowIterator, firstRow []any) error
}

// RowIterator yields result rows. It is implemented by the cursor and by in-memory
// chunks.
type RowIterator interface {
	Next() bool
	Values() ([]any, error)
	Close()
	Err() error
}

// retrySleep is indirected so tests do not have to wait through real backoffs.
var retrySleep = time.Sleep

// RunWithClients dumps every floorplan entry and reports how many succeeded. Entries are
// independent: one failing dump does not stop the others, matching the Python exporter.
func RunWithClients(ctx context.Context, s3c S3Uploader, dbc DBQuerier, entries []FloorplanEntry) error {
	dumped := 0
	for i := range entries {
		if err := dumpEntry(ctx, s3c, dbc, entries[i], i+1); err != nil {
			slog.Error("dump failed", "dump", i+1, "prefix", entries[i].Prefix, "error", err)
			continue
		}
		dumped++
	}
	slog.Info("dumped entries", "dumped", dumped, "total", len(entries))
	if dumped != len(entries) {
		// Non-zero exit only when a dump actually failed. An empty floorplan dumps
		// nothing and is not an error (the Python exporter behaved the same way).
		return fmt.Errorf("%d of %d dumps failed", len(entries)-dumped, len(entries))
	}
	return nil
}

// dumpEntry dumps one floorplan entry, retrying transient database errors.
func dumpEntry(ctx context.Context, s3c S3Uploader, dbc DBQuerier, e FloorplanEntry, dumpNo int) error {
	if strings.TrimSpace(e.Prefix) == "" {
		return errors.New("floorplan entry has no prefix")
	}
	if strings.TrimSpace(e.Query) == "" {
		return errors.New("floorplan entry has no query")
	}

	chunksize := chunksizeFor(e)
	path := s3Path(e.Prefix, time.Now())
	target := fmt.Sprintf("s3://%s/%s", s3c.Bucket(), path)
	slog.Debug("running dump query", "dump", dumpNo, "query", e.Query)

	var lastErr error
	for attempt := range maxAttempts {
		if attempt > 0 {
			// Remove whatever the failed attempt left behind before waiting, so a
			// consumer never sees a partial partition (and never during the backoff).
			if err := s3c.Cleanup(ctx, target); err != nil {
				return fmt.Errorf("cleanup before retry %d: %w", attempt, err)
			}
			delay := retryDelay(attempt)
			slog.Warn("retrying dump", "dump", dumpNo, "attempt", attempt+1, "delay", delay, "error", lastErr)
			retrySleep(delay)
		}
		err := dumpOnce(ctx, s3c, dbc, e.Query, target, chunksize, dumpNo)
		if err == nil {
			slog.Info("dumped", "dump", dumpNo, "prefix", e.Prefix, "chunksize", chunksize)
			return nil
		}
		lastErr = err
		if !isRetryable(err) {
			return err
		}
	}
	return fmt.Errorf("retries exhausted: %w", lastErr)
}

// chunksizeFor mirrors the Python `row.get("chunksize", 1000) or None`: an absent or zero
// chunksize means the whole result set goes into a single object.
func chunksizeFor(e FloorplanEntry) int {
	if e.Chunksize == nil {
		return defaultChunksize
	}
	if *e.Chunksize <= 0 {
		return 0
	}
	return *e.Chunksize
}

// retryDelay returns the backoff before the given retry (attempt starts at 1).
func retryDelay(attempt int) time.Duration {
	return retryBaseDelay << (attempt - 1)
}

// s3Path is the partition layout: `<prefix>/year_created=Y/month_created=M/day_created=D`.
func s3Path(prefix string, t time.Time) string {
	return fmt.Sprintf("%s/year_created=%d/month_created=%d/day_created=%d",
		strings.TrimSuffix(prefix, "/"), t.Year(), int(t.Month()), t.Day())
}

// isRetryable reports whether a dump is worth repeating. Only database-level failures
// qualify: a schema, conversion or S3 error fails the same way on every attempt.
func isRetryable(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == sqlstateSerializationFailure || pgErr.Code == sqlstateDeadlockDetected
	}
	// Connection-level failures carry no SQLSTATE; the Python exporter retried
	// SQLAlchemy's OperationalError, which covered exactly these.
	var connectErr *pgconn.ConnectError
	if errors.As(err, &connectErr) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

// dumpOnce executes the query and writes the result set to S3. With a chunksize the rows
// are written one object per chunk, which is what the Python exporter's chunked
// `to_parquet` produced.
func dumpOnce(ctx context.Context, s3c S3Uploader, dbc DBQuerier, query, target string, chunksize, dumpNo int) error {
	rows, err := dbc.Query(ctx, query, chunksize)
	if err != nil {
		return err
	}
	defer rows.Close()

	fields := rows.FieldDescriptions()
	if chunksize <= 0 {
		return streamSingleObject(ctx, s3c, rows, fields, target)
	}

	chunk := make([][]any, 0, chunksize)
	chunkNo := 0
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return err
		}
		chunk = append(chunk, vals)
		if len(chunk) == chunksize {
			if err := writeChunk(ctx, s3c, fields, chunk, target, dumpNo, chunkNo); err != nil {
				return err
			}
			chunkNo++
			chunk = make([][]any, 0, chunksize)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(chunk) > 0 {
		return writeChunk(ctx, s3c, fields, chunk, target, dumpNo, chunkNo)
	}
	if chunkNo == 0 {
		// The query returned no rows at all: leave a zero-byte object so the partition
		// is visible, exactly like the Python exporter did.
		return s3c.PutEmptyMarker(ctx, target)
	}
	return nil
}

func writeChunk(ctx context.Context, s3c S3Uploader, fields []FieldDesc, chunk [][]any, target string, dumpNo, chunkNo int) error {
	if err := s3c.StreamParquet(ctx, target, fields, &sliceIterator{rows: chunk}, nil); err != nil {
		return err
	}
	slog.Info("wrote parquet chunk", "dump", dumpNo, "chunk", chunkNo+1, "rows", len(chunk))
	return nil
}

// streamSingleObject writes the whole result set into one parquet object. No rows still
// creates the empty-result marker.
func streamSingleObject(ctx context.Context, s3c S3Uploader, rows Rows, fields []FieldDesc, target string) error {
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return err
		}
		return s3c.PutEmptyMarker(ctx, target)
	}
	first, err := rows.Values()
	if err != nil {
		return err
	}
	return s3c.StreamParquet(ctx, target, fields, rows, first)
}
