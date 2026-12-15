package exporter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	goparquet "github.com/fraugster/parquet-go"
	"github.com/fraugster/parquet-go/parquet"
	"github.com/fraugster/parquet-go/parquetschema"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	// s3Prefix is the scheme used by floorplan targets.
	s3Prefix = "s3://"

	// parquetFileSuffix matches the file names produced by awswrangler (the previous
	// Python exporter wrote `<uuid4().hex>.gz.parquet`), so consumers that glob for
	// `*.gz.parquet` keep working.
	parquetFileSuffix = ".gz.parquet"

	// maxRowGroupSize bounds how much uncompressed row data is buffered before a row
	// group is flushed to the output. Without it goparquet buffers the whole result
	// set in memory before the first byte reaches S3.
	maxRowGroupSize = 64 << 20

	// uploadPartSize and uploadConcurrency bound the memory used by the multipart
	// uploader that streams parquet objects to S3.
	uploadPartSize    = 8 << 20
	uploadConcurrency = 3
)

// S3API is the subset of the S3 client used for bucket verification, housekeeping
// (listing and deleting objects) and empty-result markers.
type S3API interface {
	HeadBucket(ctx context.Context, params *s3.HeadBucketInput, optFns ...func(*s3.Options)) (*s3.HeadBucketOutput, error)
	ListObjectsV2(ctx context.Context, params *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
	PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	DeleteObjects(ctx context.Context, params *s3.DeleteObjectsInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectsOutput, error)
}

// objectUploader streams an object to S3. *manager.Uploader implements it using a
// multipart upload, which means the object only becomes visible when the whole
// stream was uploaded successfully - a failed dump leaves nothing behind.
//
// feature/s3/manager is deprecated in favour of feature/s3/transfermanager, which is still
// v0.x: adopting it now buys an unstable API and a wider interface for the tests to fake
// (eight S3 methods instead of three). The deprecation is advisory and the v1 module is
// maintained, so the v1 uploader stays until transfermanager reaches v1.
type objectUploader interface {
	//nolint:staticcheck // feature/s3/manager: see the type comment above.
	Upload(ctx context.Context, input *s3.PutObjectInput, opts ...func(*manager.Uploader)) (*manager.UploadOutput, error)
}

type S3Client struct {
	bucket       string // physical bucket (no embedded prefix)
	bucketPrefix string // embedded prefix from AWS_BUCKET, e.g. "metrics/prefix"
	rawBucket    string // original AWS_BUCKET value, used to build floorplan targets
	client       S3API
	uploader     objectUploader
	endpoint     string
}

// splitBucket splits an AWS_BUCKET value such as "bucket/some/prefix" into the physical
// bucket name and the key prefix that has to be prepended to every object key.
func splitBucket(raw string) (bucket, prefix string) {
	raw = strings.TrimSuffix(raw, "/")
	if raw == "" {
		return "", ""
	}
	if before, after, ok := strings.Cut(raw, "/"); ok {
		return before, after
	}
	return raw, ""
}

// normalizeEndpoint mirrors the Python `_get_bucket_url` helper: an endpoint without a
// scheme is assumed to be HTTPS. The AWS SDK rejects a bare `host:port` value.
func normalizeEndpoint(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if strings.Contains(raw, "://") {
		return raw
	}
	return "https://" + raw
}

func NewS3Client(ctx context.Context, cfg *Config) (*S3Client, error) {
	loadOpts := []func(*config.LoadOptions) error{config.WithRegion(cfg.BucketRegion)}
	// Only install a static credentials provider when explicit credentials are
	// configured. Otherwise the default chain (web identity / IRSA, instance profile,
	// shared config) has to stay in place; an empty static provider signs requests
	// with empty credentials and every call fails with 403.
	if cfg.BucketAccessKey != "" && cfg.BucketSecretKey != "" {
		loadOpts = append(loadOpts, config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(cfg.BucketAccessKey, cfg.BucketSecretKey, os.Getenv("AWS_SESSION_TOKEN"))))
	}
	awsCfg, err := config.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, fmt.Errorf("aws config: %w", err)
	}
	endpoint := normalizeEndpoint(cfg.BucketEndpoint)
	s3API := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
			// MinIO and most on-premise gateways only support path-style addressing.
			o.UsePathStyle = true
		}
	})
	bucket, prefix := splitBucket(cfg.BucketName)
	return &S3Client{
		bucket:       bucket,
		bucketPrefix: prefix,
		rawBucket:    strings.TrimSuffix(cfg.BucketName, "/"),
		client:       s3API,
		//nolint:staticcheck // feature/s3/manager: see objectUploader.
		uploader: manager.NewUploader(s3API, uploaderOptions),
		endpoint: endpoint,
	}, nil
}

//nolint:staticcheck // feature/s3/manager: see objectUploader.
func uploaderOptions(u *manager.Uploader) {
	u.PartSize = uploadPartSize
	u.Concurrency = uploadConcurrency
}

// Bucket returns the configured bucket as written in AWS_BUCKET, including an embedded
// key prefix. Floorplan targets are built from it.
func (c *S3Client) Bucket() string { return c.rawBucket }

func (c *S3Client) Verify(ctx context.Context) error {
	if _, err := c.client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(c.bucket)}); err == nil {
		return nil
	}
	// Some deployments only grant access to the objects under the configured prefix,
	// not to the bucket itself (this mirrors the Python fallback).
	if _, err := c.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(c.bucket), MaxKeys: aws.Int32(1)}); err != nil {
		return fmt.Errorf("verify bucket %s: %w", c.bucket, err)
	}
	return nil
}

// objectKey is the single place where a floorplan target is turned into an S3 object
// key. Uploads, empty-result markers and cleanup all use it, so they can never disagree
// about the layout of a partition.
func (c *S3Client) objectKey(target string, parts ...string) string {
	key := strings.TrimPrefix(target, s3Prefix)
	if i := strings.IndexByte(key, '/'); i >= 0 {
		key = key[i+1:]
	} else {
		key = ""
	}
	all := append([]string{key}, parts...)
	out := make([]string, 0, len(all))
	for _, p := range all {
		if p = strings.Trim(p, "/"); p != "" {
			out = append(out, p)
		}
	}
	return strings.Join(out, "/")
}

func (c *S3Client) Cleanup(ctx context.Context, target string) error {
	prefix := c.objectKey(target)
	var contToken *string
	for {
		out, err := c.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket:            aws.String(c.bucket),
			Prefix:            aws.String(prefix),
			ContinuationToken: contToken,
		})
		if err != nil {
			return fmt.Errorf("cleanup list %s: %w", prefix, err)
		}
		if len(out.Contents) > 0 {
			ids := make([]types.ObjectIdentifier, 0, len(out.Contents))
			for _, o := range out.Contents {
				ids = append(ids, types.ObjectIdentifier{Key: o.Key})
			}
			for i := 0; i < len(ids); i += 1000 {
				end := min(i+1000, len(ids))
				resp, err := c.client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
					Bucket: aws.String(c.bucket),
					Delete: &types.Delete{Objects: ids[i:end]},
				})
				if err != nil {
					return fmt.Errorf("cleanup delete %s: %w", prefix, err)
				}
				if resp != nil && len(resp.Errors) > 0 {
					return fmt.Errorf("cleanup delete %s: %d errors, first %s/%s",
						prefix, len(resp.Errors), aws.ToString(resp.Errors[0].Key), aws.ToString(resp.Errors[0].Message))
				}
			}
		}
		if out.IsTruncated == nil || !*out.IsTruncated {
			return nil
		}
		contToken = out.NextContinuationToken
	}
}

// PutEmptyMarker writes the zero-byte object that signals "this partition has no rows".
// The previous Python exporter created the same marker through awswrangler. The key is
// derived from the same target as the parquet uploads and Cleanup, so all three always
// address the same partition.
func (c *S3Client) PutEmptyMarker(ctx context.Context, target string) error {
	key := c.objectKey(target) + "/"
	_, err := c.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(key), Body: bytes.NewReader(nil)})
	return err
}

// RowIterator yields rows of a result set.
// sliceIterator iterates over an in-memory chunk of rows.
type sliceIterator struct {
	rows [][]any
	pos  int
}

func (s *sliceIterator) Next() bool {
	if s.pos >= len(s.rows) {
		return false
	}
	s.pos++
	return true
}

func (s *sliceIterator) Values() ([]any, error) { return s.rows[s.pos-1], nil }
func (s *sliceIterator) Close()                 {}
func (s *sliceIterator) Err() error             { return nil }

// StreamParquet writes one parquet object from iter. firstRow, when not nil, is written
// before the rows produced by iter (the caller has already consumed it to detect an empty
// result set). Row groups are flushed while the object streams, so memory use does not
// depend on the size of the result set.
func (c *S3Client) StreamParquet(ctx context.Context, target string, fields []FieldDesc, iter RowIterator, firstRow []any) error {
	schema, err := parquetSchemaFromFields(fields)
	if err != nil {
		iter.Close()
		return err
	}

	pr, pw := io.Pipe()
	errCh := make(chan error, 1)
	go func() {
		// Close the iterator before reporting completion, so a caller that waits for the
		// upload to finish can rely on the result set being released.
		writeErr := func() error {
			defer iter.Close()
			return writeParquet(pw, schema, fields, iter, firstRow)
		}()
		// CloseWithError both flushes the pipe (Close) and propagates the failure to the
		// uploader, which aborts the multipart upload instead of publishing a truncated
		// object under the final key.
		_ = pw.CloseWithError(writeErr)
		errCh <- writeErr
	}()

	key := c.objectKey(target, newObjectName())

	if _, err := c.uploader.Upload(ctx, &s3.PutObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
		Body:   pr,
	}); err != nil {
		// Unblock the writer goroutine and wait for it so no goroutine is left behind.
		_ = pr.CloseWithError(err)
		<-errCh
		return err
	}
	return <-errCh
}

func newObjectName() string {
	return strings.ReplaceAll(uuid.NewString(), "-", "") + parquetFileSuffix
}

// writeParquet encodes rows into a parquet file. The writer flushes a row group whenever
// about maxRowGroupSize of data accumulated, so memory use is independent of the result
// set size.
func writeParquet(w io.Writer, schema *parquetschema.SchemaDefinition, fields []FieldDesc, iter RowIterator, firstRow []any) (err error) {
	defer func() {
		// goparquet panics when it cannot build its column stores from the schema; turn
		// that into a regular error instead of killing the exporter.
		if r := recover(); r != nil {
			err = fmt.Errorf("parquet writer: %v", r)
		}
	}()

	fw := goparquet.NewFileWriter(w,
		goparquet.WithCompressionCodec(parquet.CompressionCodec_GZIP),
		goparquet.WithSchemaDefinition(schema),
		goparquet.WithMaxRowGroupSize(maxRowGroupSize),
		goparquet.WithCreator("floorist"),
	)

	if firstRow != nil {
		if err := addRow(fw, fields, firstRow); err != nil {
			return err
		}
	}
	for iter.Next() {
		vals, err := iter.Values()
		if err != nil {
			return err
		}
		if err := addRow(fw, fields, vals); err != nil {
			return err
		}
	}
	if err := iter.Err(); err != nil {
		return err
	}
	return fw.Close()
}

func addRow(fw *goparquet.FileWriter, fields []FieldDesc, vals []any) error {
	if len(vals) != len(fields) {
		return fmt.Errorf("row has %d columns but the query returned %d", len(vals), len(fields))
	}
	rec := make(map[string]any, len(vals))
	for i, v := range vals {
		converted, err := convertValueForParquet(v, fields[i].DataTypeOID)
		if err != nil {
			return fmt.Errorf("column %q: %w", fields[i].Name, err)
		}
		rec[fields[i].Name] = converted
	}
	return fw.AddData(rec)
}

// parquetSchemaFromFields derives the parquet schema from the PostgreSQL result set
// metadata. Column names are kept verbatim (the Python exporter wrote the pandas labels
// unchanged) and a name that cannot be represented, or that appears twice, is a dump
// error rather than a silent rename.
func parquetSchemaFromFields(fields []FieldDesc) (*parquetschema.SchemaDefinition, error) {
	if len(fields) == 0 {
		return nil, errors.New("query returned no columns")
	}
	seen := make(map[string]struct{}, len(fields))
	children := make([]*parquetschema.ColumnDefinition, 0, len(fields))
	for _, f := range fields {
		if f.Name == "" {
			return nil, errors.New("query returned a column without a name; alias every expression explicitly")
		}
		if _, dup := seen[f.Name]; dup {
			return nil, fmt.Errorf("duplicate column name %q; alias every expression explicitly", f.Name)
		}
		seen[f.Name] = struct{}{}
		children = append(children, columnForOID(f.Name, f.DataTypeOID))
	}
	if len(children) > math.MaxInt32 {
		return nil, fmt.Errorf("query returned %d columns, more than a parquet schema can describe", len(children))
	}
	root := &parquetschema.ColumnDefinition{
		SchemaElement: &parquet.SchemaElement{
			Name:           "floorist",
			RepetitionType: parquet.FieldRepetitionTypePtr(parquet.FieldRepetitionType_REQUIRED),
			//nolint:gosec // len(children) is guarded above; gosec cannot follow the guard.
			NumChildren: ptr(int32(len(children))),
		},
		Children: children,
	}
	sd := parquetschema.SchemaDefinitionFromColumnDefinition(root)
	if err := sd.Validate(); err != nil {
		return nil, fmt.Errorf("parquet schema: %w", err)
	}
	return sd, nil
}

// columnForOID maps a PostgreSQL type to the parquet type the previous Python exporter
// produced. pandas widened every PostgreSQL integer to INT64 and every floating point
// type (including numeric, read with coerce_float) to DOUBLE, so the Go exporter does
// the same; consumers keep the schema they have today.
func columnForOID(name string, oid uint32) *parquetschema.ColumnDefinition {
	elem := &parquet.SchemaElement{
		Name:           name,
		RepetitionType: parquet.FieldRepetitionTypePtr(parquet.FieldRepetitionType_OPTIONAL),
	}
	utf8 := func() *parquetschema.ColumnDefinition {
		elem.Type = parquet.TypePtr(parquet.Type_BYTE_ARRAY)
		elem.ConvertedType = parquet.ConvertedTypePtr(parquet.ConvertedType_UTF8)
		elem.LogicalType = &parquet.LogicalType{STRING: parquet.NewStringType()}
		return &parquetschema.ColumnDefinition{SchemaElement: elem}
	}
	timestamp := func(utc bool) *parquetschema.ColumnDefinition {
		elem.Type = parquet.TypePtr(parquet.Type_INT64)
		elem.ConvertedType = parquet.ConvertedTypePtr(parquet.ConvertedType_TIMESTAMP_MILLIS)
		elem.LogicalType = &parquet.LogicalType{TIMESTAMP: &parquet.TimestampType{
			IsAdjustedToUTC: utc,
			Unit:            &parquet.TimeUnit{MILLIS: parquet.NewMilliSeconds()},
		}}
		return &parquetschema.ColumnDefinition{SchemaElement: elem}
	}

	switch oid {
	case oidBool: // BOOL
		elem.Type = parquet.TypePtr(parquet.Type_BOOLEAN)
	case oidBytea: // BYTEA - raw bytes, deliberately without the UTF8 annotation
		elem.Type = parquet.TypePtr(parquet.Type_BYTE_ARRAY)
	case oidInt8, oidInt2, oidInt4, oidOID: // INT8/INT2/INT4/OID -> INT64
		elem.Type = parquet.TypePtr(parquet.Type_INT64)
	case oidFloat4, oidFloat8, oidNumeric: // FLOAT4/FLOAT8/NUMERIC -> DOUBLE
		elem.Type = parquet.TypePtr(parquet.Type_DOUBLE)
	case oidDate: // DATE -> INT32 days since the Unix epoch
		elem.Type = parquet.TypePtr(parquet.Type_INT32)
		elem.ConvertedType = parquet.ConvertedTypePtr(parquet.ConvertedType_DATE)
		elem.LogicalType = &parquet.LogicalType{DATE: parquet.NewDateType()}
	case oidTime: // TIME -> INT64 microseconds since midnight
		elem.Type = parquet.TypePtr(parquet.Type_INT64)
		elem.ConvertedType = parquet.ConvertedTypePtr(parquet.ConvertedType_TIME_MICROS)
		elem.LogicalType = &parquet.LogicalType{TIME: &parquet.TimeType{
			Unit: &parquet.TimeUnit{MICROS: parquet.NewMicroSeconds()},
		}}
	case oidTimestamp: // TIMESTAMP WITHOUT TIME ZONE
		return timestamp(false)
	case oidTimestamptz: // TIMESTAMP WITH TIME ZONE
		return timestamp(true)
	default:
		// text, varchar, uuid, json/jsonb, arrays and anything else are written as UTF8
		// strings.
		return utf8()
	}
	return &parquetschema.ColumnDefinition{SchemaElement: elem}
}

// PostgreSQL type OIDs used by the schema and by the value conversion.
const (
	oidBool        = 16
	oidBytea       = 17
	oidInt8        = 20
	oidInt2        = 21
	oidInt4        = 23
	oidOID         = 26
	oidFloat4      = 700
	oidFloat8      = 701
	oidDate        = 1082
	oidTime        = 1083
	oidTimestamp   = 1114
	oidTimestamptz = 1184
	oidNumeric     = 1700
)

func ptr[T any](v T) *T { return &v }

// convertValueForParquet converts a pgx-decoded value into the Go type the parquet column
// store expects for the given PostgreSQL type OID.
func convertValueForParquet(v any, oid uint32) (any, error) { //nolint:gocyclo
	if v == nil {
		return nil, nil
	}
	switch oid {
	case oidBool:
		if b, ok := v.(bool); ok {
			return b, nil
		}
		return nil, fmt.Errorf("cannot store %T in a boolean column", v)
	case oidBytea:
		switch val := v.(type) {
		case []byte:
			return val, nil
		case string:
			return []byte(val), nil
		default:
			return nil, fmt.Errorf("cannot store %T in a bytea column", v)
		}
	case oidInt8, oidInt2, oidInt4, oidOID:
		return toInt64(v)
	case oidFloat4, oidFloat8:
		return toFloat64(v)
	case oidNumeric:
		switch val := v.(type) {
		case pgtype.Numeric:
			if !val.Valid {
				return nil, nil
			}
			f, err := val.Float64Value()
			if err != nil {
				return nil, fmt.Errorf("numeric value is out of range for a double column: %w", err)
			}
			if !f.Valid {
				return nil, fmt.Errorf("numeric value cannot be represented as a double: %v", val)
			}
			if math.IsInf(f.Float64, 0) || math.IsNaN(f.Float64) {
				return nil, fmt.Errorf("numeric value %v cannot be represented as a finite double", val)
			}
			return f.Float64, nil
		case string:
			f, err := strconv.ParseFloat(val, 64)
			if err != nil {
				return nil, fmt.Errorf("numeric value %q: %w", val, err)
			}
			return f, nil
		default:
			return toFloat64(v)
		}
	case oidDate:
		tm, err := toTime(v)
		if err != nil {
			return nil, err
		}
		// A parquet DATE column holds days since the unix epoch as an int32. Postgres dates
		// span a wider range than that, so an out-of-range value is an error instead of a
		// silent wraparound.
		days := tm.Unix() / secondsPerDay
		if days < math.MinInt32 || days > math.MaxInt32 {
			return nil, fmt.Errorf("date %s does not fit a parquet DATE column",
				tm.Format(time.DateOnly))
		}
		return int32(days), nil
	case oidTime:
		if t, ok := v.(pgtype.Time); ok {
			if !t.Valid {
				return nil, nil
			}
			return t.Microseconds, nil
		}
		return nil, fmt.Errorf("cannot store %T in a time column", v)
	case oidTimestamp, oidTimestamptz:
		tm, err := toTime(v)
		if err != nil {
			return nil, err
		}
		return tm.UnixMilli(), nil
	default:
		return toUTF8(v)
	}
}

const secondsPerDay = 24 * 60 * 60

func toInt64(v any) (any, error) {
	switch val := v.(type) {
	case int64:
		return val, nil
	case int32:
		return int64(val), nil
	case int16:
		return int64(val), nil
	case int:
		return int64(val), nil
	case uint32:
		return int64(val), nil
	case uint64:
		if val > math.MaxInt64 {
			return nil, fmt.Errorf("value %d overflows an int64 column", val)
		}
		return int64(val), nil
	case float64:
		return int64(val), nil
	default:
		return nil, fmt.Errorf("cannot store %T in an int64 column", v)
	}
}

func toFloat64(v any) (any, error) {
	switch val := v.(type) {
	case float64:
		return val, nil
	case float32:
		return float64(val), nil
	case int64:
		return float64(val), nil
	case int32:
		return float64(val), nil
	case int16:
		return float64(val), nil
	case int:
		return float64(val), nil
	default:
		return nil, fmt.Errorf("cannot store %T in a double column", v)
	}
}

func toTime(v any) (time.Time, error) {
	switch val := v.(type) {
	case time.Time:
		return val, nil
	case pgtype.Timestamp:
		if !val.Valid {
			return time.Time{}, errors.New("timestamp is NULL or infinite")
		}
		return val.Time, nil
	case pgtype.Timestamptz:
		if !val.Valid {
			return time.Time{}, errors.New("timestamp is NULL or infinite")
		}
		return val.Time, nil
	case pgtype.Date:
		if !val.Valid {
			return time.Time{}, errors.New("date is NULL or infinite")
		}
		return val.Time, nil
	default:
		return time.Time{}, fmt.Errorf("cannot store %T in a date/timestamp column", v)
	}
}

// toUTF8 renders a value as the UTF8 bytes of a string column. Values that pgx decodes
// into composite Go types (json objects, arrays) are serialised as JSON, which is what
// the previous exporter's string columns contained.
func toUTF8(v any) (any, error) {
	switch val := v.(type) {
	case string:
		return val, nil
	case []byte:
		return val, nil
	case [16]byte:
		return uuid.UUID(val).String(), nil
	case pgtype.UUID:
		if !val.Valid {
			return nil, nil
		}
		return uuid.UUID(val.Bytes).String(), nil
	case time.Time:
		return val.Format(time.RFC3339Nano), nil
	case bool:
		return strconv.FormatBool(val), nil
	case int:
		return strconv.Itoa(val), nil
	case int16:
		return strconv.FormatInt(int64(val), 10), nil
	case int32:
		return strconv.FormatInt(int64(val), 10), nil
	case int64:
		return strconv.FormatInt(val, 10), nil
	case float32:
		return strconv.FormatFloat(float64(val), 'g', -1, 32), nil
	case float64:
		return strconv.FormatFloat(val, 'g', -1, 64), nil
	case fmt.Stringer:
		return val.String(), nil
	default:
		encoded, err := json.Marshal(val)
		if err != nil {
			return nil, fmt.Errorf("cannot serialise %T for a string column: %w", v, err)
		}
		return string(encoded), nil
	}
}
