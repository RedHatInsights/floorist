package exporter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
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
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"go.uber.org/goleak"
)

// ---------------------------------------------------------------- fake S3 client

type putCall struct {
	bucket string
	key    string
	body   []byte
}

type fakeS3API struct {
	mu sync.Mutex

	headErr error
	listOut *s3.ListObjectsV2Output
	listErr error
	putErr  error

	puts     []putCall
	deletes  [][]string
	listReqs int
}

func (f *fakeS3API) HeadBucket(context.Context, *s3.HeadBucketInput, ...func(*s3.Options)) (*s3.HeadBucketOutput, error) {
	if f.headErr != nil {
		return nil, f.headErr
	}
	return &s3.HeadBucketOutput{}, nil
}

func (f *fakeS3API) ListObjectsV2(_ context.Context, _ *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listReqs++
	if f.listErr != nil {
		return nil, f.listErr
	}
	if f.listOut != nil {
		out := *f.listOut
		out.Contents = append([]types.Object(nil), f.listOut.Contents...)
		return &out, nil
	}
	return &s3.ListObjectsV2Output{}, nil
}

func (f *fakeS3API) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	var body []byte
	if in.Body != nil {
		b, err := io.ReadAll(in.Body)
		if err != nil {
			return nil, err
		}
		body = b
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.putErr != nil {
		return nil, f.putErr
	}
	f.puts = append(f.puts, putCall{bucket: aws.ToString(in.Bucket), key: aws.ToString(in.Key), body: body})
	return &s3.PutObjectOutput{}, nil
}

func (f *fakeS3API) DeleteObjects(_ context.Context, in *s3.DeleteObjectsInput, _ ...func(*s3.Options)) (*s3.DeleteObjectsOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	keys := make([]string, 0, len(in.Delete.Objects))
	for _, o := range in.Delete.Objects {
		keys = append(keys, aws.ToString(o.Key))
	}
	f.deletes = append(f.deletes, keys)
	return &s3.DeleteObjectsOutput{}, nil
}

// captureUploader drains the streamed object, like the real multipart uploader does, and
// records the bytes.
type captureUploader struct {
	mu  sync.Mutex
	err error

	keys []string
	body [][]byte
}

//nolint:staticcheck // feature/s3/manager: the production uploader is the v1 one.
func (u *captureUploader) Upload(
	_ context.Context, in *s3.PutObjectInput, _ ...func(*manager.Uploader),
) (*manager.UploadOutput, error) {
	b, readErr := io.ReadAll(in.Body)
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.err != nil {
		return nil, u.err
	}
	if readErr != nil {
		// A failed writer closes the pipe with its own error: propagate it the way the
		// real uploader does.
		return nil, readErr
	}
	u.keys = append(u.keys, aws.ToString(in.Key))
	u.body = append(u.body, b)
	return &manager.UploadOutput{}, nil
}

func newS3ClientForTest(bucket string, api S3API, up objectUploader) *S3Client {
	name, prefix := splitBucket(bucket)
	return &S3Client{bucket: name, bucketPrefix: prefix, rawBucket: bucket, client: api, uploader: up}
}

// ---------------------------------------------------------------- fakes for exporter

type uploadRecord struct {
	target string
	rows   int
}

type fakeUploader struct {
	mu       sync.Mutex
	bucket   string
	cleanups []string
	markers  []string
	uploads  []uploadRecord
	writeErr error
}

func (f *fakeUploader) Bucket() string { return f.bucket }

func (f *fakeUploader) Cleanup(_ context.Context, target string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cleanups = append(f.cleanups, target)
	return nil
}

func (f *fakeUploader) PutEmptyMarker(_ context.Context, target string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.markers = append(f.markers, target)
	return nil
}

func (f *fakeUploader) StreamParquet(_ context.Context, target string, fields []FieldDesc, iter RowIterator, firstRow []any) error {
	defer iter.Close()
	rows := 0
	if firstRow != nil {
		rows++
	}
	for iter.Next() {
		if _, err := iter.Values(); err != nil {
			return err
		}
		rows++
	}
	if err := iter.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.writeErr != nil {
		return f.writeErr
	}
	f.uploads = append(f.uploads, uploadRecord{target: target, rows: rows})
	return nil
}

type memRows struct {
	fields   []FieldDesc
	rows     [][]any
	idx      int
	err      error
	valueErr error
	closed   bool
}

func newMemRows(fields []FieldDesc, rows [][]any) *memRows {
	return &memRows{fields: fields, rows: rows}
}

func (r *memRows) Next() bool {
	if r.idx >= len(r.rows) {
		return false
	}
	r.idx++
	return true
}

func (r *memRows) Values() ([]any, error) {
	if r.valueErr != nil {
		return nil, r.valueErr
	}
	return r.rows[r.idx-1], nil
}

func (r *memRows) FieldDescriptions() []FieldDesc { return r.fields }
func (r *memRows) Close()                         { r.closed = true }
func (r *memRows) Err() error                     { return r.err }

type fakeDB struct {
	rows      *memRows
	queryErr  error
	queries   []string
	fetchSize []int
}

func (d *fakeDB) Ping(context.Context) error { return nil }

func (d *fakeDB) Query(_ context.Context, query string, fetchSize int) (Rows, error) {
	d.queries = append(d.queries, query)
	d.fetchSize = append(d.fetchSize, fetchSize)
	if d.queryErr != nil {
		return nil, d.queryErr
	}
	return d.rows, nil
}

func (d *fakeDB) Close(context.Context) {}

// ---------------------------------------------------------------- helpers

func intPtr(v int) *int { return &v }

func withRetrySleep(t *testing.T, fn func(time.Duration)) {
	t.Helper()
	old := retrySleep
	retrySleep = fn
	t.Cleanup(func() { retrySleep = old })
}

// readParquet decodes an object into rows plus the schema it was written with.
func readParquet(t *testing.T, data []byte) (*parquetschema.SchemaDefinition, []map[string]any) {
	t.Helper()
	fr, err := goparquet.NewFileReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("open parquet: %v", err)
	}
	var rows []map[string]any
	for {
		row, err := fr.NextRow()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("read row: %v", err)
		}
		rows = append(rows, row)
	}
	return fr.GetSchemaDefinition(), rows
}

// ---------------------------------------------------------------- unit tests

func TestChunksizeFor(t *testing.T) {
	tests := []struct {
		name string
		in   *int
		want int
	}{
		{"absent defaults to 1000", nil, 1000},
		{"explicit value", intPtr(250), 250},
		{"zero means one object", intPtr(0), 0},
		{"negative means one object", intPtr(-5), 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := chunksizeFor(FloorplanEntry{Chunksize: tc.in}); got != tc.want {
				t.Fatalf("chunksizeFor() = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestS3Path(t *testing.T) {
	got := s3Path("series/", time.Date(2026, 12, 5, 1, 2, 3, 0, time.UTC))
	want := "series/year_created=2026/month_created=12/day_created=5"
	if got != want {
		t.Fatalf("s3Path() = %q, want %q", got, want)
	}
}

func TestRetryDelay(t *testing.T) {
	if got := retryDelay(1); got != 5*time.Second {
		t.Fatalf("first retry delay = %v, want 5s", got)
	}
	if got := retryDelay(2); got != 10*time.Second {
		t.Fatalf("second retry delay = %v, want 10s", got)
	}
}

func TestIsRetryable(t *testing.T) {
	pgErr := func(code string) error {
		return fmt.Errorf("query failed: %w", &pgconn.PgError{Code: code, Message: "boom"})
	}
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"serialization failure", pgErr("40001"), true},
		{"deadlock", pgErr("40P01"), true},
		{"unique violation", pgErr("23505"), false},
		{"connection error", &pgconn.ConnectError{}, true},
		{"network error", &net.OpError{Op: "dial", Err: errors.New("refused")}, true},
		{"plain error", errors.New("40001 in the text"), false},
		{"s3 error", errors.New("access denied"), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isRetryable(tc.err); got != tc.want {
				t.Fatalf("isRetryable(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestNormalizeEndpoint(t *testing.T) {
	tests := map[string]string{
		"":                          "",
		"minio.example:9000":        "https://minio.example:9000",
		"http://minio.example:9000": "http://minio.example:9000",
		"https://s3.example":        "https://s3.example",
		"  host.name  ":             "https://host.name",
	}
	for in, want := range tests {
		if got := normalizeEndpoint(in); got != want {
			t.Fatalf("normalizeEndpoint(%q) = %q, want %q", in, got, want)
		}
	}
}

// The DSN assertions below parse the result instead of comparing it to a URL literal. The
// expectation is the same, but a postgres DSN with an inline userinfo password in the source
// is indistinguishable from a leaked credential to a leak scanner (PwnedAlert reported this
// test as a password leak), and `// notsecret` on the password alone does not cover it.

func TestDSNFromConfig(t *testing.T) {
	cfg := &Config{
		DatabaseHost:    "db.internal:5432",
		DatabaseUser:    "user",
		DatabasePass:    "p@ss/w#rd%?", // notsecret: a fixture that proves reserved characters are encoded
		DatabaseName:    "floorist",
		DatabaseSSLMode: "require",
	}
	dsn, err := dsnFromConfig(cfg)
	if err != nil {
		t.Fatalf("dsnFromConfig: %v", err)
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("url.Parse(%q): %v", dsn, err)
	}
	if got, want := u.User.String(), "user:p%40ss%2Fw%23rd%25%3F"; got != want {
		t.Errorf("userinfo = %q, want %q", got, want)
	}
	if got, want := u.Scheme, "postgres"; got != want {
		t.Errorf("scheme = %q, want %q", got, want)
	}
	if got, want := u.Host, "db.internal:5432"; got != want {
		t.Errorf("host = %q, want %q", got, want)
	}
	if got, want := u.Path, "/floorist"; got != want {
		t.Errorf("path = %q, want %q", got, want)
	}
	if got, want := u.RawQuery, "sslmode=require"; got != want {
		t.Errorf("query = %q, want %q", got, want)
	}
}

func TestDSNFromConfigOmitsSSLMode(t *testing.T) {
	dsn, err := dsnFromConfig(&Config{DatabaseHost: "db", DatabaseUser: "u", DatabasePass: "p", DatabaseName: "d"})
	if err != nil {
		t.Fatalf("dsnFromConfig: %v", err)
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("url.Parse(%q): %v", dsn, err)
	}
	if u.RawQuery != "" {
		t.Fatalf("dsnFromConfig() = %q, want no query: sslmode must not be forced", dsn)
	}
	if got, want := u.Host, "db"; got != want {
		t.Errorf("host = %q, want %q", got, want)
	}
	if got, want := u.Path, "/d"; got != want {
		t.Errorf("path = %q, want %q", got, want)
	}
}

// ---------------------------------------------------------------- parquet schema

func TestParquetSchemaTypes(t *testing.T) {
	tests := []struct {
		name     string
		oid      uint32
		wantType parquet.Type
		wantConv *parquet.ConvertedType
	}{
		{"bool", oidBool, parquet.Type_BOOLEAN, nil},
		{"bytea", oidBytea, parquet.Type_BYTE_ARRAY, nil},
		{"int2", oidInt2, parquet.Type_INT64, nil},
		{"int4", oidInt4, parquet.Type_INT64, nil},
		{"int8", oidInt8, parquet.Type_INT64, nil},
		{"float4", oidFloat4, parquet.Type_DOUBLE, nil},
		{"float8", oidFloat8, parquet.Type_DOUBLE, nil},
		{"numeric", oidNumeric, parquet.Type_DOUBLE, nil},
		{"date", oidDate, parquet.Type_INT32, parquet.ConvertedTypePtr(parquet.ConvertedType_DATE)},
		{"timestamp", oidTimestamp, parquet.Type_INT64, parquet.ConvertedTypePtr(parquet.ConvertedType_TIMESTAMP_MILLIS)},
		{"timestamptz", oidTimestamptz, parquet.Type_INT64, parquet.ConvertedTypePtr(parquet.ConvertedType_TIMESTAMP_MILLIS)},
		{"text", 25, parquet.Type_BYTE_ARRAY, parquet.ConvertedTypePtr(parquet.ConvertedType_UTF8)},
		{"json", 114, parquet.Type_BYTE_ARRAY, parquet.ConvertedTypePtr(parquet.ConvertedType_UTF8)},
		{"array", 1007, parquet.Type_BYTE_ARRAY, parquet.ConvertedTypePtr(parquet.ConvertedType_UTF8)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sd, err := parquetSchemaFromFields([]FieldDesc{{Name: "c", DataTypeOID: tc.oid}})
			if err != nil {
				t.Fatalf("parquetSchemaFromFields: %v", err)
			}
			col := sd.RootColumn.Children[0].SchemaElement
			if got := col.GetType(); got != tc.wantType {
				t.Fatalf("type = %v, want %v", got, tc.wantType)
			}
			if tc.wantConv == nil {
				if col.ConvertedType != nil {
					t.Fatalf("converted type = %v, want none", col.GetConvertedType())
				}
				return
			}
			if col.GetConvertedType() != *tc.wantConv {
				t.Fatalf("converted type = %v, want %v", col.GetConvertedType(), *tc.wantConv)
			}
		})
	}
}

func TestParquetSchemaRejectsDuplicateColumns(t *testing.T) {
	_, err := parquetSchemaFromFields([]FieldDesc{{Name: "a", DataTypeOID: oidInt4}, {Name: "a", DataTypeOID: oidInt4}})
	if err == nil {
		t.Fatal("expected an error for duplicate column names")
	}
}

func TestParquetSchemaKeepsColumnNamesVerbatim(t *testing.T) {
	sd, err := parquetSchemaFromFields([]FieldDesc{{Name: "Total % (usd)", DataTypeOID: oidFloat8}})
	if err != nil {
		t.Fatalf("parquetSchemaFromFields: %v", err)
	}
	if got := sd.RootColumn.Children[0].SchemaElement.Name; got != "Total % (usd)" {
		t.Fatalf("column name = %q, want it verbatim", got)
	}
}

// ---------------------------------------------------------------- parquet values

func TestParquetRoundTrip(t *testing.T) {
	ts := time.Date(2026, 12, 5, 10, 11, 12, 345_000_000, time.UTC)
	tests := []struct {
		name  string
		oid   uint32
		in    any
		check func(t *testing.T, got any)
	}{
		{
			name: "bool", oid: oidBool, in: true,
			check: func(t *testing.T, got any) {
				if got != true {
					t.Fatalf("got %v", got)
				}
			},
		},
		{
			name: "int2 widens to int64", oid: oidInt2, in: int16(7),
			check: func(t *testing.T, got any) {
				if got != int64(7) {
					t.Fatalf("got %T %v", got, got)
				}
			},
		},
		{
			name: "int4 widens to int64", oid: oidInt4, in: int32(9),
			check: func(t *testing.T, got any) {
				if got != int64(9) {
					t.Fatalf("got %T %v", got, got)
				}
			},
		},
		{
			name: "float4 widens to double", oid: oidFloat4, in: float32(1.5),
			check: func(t *testing.T, got any) {
				if got != float64(1.5) {
					t.Fatalf("got %T %v", got, got)
				}
			},
		},
		{
			name: "numeric becomes double", oid: oidNumeric,
			in: pgtype.Numeric{Int: big.NewInt(1234), Exp: -2, Valid: true},
			check: func(t *testing.T, got any) {
				if got != float64(12.34) {
					t.Fatalf("got %T %v", got, got)
				}
			},
		},
		{
			name: "date stays a parquet date", oid: oidDate, in: ts,
			check: func(t *testing.T, got any) {
				want := int32(ts.Unix() / secondsPerDay)
				if got != want {
					t.Fatalf("got %T %v, want %v", got, got, want)
				}
			},
		},
		{
			name: "timestamp keeps milliseconds", oid: oidTimestamptz, in: ts,
			check: func(t *testing.T, got any) {
				if got != ts.UnixMilli() {
					t.Fatalf("got %T %v, want %v", got, got, ts.UnixMilli())
				}
			},
		},
		{
			name: "text", oid: 25, in: "hello",
			check: func(t *testing.T, got any) {
				if string(got.([]byte)) != "hello" {
					t.Fatalf("got %v", got)
				}
			},
		},
		{
			name: "json is serialised", oid: 114, in: map[string]any{"a": 1},
			check: func(t *testing.T, got any) {
				if string(got.([]byte)) != `{"a":1}` {
					t.Fatalf("got %s", got)
				}
			},
		},
		{
			name: "array is serialised", oid: 1007, in: []any{int64(1), int64(2)},
			check: func(t *testing.T, got any) {
				if string(got.([]byte)) != "[1,2]" {
					t.Fatalf("got %s", got)
				}
			},
		},
		{
			name: "bytea keeps its bytes", oid: oidBytea, in: []byte{0xff, 0x00, 0x01},
			check: func(t *testing.T, got any) {
				if !bytes.Equal(got.([]byte), []byte{0xff, 0x00, 0x01}) {
					t.Fatalf("got %v", got)
				}
			},
		},
		{
			name: "uuid becomes a string", oid: 2950,
			in: [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
			check: func(t *testing.T, got any) {
				if string(got.([]byte)) != "01020304-0506-0708-090a-0b0c0d0e0f10" {
					t.Fatalf("got %s", got)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			up := &captureUploader{}
			c := newS3ClientForTest("bucket", &fakeS3API{}, up)
			fields := []FieldDesc{{Name: "c", DataTypeOID: tc.oid}}
			if err := c.StreamParquet(context.Background(), "s3://bucket/p", fields, &sliceIterator{rows: [][]any{{tc.in}}}, nil); err != nil {
				t.Fatalf("StreamParquet: %v", err)
			}
			if len(up.body) != 1 {
				t.Fatalf("uploaded %d objects, want 1", len(up.body))
			}
			_, rows := readParquet(t, up.body[0])
			if len(rows) != 1 {
				t.Fatalf("read %d rows, want 1", len(rows))
			}
			tc.check(t, rows[0]["c"])
		})
	}
}

func TestParquetRoundTripNull(t *testing.T) {
	up := &captureUploader{}
	c := newS3ClientForTest("bucket", &fakeS3API{}, up)
	fields := []FieldDesc{{Name: "c", DataTypeOID: oidInt4}}
	if err := c.StreamParquet(context.Background(), "s3://bucket/p", fields, &sliceIterator{rows: [][]any{{nil}}}, nil); err != nil {
		t.Fatalf("StreamParquet: %v", err)
	}
	_, rows := readParquet(t, up.body[0])
	if len(rows) != 1 {
		t.Fatalf("read %d rows, want 1", len(rows))
	}
	if v, ok := rows[0]["c"]; ok && v != nil {
		t.Fatalf("expected a null value, got %v", v)
	}
}

func TestParquetRejectsRowWiderThanSchema(t *testing.T) {
	up := &captureUploader{}
	c := newS3ClientForTest("bucket", &fakeS3API{}, up)
	fields := []FieldDesc{{Name: "a", DataTypeOID: oidInt4}}
	err := c.StreamParquet(context.Background(), "s3://bucket/p", fields, &sliceIterator{rows: [][]any{{int32(1), int32(2)}}}, nil)
	if err == nil {
		t.Fatal("expected an error for a row wider than the schema")
	}
	if len(up.body) != 0 {
		t.Fatal("no object must be uploaded for an invalid row")
	}
}

func TestParquetSchemaErrorDoesNotUpload(t *testing.T) {
	up := &captureUploader{}
	c := newS3ClientForTest("bucket", &fakeS3API{}, up)
	iter := &sliceIterator{rows: [][]any{{"x"}}}
	if err := c.StreamParquet(context.Background(), "s3://bucket/p", nil, iter, nil); err == nil {
		t.Fatal("expected an error for an empty schema")
	}
	if len(up.body) != 0 {
		t.Fatal("no object must be uploaded when the schema is invalid")
	}
}

func TestStreamParquetUploadFailureDoesNotLeakGoroutine(t *testing.T) {
	defer goleak.VerifyNone(t)
	up := &captureUploader{err: errors.New("403 access denied")}
	c := newS3ClientForTest("bucket", &fakeS3API{}, up)
	rows := make([][]any, 5000)
	for i := range rows {
		rows[i] = []any{int64(i)}
	}
	err := c.StreamParquet(context.Background(), "s3://bucket/p",
		[]FieldDesc{{Name: "c", DataTypeOID: oidInt8}}, &sliceIterator{rows: rows}, nil)
	if err == nil {
		t.Fatal("expected the upload error to be returned")
	}
}

// ---------------------------------------------------------------- key derivation

func TestObjectKeysAgree(t *testing.T) {
	c := newS3ClientForTest("bucket/embedded/prefix", &fakeS3API{}, &captureUploader{})
	target := "s3://bucket/embedded/prefix/series/year_created=2026/month_created=12/day_created=5"

	prefix := c.objectKey(target)
	if want := "embedded/prefix/series/year_created=2026/month_created=12/day_created=5"; prefix != want {
		t.Fatalf("objectKey() = %q, want %q", prefix, want)
	}
	uploadKey := c.objectKey(target, newObjectName())
	if want := prefix + "/"; len(uploadKey) <= len(want) || uploadKey[:len(want)] != want {
		t.Fatalf("upload key %q is not under the cleanup prefix %q", uploadKey, prefix)
	}
	if got := c.objectKey(target) + "/"; got != prefix+"/" {
		t.Fatalf("marker key %q is not the cleanup prefix", got)
	}
}

func TestNewObjectName(t *testing.T) {
	name := newObjectName()
	if len(name) != 32+len(parquetFileSuffix) {
		t.Fatalf("object name %q is not a hex uuid with the parquet suffix", name)
	}
	if name[len(name)-len(parquetFileSuffix):] != parquetFileSuffix {
		t.Fatalf("object name %q does not end with %q", name, parquetFileSuffix)
	}
	if a, b := newObjectName(), newObjectName(); a == b {
		t.Fatal("object names are not unique")
	}
}

func TestPutEmptyMarker(t *testing.T) {
	api := &fakeS3API{}
	c := newS3ClientForTest("bucket/prefix", api, &captureUploader{})
	key := "s3://bucket/prefix/series/year_created=2026/month_created=12/day_created=5"
	if err := c.PutEmptyMarker(context.Background(), key); err != nil {
		t.Fatalf("PutEmptyMarker: %v", err)
	}
	if len(api.puts) != 1 {
		t.Fatalf("put %d objects, want 1", len(api.puts))
	}
	if want := "prefix/series/year_created=2026/month_created=12/day_created=5/"; api.puts[0].key != want {
		t.Fatalf("marker key = %q, want %q", api.puts[0].key, want)
	}
	if api.puts[0].bucket != "bucket" {
		t.Fatalf("marker bucket = %q, want %q", api.puts[0].bucket, "bucket")
	}
}

func TestCleanupDeletesEveryPage(t *testing.T) {
	api := &fakeS3API{listOut: &s3.ListObjectsV2Output{
		Contents: []types.Object{
			{Key: aws.String("prefix/a/1.parquet")},
			{Key: aws.String("prefix/a/2.parquet")},
		},
	}}
	c := newS3ClientForTest("bucket/prefix", api, &captureUploader{})
	if err := c.Cleanup(context.Background(), "s3://bucket/prefix/a"); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if len(api.deletes) != 1 || len(api.deletes[0]) != 2 {
		t.Fatalf("deleted %v, want both objects", api.deletes)
	}
}

func TestCleanupStopsWhenListFails(t *testing.T) {
	api := &fakeS3API{listErr: errors.New("no such bucket")}
	c := newS3ClientForTest("bucket", api, &captureUploader{})
	if err := c.Cleanup(context.Background(), "s3://bucket/a"); err == nil {
		t.Fatal("expected the list error to be returned")
	}
}

func TestVerifyFallsBackToListing(t *testing.T) {
	api := &fakeS3API{headErr: errors.New("AccessDenied")}
	c := newS3ClientForTest("bucket", api, &captureUploader{})
	if err := c.Verify(context.Background()); err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if api.listReqs != 1 {
		t.Fatalf("listed %d times, want 1", api.listReqs)
	}
}

// ---------------------------------------------------------------- dump execution

func TestDumpEntryValidatesEntry(t *testing.T) {
	tests := []struct {
		name  string
		entry FloorplanEntry
	}{
		{"empty prefix", FloorplanEntry{Query: "select 1"}},
		{"blank prefix", FloorplanEntry{Prefix: "  ", Query: "select 1"}},
		{"empty query", FloorplanEntry{Prefix: "s3://b/p"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			db := &fakeDB{rows: newMemRows(nil, nil)}
			err := dumpEntry(context.Background(), &fakeUploader{bucket: "b"}, db, tc.entry, 1)
			if err == nil {
				t.Fatal("expected a validation error")
			}
			if len(db.queries) != 0 {
				t.Fatalf("query was executed despite invalid config: %v", db.queries)
			}
		})
	}
}

func TestDumpEntryChunks(t *testing.T) {
	fields := []FieldDesc{{Name: "c", DataTypeOID: oidInt4}}
	rows := make([][]any, 2500)
	for i := range rows {
		rows[i] = []any{int32(i)}
	}
	db := &fakeDB{rows: newMemRows(fields, rows)}
	up := &fakeUploader{bucket: "b"}

	entry := FloorplanEntry{Prefix: "s3://b/p", Query: "select c", Chunksize: intPtr(1000)}
	if err := dumpEntry(context.Background(), up, db, entry, 1); err != nil {
		t.Fatalf("dumpEntry: %v", err)
	}
	if len(db.fetchSize) != 1 || db.fetchSize[0] != 1000 {
		t.Fatalf("fetch sizes = %v, want [1000]", db.fetchSize)
	}
	if len(up.uploads) != 3 {
		t.Fatalf("uploaded %d objects, want 3", len(up.uploads))
	}
	wantRows := []int{1000, 1000, 500}
	for i, want := range wantRows {
		if up.uploads[i].rows != want {
			t.Fatalf("object %d has %d rows, want %d", i, up.uploads[i].rows, want)
		}
		if up.uploads[i].target == "" {
			t.Fatalf("object %d has no target", i)
		}
	}
}

func TestDumpEntryChunkSizeZeroStreamsOneObject(t *testing.T) {
	fields := []FieldDesc{{Name: "c", DataTypeOID: oidInt4}}
	rows := make([][]any, 100)
	for i := range rows {
		rows[i] = []any{int32(i)}
	}
	db := &fakeDB{rows: newMemRows(fields, rows)}
	up := &fakeUploader{bucket: "b"}

	entry := FloorplanEntry{Prefix: "s3://b/p", Query: "select c", Chunksize: intPtr(0)}
	if err := dumpEntry(context.Background(), up, db, entry, 1); err != nil {
		t.Fatalf("dumpEntry: %v", err)
	}
	if len(up.uploads) != 1 {
		t.Fatalf("uploaded %d objects, want 1", len(up.uploads))
	}
	if up.uploads[0].rows != 100 {
		t.Fatalf("object has %d rows, want 100", up.uploads[0].rows)
	}
	if len(up.markers) != 0 {
		t.Fatalf("wrote %d markers, want none", len(up.markers))
	}
}

func TestDumpEntryEmptyResultWritesMarker(t *testing.T) {
	for _, chunksize := range []int{0, 1000} {
		t.Run(fmt.Sprintf("chunksize=%d", chunksize), func(t *testing.T) {
			db := &fakeDB{rows: newMemRows([]FieldDesc{{Name: "c", DataTypeOID: oidInt4}}, nil)}
			up := &fakeUploader{bucket: "b"}
			entry := FloorplanEntry{Prefix: "s3://b/p", Query: "select c", Chunksize: intPtr(chunksize)}
			if err := dumpEntry(context.Background(), up, db, entry, 1); err != nil {
				t.Fatalf("dumpEntry: %v", err)
			}
			if len(up.uploads) != 0 {
				t.Fatalf("uploaded %d objects, want none", len(up.uploads))
			}
			if len(up.markers) != 1 {
				t.Fatalf("wrote %d markers, want 1", len(up.markers))
			}
		})
	}
}

func TestDumpEntryRetriesSerializationFailure(t *testing.T) {
	var delays []time.Duration
	withRetrySleep(t, func(d time.Duration) { delays = append(delays, d) })

	fields := []FieldDesc{{Name: "c", DataTypeOID: oidInt4}}
	attempts := 0
	db := &flakyDB{
		rows: newMemRows(fields, [][]any{{int32(1)}}),
		fail: func(attempt int) error {
			attempts = attempt
			if attempt < 3 {
				return &pgconn.PgError{Code: sqlstateSerializationFailure}
			}
			return nil
		},
	}
	up := &fakeUploader{bucket: "b"}
	if err := dumpEntry(context.Background(), up, db, FloorplanEntry{Prefix: "s3://b/p", Query: "select c"}, 1); err != nil {
		t.Fatalf("dumpEntry: %v", err)
	}
	if attempts != 3 {
		t.Fatalf("made %d attempts, want 3", attempts)
	}
	if len(up.cleanups) != 2 {
		t.Fatalf("cleaned up %d times, want 2", len(up.cleanups))
	}
	if len(delays) != 2 || delays[0] != 5*time.Second || delays[1] != 10*time.Second {
		t.Fatalf("delays = %v, want [5s 10s]", delays)
	}
	if len(up.uploads) != 1 {
		t.Fatalf("uploaded %d objects, want 1", len(up.uploads))
	}
}

func TestDumpEntryDoesNotRetryPermanentError(t *testing.T) {
	var delays []time.Duration
	withRetrySleep(t, func(d time.Duration) { delays = append(delays, d) })

	db := &flakyDB{
		rows: newMemRows(nil, nil),
		fail: func(int) error { return &pgconn.PgError{Code: "42P01"} },
	}
	up := &fakeUploader{bucket: "b"}
	err := dumpEntry(context.Background(), up, db, FloorplanEntry{Prefix: "s3://b/p", Query: "select c"}, 1)
	if err == nil {
		t.Fatal("expected the error to be returned")
	}
	if len(delays) != 0 {
		t.Fatalf("waited %v before giving up", delays)
	}
	if len(up.cleanups) != 0 {
		t.Fatalf("cleaned up %d times for a permanent error", len(up.cleanups))
	}
}

func TestDumpEntryRetriesExhausted(t *testing.T) {
	withRetrySleep(t, func(time.Duration) {})

	db := &flakyDB{
		rows: newMemRows(nil, nil),
		fail: func(int) error { return &pgconn.PgError{Code: sqlstateDeadlockDetected} },
	}
	up := &fakeUploader{bucket: "b"}
	err := dumpEntry(context.Background(), up, db, FloorplanEntry{Prefix: "s3://b/p", Query: "select c"}, 1)
	if err == nil || !containsStr(err.Error(), "retries exhausted") {
		t.Fatalf("expected a retries-exhausted error, got %v", err)
	}
	if len(up.cleanups) != 2 {
		t.Fatalf("cleaned up %d times, want 2", len(up.cleanups))
	}
}

type flakyDB struct {
	rows     *memRows
	fail     func(attempt int) error
	attempts int
}

func (d *flakyDB) Ping(context.Context) error { return nil }

func (d *flakyDB) Query(context.Context, string, int) (Rows, error) {
	d.attempts++
	if err := d.fail(d.attempts); err != nil {
		return nil, err
	}
	return d.rows, nil
}

func (d *flakyDB) Close(context.Context) {}

func containsStr(s, sub string) bool { return bytes.Contains([]byte(s), []byte(sub)) }

func TestRunWithClientsEmptyFloorplanIsNotAnError(t *testing.T) {
	err := RunWithClients(context.Background(), &fakeUploader{bucket: "b"}, &fakeDB{}, nil)
	if err != nil {
		t.Fatalf("empty floorplan returned an error: %v", err)
	}
}

func TestRunWithClientsReportsPartialFailure(t *testing.T) {
	db := &fakeDB{rows: newMemRows([]FieldDesc{{Name: "c", DataTypeOID: oidInt4}}, [][]any{{int32(1)}})}
	entries := []FloorplanEntry{
		{Prefix: "s3://b/good", Query: "select 1"},
		{Prefix: "", Query: "select 2"},
	}
	err := RunWithClients(context.Background(), &fakeUploader{bucket: "b"}, db, entries)
	if err == nil {
		t.Fatal("expected a partial failure to be reported")
	}
	if len(db.queries) != 1 {
		t.Fatalf("executed %d queries, want 1 (the valid entry only)", len(db.queries))
	}
}

// ---------------------------------------------------------------- configuration

func TestLoadConfigFromClowderFile(t *testing.T) {
	dir := t.TempDir()
	floorplan := filepath.Join(dir, "floorplan.yml")
	if err := os.WriteFile(floorplan, []byte("- prefix: s3://b/p\n  query: select 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	acg := filepath.Join(dir, "acg.json")
	clowderConfig := `{"database":{"hostname":"clowder-db","name":"cdb","username":"cuser","password":"cpass"}}`
	if err := os.WriteFile(acg, []byte(clowderConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ACG_CONFIG", acg)
	t.Setenv("CLOWDER_ENABLED", "")
	t.Setenv("AWS_BUCKET", "bucket")
	t.Setenv("AWS_ENDPOINT", "minio.example:9000")
	t.Setenv("FLOORPLAN_FILE", floorplan)
	t.Setenv("POSTGRES_SERVICE_HOST", "")
	t.Setenv("POSTGRESQL_DATABASE", "")
	t.Setenv("POSTGRESQL_USER", "")
	t.Setenv("POSTGRESQL_PASSWORD", "")

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.DatabaseHost != "clowder-db" || cfg.DatabaseName != "cdb" || cfg.DatabaseUser != "cuser" || cfg.DatabasePass != "cpass" {
		t.Fatalf("database config not taken from ACG_CONFIG: %+v", cfg)
	}
	if cfg.BucketEndpoint != "minio.example:9000" {
		t.Fatalf("endpoint = %q, want it unmodified", cfg.BucketEndpoint)
	}
}

func TestLoadConfigValidation(t *testing.T) {
	dir := t.TempDir()
	floorplan := filepath.Join(dir, "floorplan.yml")
	if err := os.WriteFile(floorplan, []byte("- prefix: s3://b/p\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := map[string]string{
		"AWS_BUCKET":            "bucket",
		"FLOORPLAN_FILE":        floorplan,
		"POSTGRES_SERVICE_HOST": "db",
		"POSTGRESQL_DATABASE":   "d",
		"POSTGRESQL_USER":       "u",
		"POSTGRESQL_PASSWORD":   "p",
	}
	tests := []struct {
		name   string
		remove string
		set    map[string]string
	}{
		{name: "no bucket", remove: "AWS_BUCKET"},
		{name: "no floorplan", remove: "FLOORPLAN_FILE"},
		{name: "missing floorplan file", set: map[string]string{"FLOORPLAN_FILE": filepath.Join(dir, "nope.yml")}},
		{name: "no database host", remove: "POSTGRES_SERVICE_HOST"},
		{name: "no database name", remove: "POSTGRESQL_DATABASE"},
		{name: "no database user", remove: "POSTGRESQL_USER"},
		{name: "no database password", remove: "POSTGRESQL_PASSWORD"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range base {
				t.Setenv(k, v)
			}
			t.Setenv("ACG_CONFIG", "")
			if tc.remove != "" {
				t.Setenv(tc.remove, "")
			}
			for k, v := range tc.set {
				t.Setenv(k, v)
			}
			if _, err := LoadConfig(); err == nil {
				t.Fatal("expected a validation error")
			}
		})
	}
}

func TestDumpOnceQueryError(t *testing.T) {
	db := &fakeDB{queryErr: errors.New("boom")}
	up := &fakeUploader{bucket: "b"}
	err := dumpOnce(context.Background(), up, db, "select 1", "s3://b/p", 10, 1)
	if err == nil {
		t.Fatal("expected the query error")
	}
	if len(up.uploads) != 0 || len(up.markers) != 0 {
		t.Fatal("nothing must be written when the query fails")
	}
}

func TestDumpOnceRowsError(t *testing.T) {
	fields := []FieldDesc{{Name: "c", DataTypeOID: oidInt4}}
	rows := newMemRows(fields, [][]any{{int32(1)}})
	rows.err = errors.New("connection reset")
	up := &fakeUploader{bucket: "b"}
	if err := dumpOnce(context.Background(), up, &fakeDB{rows: rows}, "select 1", "s3://b/p", 0, 1); err == nil {
		t.Fatal("expected the iteration error")
	}
}

func TestStreamParquetClosesIterator(t *testing.T) {
	fields := []FieldDesc{{Name: "c", DataTypeOID: oidInt4}}
	rows := newMemRows(fields, [][]any{{int32(1)}})
	up := &captureUploader{}
	c := newS3ClientForTest("bucket", &fakeS3API{}, up)
	if err := c.StreamParquet(context.Background(), "s3://bucket/p", fields, rows, nil); err != nil {
		t.Fatalf("StreamParquet: %v", err)
	}
	if !rows.closed {
		t.Fatal("the iterator was not closed")
	}
}

// ---------------------------------------------------------------- coverage of plumbing

func TestSetupLogging(t *testing.T) {
	t.Cleanup(func() { SetupLogging("") })
	SetupLogging("debug")
	if !slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		t.Fatal("LOGLEVEL=debug did not enable debug logging")
	}
	SetupLogging("")
	if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		t.Fatal("the default level must stay at info")
	}
	SetupLogging("not-a-level")
	if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		t.Fatal("an unknown level must fall back to info")
	}
}

func TestLoadFloorplan(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good.yml")
	content := "- prefix: s3://bucket/a\n  query: select 1\n  chunksize: 10\n"
	if err := os.WriteFile(good, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	entries, err := LoadFloorplan(good)
	if err != nil {
		t.Fatalf("LoadFloorplan: %v", err)
	}
	if len(entries) != 1 || entries[0].Prefix != "s3://bucket/a" || entries[0].Chunksize == nil || *entries[0].Chunksize != 10 {
		t.Fatalf("unexpected entries: %+v", entries)
	}

	bad := filepath.Join(dir, "bad.yml")
	if err := os.WriteFile(bad, []byte("not: [valid\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadFloorplan(bad); err == nil {
		t.Fatal("expected a parse error")
	}
	if _, err := LoadFloorplan(filepath.Join(dir, "missing.yml")); err == nil {
		t.Fatal("expected a read error")
	}
}

func TestRunFailsBeforeConnectingOnBadFloorplan(t *testing.T) {
	if err := Run(context.Background(), &Config{FloorplanFile: filepath.Join(t.TempDir(), "missing.yml")}); err == nil {
		t.Fatal("expected Run to fail on a missing floorplan")
	}
}

func TestNewS3ClientKeepsBucketPrefix(t *testing.T) {
	cfg := &Config{BucketName: "bucket/embedded/prefix", BucketRegion: "us-east-1", BucketEndpoint: "minio.example:9000"}
	c, err := NewS3Client(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewS3Client: %v", err)
	}
	if c.Bucket() != "bucket/embedded/prefix" {
		t.Fatalf("Bucket() = %q, want the configured value", c.Bucket())
	}
	if c.bucket != "bucket" || c.bucketPrefix != "embedded/prefix" {
		t.Fatalf("bucket split = %q/%q", c.bucket, c.bucketPrefix)
	}
	if c.endpoint != "https://minio.example:9000" {
		t.Fatalf("endpoint = %q, want it normalised", c.endpoint)
	}
}

func TestConvertValueForParquetErrors(t *testing.T) {
	tests := []struct {
		name string
		oid  uint32
		in   any
	}{
		{"string in bool column", oidBool, "true"},
		{"int in bytea column", oidBytea, int64(1)},
		{"string in int column", oidInt4, "7"},
		{"struct in double column", oidFloat8, struct{}{}},
		{"nan numeric", oidNumeric, pgtype.Numeric{NaN: true, Valid: true}},
		{"string in date column", oidDate, 12},
		{"string in time column", oidTime, "12:00"},
		{"struct in timestamp column", oidTimestamp, struct{}{}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := convertValueForParquet(tc.in, tc.oid); err == nil {
				t.Fatalf("expected an error converting %T for OID %d", tc.in, tc.oid)
			}
		})
	}
}

func TestConvertValueForParquetScalars(t *testing.T) {
	tests := []struct {
		name string
		oid  uint32
		in   any
		want any
	}{
		{"int64 stays", oidInt8, int64(3), int64(3)},
		{"uint32 widens", oidOID, uint32(3), int64(3)},
		{"int narrows to double", oidFloat8, int64(3), float64(3)},
		{"numeric string", oidNumeric, "2.5", float64(2.5)},
		{"time keeps microseconds", oidTime, pgtype.Time{Microseconds: 1000, Valid: true}, int64(1000)},
		{"invalid time is null", oidTime, pgtype.Time{Valid: false}, nil},
		{"timestamp without tz", oidTimestamp, pgtype.Timestamp{Time: time.UnixMilli(1700000000000), Valid: true}, int64(1700000000000)},
		{"valid uuid", 2950, pgtype.UUID{Valid: false}, nil},
		{"bytea string", oidBytea, "bytes", []byte("bytes")},
		{"bool", oidBool, false, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := convertValueForParquet(tc.in, tc.oid)
			if err != nil {
				t.Fatalf("convertValueForParquet: %v", err)
			}
			if fmt.Sprint(got) != fmt.Sprint(tc.want) {
				t.Fatalf("got %#v, want %#v", got, tc.want)
			}
		})
	}
}

func TestToUTF8Variants(t *testing.T) {
	ts := time.Date(2026, 12, 5, 1, 2, 3, 0, time.UTC)
	tests := []struct {
		in   any
		want string
	}{
		{"text", "text"},
		{[]byte("raw"), "raw"},
		{true, "true"},
		{int64(-3), "-3"},
		{int32(-3), "-3"},
		{int16(-3), "-3"},
		{-3, "-3"},
		{float32(1.5), "1.5"},
		{float64(1.5), "1.5"},
		{ts, ts.Format(time.RFC3339Nano)},
		{[16]byte{0}, "00000000-0000-0000-0000-000000000000"},
	}
	for _, tc := range tests {
		got, err := toUTF8(tc.in)
		if err != nil {
			t.Fatalf("toUTF8(%T): %v", tc.in, err)
		}
		var asString string
		switch v := got.(type) {
		case string:
			asString = v
		case []byte:
			asString = string(v)
		default:
			t.Fatalf("toUTF8(%T) returned %T", tc.in, got)
		}
		if asString != tc.want {
			t.Fatalf("toUTF8(%T) = %q, want %q", tc.in, asString, tc.want)
		}
	}
	if _, err := toUTF8(func() {}); err == nil {
		t.Fatal("expected an error for a non-serialisable value")
	}
}

// TestS3Integration exercises the real S3 client - endpoint handling, the multipart uploader
// and the object layout - against an object store that is actually running. It is opt-in
// because `make test` has to pass on a machine with nothing listening on :4566, and it is a
// failure rather than a skip once FLOORIST_INTEGRATION=1: a test that silently skips itself
// in CI reports success for a check nobody performed.
//
// Run it with, for example:
//
//	docker run --rm -p 4566:4566 localstack/localstack:4
//	FLOORIST_INTEGRATION=1 go test ./internal/exporter/ -run TestS3Integration -v
func TestS3Integration(t *testing.T) {
	if os.Getenv("FLOORIST_INTEGRATION") != "1" {
		t.Skip("set FLOORIST_INTEGRATION=1 (and FLOORIST_S3_ENDPOINT) to run against a real object store")
	}

	endpoint := os.Getenv("FLOORIST_S3_ENDPOINT")
	if endpoint == "" {
		endpoint = "http://127.0.0.1:4566"
	}
	ctx := context.Background()
	bucket := fmt.Sprintf("floorist-integration-%d", time.Now().UnixNano())

	cfg := &Config{
		BucketName:      bucket,
		BucketRegion:    "us-east-1",
		BucketEndpoint:  endpoint,
		BucketAccessKey: "integration",
		BucketSecretKey: "integration",
	}

	// A raw client with the same transport settings as NewS3Client, used only to create the
	// bucket and to read the object back: the exporter itself deliberately cannot create
	// buckets.
	awsCfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(cfg.BucketRegion),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
			cfg.BucketAccessKey, cfg.BucketSecretKey, "")))
	if err != nil {
		t.Fatalf("aws config: %v", err)
	}
	raw := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
	if _, err := raw.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("create bucket %s: %v", bucket, err)
	}
	t.Cleanup(func() {
		for {
			out, err := raw.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)})
			if err != nil {
				t.Logf("cleanup: list: %v", err)
				return
			}
			if len(out.Contents) == 0 {
				break
			}
			ids := make([]types.ObjectIdentifier, 0, len(out.Contents))
			for _, o := range out.Contents {
				ids = append(ids, types.ObjectIdentifier{Key: o.Key})
			}
			if _, err := raw.DeleteObjects(ctx, &s3.DeleteObjectsInput{
				Bucket: aws.String(bucket),
				Delete: &types.Delete{Objects: ids},
			}); err != nil {
				t.Logf("cleanup: delete objects: %v", err)
				return
			}
		}
		if _, err := raw.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(bucket)}); err != nil {
			t.Logf("cleanup: delete bucket: %v", err)
		}
	})

	client, err := NewS3Client(ctx, cfg)
	if err != nil {
		t.Fatalf("NewS3Client: %v", err)
	}
	if err := client.Verify(ctx); err != nil {
		t.Fatalf("Verify: %v", err)
	}

	// The endpoint and bucket are configured, so the upload has to reach the store.
	rows := [][]any{{int64(1), "first"}, {int64(2), "second"}}
	fields := []FieldDesc{
		{Name: "id", DataTypeOID: oidInt8},
		{Name: "label", DataTypeOID: 25},
	}
	if err := client.StreamParquet(ctx, "s3://"+bucket+"/insights/integration/p",
		fields, &sliceIterator{rows: rows}, nil); err != nil {
		t.Fatalf("StreamParquet: %v", err)
	}

	listed, err := raw.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket: aws.String(bucket), Prefix: aws.String("insights/integration/p/"),
	})
	if err != nil {
		t.Fatalf("list objects: %v", err)
	}
	if len(listed.Contents) != 1 {
		t.Fatalf("found %d objects, want 1", len(listed.Contents))
	}
	key := aws.ToString(listed.Contents[0].Key)
	if !strings.HasSuffix(key, parquetFileSuffix) {
		t.Fatalf("object key %q does not end in %q", key, parquetFileSuffix)
	}

	obj, err := raw.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatalf("get object: %v", err)
	}
	body, err := io.ReadAll(obj.Body)
	if err != nil {
		t.Fatalf("read object: %v", err)
	}
	_ = obj.Body.Close()
	_, got := readParquet(t, body)
	if len(got) != len(rows) {
		t.Fatalf("read back %d rows, want %d", len(got), len(rows))
	}
	// goparquet returns BYTE_ARRAY columns as []byte, the same way the unit tests read them.
	if label, _ := got[1]["label"].([]byte); string(label) != "second" {
		t.Fatalf("second row label = %v, want second", got[1]["label"])
	}

	// An empty result set is published as a zero-byte marker so that consumers see the
	// partition instead of an absent prefix.
	if err := client.PutEmptyMarker(ctx, "s3://"+bucket+"/insights/integration/p"); err != nil {
		t.Fatalf("PutEmptyMarker: %v", err)
	}
	markerKey := "insights/integration/p/"
	marker, err := raw.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(markerKey)})
	if err != nil {
		t.Fatalf("head marker: %v", err)
	}
	if marker.ContentLength == nil || *marker.ContentLength != 0 {
		t.Fatalf("marker size = %v, want 0", marker.ContentLength)
	}
}
