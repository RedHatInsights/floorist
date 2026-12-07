package exporter

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/apache/arrow/go/v18/arrow"
	_ "github.com/apache/arrow/go/v18/arrow/array"
	_ "github.com/apache/arrow/go/v18/arrow/memory"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	goparquet "github.com/fraugster/parquet-go"
	"github.com/fraugster/parquet-go/parquet"
	"github.com/fraugster/parquet-go/parquetschema"
	"github.com/google/uuid"
)

type S3API interface {
	HeadBucket(ctx context.Context, params *s3.HeadBucketInput, optFns ...func(*s3.Options)) (*s3.HeadBucketOutput, error)
	ListObjectsV2(ctx context.Context, params *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
	PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	DeleteObjects(ctx context.Context, params *s3.DeleteObjectsInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectsOutput, error)
}

type S3Client struct {
	bucket       string // physical bucket (no slash)
	bucketPrefix string // embedded prefix from AWS_BUCKET like "metrics/prefix"
	rawBucket    string // original AWS_BUCKET for Bucket() compat
	client       S3API
	endpoint     string
}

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

func (c *S3Client) physicalKey(key string) string {
	key = strings.TrimPrefix(key, "/")
	if c.bucketPrefix == "" {
		return key
	}
	return c.bucketPrefix + "/" + strings.TrimPrefix(key, "/")
}

func NewS3Client(ctx context.Context, cfg *Config) (*S3Client, error) {
	awsCfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(cfg.BucketRegion),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(cfg.BucketAccessKey, cfg.BucketSecretKey, "")))
	if err != nil {
		return nil, fmt.Errorf("aws config: %w", err)
	}
	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.BucketEndpoint != "" {
			o.BaseEndpoint = aws.String(cfg.BucketEndpoint)
			o.UsePathStyle = true
		}
	})
	bucket, prefix := splitBucket(cfg.BucketName)
	return &S3Client{bucket: bucket, bucketPrefix: prefix, rawBucket: cfg.BucketName, client: client, endpoint: cfg.BucketEndpoint}, nil
}

func (c *S3Client) Bucket() string { return c.rawBucket }

func (c *S3Client) Verify(ctx context.Context) error {
	_, err := c.client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(c.bucket)})
	if err != nil {
		_, err2 := c.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(c.bucket), MaxKeys: aws.Int32(1)})
		if err2 != nil {
			return fmt.Errorf("verify bucket %s: %w", c.bucket, err)
		}
	}
	return nil
}

func (c *S3Client) keyFromTarget(target string) string {
	key := target
	if len(target) > 5 && target[:5] == s3Prefix {
		parts := target[5:]
		for i := 0; i < len(parts); i++ {
			if parts[i] == '/' {
				key = parts[i+1:]
				break
			}
		}
	}
	return key
}

func (c *S3Client) Cleanup(ctx context.Context, target string) error {
	prefix := c.keyFromTarget(target)
	// List and delete all objects under prefix (as Python does wr.s3.delete_objects(target))
	// Use physical bucket and the key includes embedded prefix already via target parsing.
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
				_, err := c.client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
					Bucket: aws.String(c.bucket),
					Delete: &types.Delete{Objects: ids[i:end]},
				})
				if err != nil {
					return fmt.Errorf("cleanup delete %s: %w", prefix, err)
				}
			}
		}
		if out.IsTruncated == nil || !*out.IsTruncated {
			break
		}
		contToken = out.NextContinuationToken
	}
	return nil
}

func arrowTypeForOID(oid uint32) arrow.DataType {
	switch oid {
	case 21:
		return arrow.PrimitiveTypes.Int16
	case 23:
		return arrow.PrimitiveTypes.Int32
	case 20:
		return arrow.PrimitiveTypes.Int64
	case 700:
		return arrow.PrimitiveTypes.Float32
	case 701:
		return arrow.PrimitiveTypes.Float64
	case 16:
		return arrow.FixedWidthTypes.Boolean
	case 1082:
		return arrow.PrimitiveTypes.Date32
	case 1114, 1184:
		return arrow.FixedWidthTypes.Timestamp_s
	case 2950:
		return arrow.BinaryTypes.String
	default:
		return arrow.BinaryTypes.String
	}
}

//nolint:goconst
func parquetTypeForOID(oid uint32) string {
	switch oid {
	case 21:
		return "int32"
	case 23:
		return "int32"
	case 20:
		return "int64"
	case 700:
		return "float"
	case 701:
		return "double"
	case 16:
		return "boolean"
	case 1082:
		return "int32"
	case 1114, 1184:
		return "int64"
	case 2950:
		return "binary"
	default:
		return "binary"
	}
}

func sanitizeFieldName(s string) string {
	b := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' { //nolint:goconst
			b[i] = c
		} else {
			b[i] = '_'
		}
	}
	if len(b) > 0 && b[0] >= '0' && b[0] <= '9' {
		return "_" + string(b)
	}
	return string(b)
}

func parquetSchemaFromFields(fields []FieldDesc) *parquetschema.SchemaDefinition {
	if len(fields) == 0 {
		return nil
	}
	var sb strings.Builder
	sb.WriteString("message floorist {")
	for _, f := range fields {
		name := sanitizeFieldName(f.Name)
		if name == "" {
			name = "col"
		}
		typ := parquetTypeForOID(f.DataTypeOID)
		sb.WriteString(" optional ")
		sb.WriteString(typ)
		sb.WriteString(" ")
		sb.WriteString(name)
		// String types get UTF8 logical annotation after name
		if typ == "binary" {
			sb.WriteString(" (UTF8)")
		}
		sb.WriteString(";")
	}
	sb.WriteString(" }")
	sd, err := parquetschema.ParseSchemaDefinition(sb.String())
	if err != nil {
		return nil
	}
	return sd
}

//nolint:unused
func parquetSchemaFromOIDs(oids []uint32) *parquetschema.SchemaDefinition {
	fields := make([]FieldDesc, len(oids))
	for i, oid := range oids {
		fields[i] = FieldDesc{Name: fmt.Sprintf("col%d", i), DataTypeOID: oid}
	}
	return parquetSchemaFromFields(fields)
}

func (c *S3Client) UploadParquetStream(ctx context.Context, target string, rows [][]any) error {
	// Streaming without typed schema: fallback to string schema via colN
	oids := make([]uint32, 0)
	if len(rows) > 0 {
		oids = make([]uint32, len(rows[0]))
		for i := range oids {
			oids[i] = 25 // TEXTOID -> string
		}
	}
	return c.UploadParquetStreamTyped(ctx, target, oids, rows)
}

func (c *S3Client) UploadParquetStreamTyped(ctx context.Context, target string, oids []uint32, rows [][]any) error {
	fields := make([]FieldDesc, len(oids))
	for i, oid := range oids {
		fields[i] = FieldDesc{Name: fmt.Sprintf("col%d", i), DataTypeOID: oid}
	}
	return c.uploadParquetStreamWithFields(ctx, target, fields, rows)
}

func (c *S3Client) uploadParquetStreamWithFields(ctx context.Context, target string, fields []FieldDesc, rows [][]any) error {
	schema := parquetSchemaFromFields(fields)
	if schema == nil && len(rows) > 0 && len(rows[0]) > 0 {
		fallback := make([]FieldDesc, len(rows[0]))
		for i := range fallback {
			fallback[i] = FieldDesc{Name: fmt.Sprintf("col%d", i), DataTypeOID: 25}
		}
		schema = parquetSchemaFromFields(fallback)
	}
	pr, pw := io.Pipe()
	errCh := make(chan error, 1)
	go func() {
		defer func() { _ = pw.Close() }()
		var fw *goparquet.FileWriter
		if schema != nil {
			fw = goparquet.NewFileWriter(pw, goparquet.WithCompressionCodec(parquet.CompressionCodec_GZIP), goparquet.WithSchemaDefinition(schema))
		} else {
			fw = goparquet.NewFileWriter(pw, goparquet.WithCompressionCodec(parquet.CompressionCodec_GZIP))
		}
		for _, row := range rows {
			rec := make(map[string]any, len(row))
			for i, v := range row {
				name := ""
				if i < len(fields) {
					name = sanitizeFieldName(fields[i].Name)
				}
				if name == "" {
					name = fmt.Sprintf("col%d", i)
				}
				// Stringify for binary columns to avoid type mismatch (e.g., int -> binary)
				if i < len(fields) && fields[i].DataTypeOID == 25 && v != nil {
					if _, ok := v.(string); !ok {
						v = fmt.Sprintf("%v", v)
					}
				}
				rec[name] = v
			}
			if err := fw.AddData(rec); err != nil {
				errCh <- err
				return
			}
		}
		if err := fw.Close(); err != nil {
			errCh <- err
			return
		}
		errCh <- nil
	}()
	key := c.keyFromTarget(target)
	keyFull := key + "/" + uuid.NewString() + ".parquet"
	_, err := c.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(keyFull), Body: pr})
	if err != nil {
		return err
	}
	return <-errCh
}

func (c *S3Client) PutEmptyMarker(ctx context.Context, path string) error {
	key := c.physicalKey(path + "/")
	_, err := c.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(key), Body: nil})
	return err
}

func (c *S3Client) UploadParquet(ctx context.Context, target string, rows [][]any) error {
	if len(rows) == 0 || len(rows[0]) == 0 {
		return nil
	}
	fields := make([]FieldDesc, len(rows[0]))
	for i := range fields {
		fields[i] = FieldDesc{Name: fmt.Sprintf("col%d", i), DataTypeOID: 25}
	}
	schema := parquetSchemaFromFields(fields)
	buf := &bytes.Buffer{}
	var fw *goparquet.FileWriter
	if schema != nil {
		fw = goparquet.NewFileWriter(buf, goparquet.WithCompressionCodec(parquet.CompressionCodec_GZIP), goparquet.WithSchemaDefinition(schema))
	} else {
		fw = goparquet.NewFileWriter(buf, goparquet.WithCompressionCodec(parquet.CompressionCodec_GZIP)) //nolint:goconst
	}
	for _, row := range rows {
		rec := make(map[string]any, len(row))
		for i, v := range row {
			rec[fmt.Sprintf("col%d", i)] = fmt.Sprintf("%v", v)
		}
		if err := fw.AddData(rec); err != nil {
			return err
		}
	}
	if err := fw.Close(); err != nil {
		return err
	}
	key := c.keyFromTarget(target)
	keyFull := key + "/" + uuid.NewString() + ".parquet"
	_, err := c.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(keyFull),
		Body:   bytes.NewReader(buf.Bytes()),
	})
	return err
}

const s3Prefix = "s3://"

func (c *S3Client) UploadParquetTyped(ctx context.Context, target string, oids []uint32, rows [][]any) error {
	fields := make([]FieldDesc, len(oids))
	for i, oid := range oids {
		fields[i] = FieldDesc{Name: fmt.Sprintf("col%d", i), DataTypeOID: oid}
	}
	return c.UploadParquetTypedWithNames(ctx, target, fields, rows)
}

func (c *S3Client) UploadParquetTypedWithNames(ctx context.Context, target string, fields []FieldDesc, rows [][]any) error {
	if len(rows) == 0 {
		return nil
	}
	schema := parquetSchemaFromFields(fields)
	buf := &bytes.Buffer{}
	var fw *goparquet.FileWriter
	if schema != nil {
		fw = goparquet.NewFileWriter(buf, goparquet.WithCompressionCodec(parquet.CompressionCodec_GZIP), goparquet.WithSchemaDefinition(schema))
	} else {
		fw = goparquet.NewFileWriter(buf, goparquet.WithCompressionCodec(parquet.CompressionCodec_GZIP))
	}
	for _, row := range rows {
		rec := make(map[string]any, len(row))
		for i, v := range row {
			name := ""
			if i < len(fields) {
				name = sanitizeFieldName(fields[i].Name)
			}
			if name == "" {
				name = fmt.Sprintf("col%d", i)
			}
			rec[name] = v
		}
		if err := fw.AddData(rec); err != nil {
			return err
		}
	}
	if err := fw.Close(); err != nil {
		return err
	}
	key := c.keyFromTarget(target)
	keyFull := key + "/" + uuid.NewString() + ".parquet"
	_, err := c.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(keyFull),
		Body:   bytes.NewReader(buf.Bytes()),
	})
	return err
}
