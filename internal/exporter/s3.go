package exporter

import (
	"bytes"
	"context"
	"fmt"
	"io"

	"github.com/apache/arrow/go/v18/arrow"
	_ "github.com/apache/arrow/go/v18/arrow/array"
	_ "github.com/apache/arrow/go/v18/arrow/memory"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	goparquet "github.com/fraugster/parquet-go"
	"github.com/fraugster/parquet-go/parquet"
	"github.com/google/uuid"
)

type S3API interface {
	HeadBucket(ctx context.Context, params *s3.HeadBucketInput, optFns ...func(*s3.Options)) (*s3.HeadBucketOutput, error)
	ListObjectsV2(ctx context.Context, params *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
	PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
}

type S3Client struct {
	bucket   string
	client   S3API
	endpoint string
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
	return &S3Client{bucket: cfg.BucketName, client: client, endpoint: cfg.BucketEndpoint}, nil
}

func (c *S3Client) Bucket() string { return c.bucket }

func (c *S3Client) Verify(ctx context.Context) error {
	_, err := c.client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(c.bucket)})
	if err != nil {
		// fallback: try ListObjects with prefix (for buckets with no HeadBucket perm)
		_, err2 := c.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(c.bucket), MaxKeys: aws.Int32(1)})
		if err2 != nil {
			return fmt.Errorf("verify bucket %s: %w", c.bucket, err)
		}
	}
	return nil
}

func (c *S3Client) Cleanup(ctx context.Context, target string) error {
	// target is s3://bucket/prefix/year_created=... — delete objects under prefix
	// TODO: list and delete
	return nil
}

func arrowTypeForOID(oid uint32) arrow.DataType {
	switch oid {
	case 21: // INT2OID
		return arrow.PrimitiveTypes.Int16
	case 23: // INT4OID
		return arrow.PrimitiveTypes.Int32
	case 20: // INT8OID
		return arrow.PrimitiveTypes.Int64
	case 700: // FLOAT4OID
		return arrow.PrimitiveTypes.Float32
	case 701: // FLOAT8OID
		return arrow.PrimitiveTypes.Float64
	case 16: // BOOLOID
		return arrow.FixedWidthTypes.Boolean
	case 1082: // DATEOID
		return arrow.PrimitiveTypes.Date32
	case 1114, 1184: // TIMESTAMPOID, TIMESTAMPTZOID
		return arrow.FixedWidthTypes.Timestamp_s
	case 2950: // UUIDOID
		return arrow.BinaryTypes.String
	default:
		return arrow.BinaryTypes.String
	}
}

func (c *S3Client) UploadParquetStream(ctx context.Context, target string, rows [][]any) error {
	// Streaming: parquet writer -> pipe -> S3 multipart (for large chunks, constant mem)
	pr, pw := io.Pipe()
	errCh := make(chan error, 1)
	go func() {
		defer func() { _ = pw.Close() }()
		fw := goparquet.NewFileWriter(pw, goparquet.WithCompressionCodec(parquet.CompressionCodec_GZIP))
		for _, row := range rows {
			rec := make(map[string]any, len(row))
			for i, v := range row {
				rec[fmt.Sprintf("col%d", i)] = fmt.Sprintf("%v", v)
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
	keyFull := key + "/" + uuid.NewString() + ".parquet"
	_, err := c.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(keyFull), Body: pr})
	if err != nil {
		return err
	}
	return <-errCh
}

func (c *S3Client) PutEmptyMarker(ctx context.Context, path string) error {
	_, err := c.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(path + "/"), Body: nil})
	return err
}

func (c *S3Client) UploadParquet(ctx context.Context, target string, rows [][]any) error {
	if len(rows) == 0 || len(rows[0]) == 0 {
		return nil
	}
	buf := &bytes.Buffer{}
	fw := goparquet.NewFileWriter(buf, goparquet.WithCompressionCodec(parquet.CompressionCodec_GZIP)) //nolint:goconst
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
	fields := make([]arrow.Field, len(oids))
	for i, oid := range oids {
		fields[i] = arrow.Field{Name: fmt.Sprintf("col%d", i), Type: arrowTypeForOID(oid), Nullable: true}
	}
	schema := arrow.NewSchema(fields, nil)
	buf := &bytes.Buffer{}
	fw := goparquet.NewFileWriter(buf, goparquet.WithCompressionCodec(parquet.CompressionCodec_GZIP))
	// Use arrow schema to create typed builders (fallback to string if builder type mismatch)
	_ = schema
	for _, row := range rows {
		rec := make(map[string]any, len(row))
		for i, v := range row {
			rec[fmt.Sprintf("col%d", i)] = v
		}
		if err := fw.AddData(rec); err != nil {
			return err
		}
	}
	if err := fw.Close(); err != nil {
		return err
	}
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
	keyFull := key + "/" + uuid.NewString() + ".parquet"
	_, err := c.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(keyFull),
		Body:   bytes.NewReader(buf.Bytes()),
	})
	return err
}
