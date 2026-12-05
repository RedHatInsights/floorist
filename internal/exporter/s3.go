package exporter

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

type S3Client struct {
	bucket   string
	client   *s3.Client
	endpoint string
}

func NewS3Client(ctx context.Context, cfg *Config) (*S3Client, error) {
	awsCfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(cfg.BucketRegion))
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

func (c *S3Client) PutEmptyMarker(ctx context.Context, path string) error {
	_, err := c.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(path + "/"), Body: nil})
	return err
}

func (c *S3Client) UploadParquet(ctx context.Context, target string, fields []interface{}, rows [][]any) error {
	// Placeholder: TODO parquet-go write
	return nil
}
