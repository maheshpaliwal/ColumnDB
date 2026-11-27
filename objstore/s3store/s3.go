// Package s3store is the Store for Amazon S3 and S3-compatible servers. In
// the tiered setup it is the backup: it receives every write and is read
// only to refill a node whose local disk is empty.
package s3store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"

	"coldb/objstore"
)

type Config struct {
	Bucket string
	Region string
	// Prefix is put in front of every key, so several databases can share a
	// bucket.
	Prefix string
	// Endpoint points at an S3-compatible server. Empty means AWS.
	Endpoint string
	// PathStyle addresses the bucket in the URL path, which most
	// S3-compatible servers need.
	PathStyle bool
	// AccessKey and SecretKey are optional static credentials. When empty
	// the SDK's default chain is used (environment, profile, instance role).
	AccessKey, SecretKey string
}

type Store struct {
	c      *s3.Client
	bucket string
	prefix string
}

func New(ctx context.Context, cfg Config) (*Store, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("s3store: bucket is required")
	}
	opts := []func(*config.LoadOptions) error{config.WithRegion(cfg.Region)}
	if cfg.AccessKey != "" {
		opts = append(opts, config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, "")))
	}
	awsCfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, err
	}
	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
		}
		o.UsePathStyle = cfg.PathStyle
	})
	return &Store{c: client, bucket: cfg.Bucket, prefix: cfg.Prefix}, nil
}

// CreateBucket makes the bucket if it does not exist. It is meant for local
// test servers; production buckets should be created by whoever owns them.
func (s *Store) CreateBucket(ctx context.Context) error {
	_, err := s.c.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &s.bucket})
	if code := errCode(err); code == "BucketAlreadyOwnedByYou" || code == "BucketAlreadyExists" {
		return nil
	}
	return err
}

func errCode(err error) string {
	var api smithy.APIError
	if errors.As(err, &api) {
		return api.ErrorCode()
	}
	return ""
}

func status(err error) int {
	var re *awshttp.ResponseError
	if errors.As(err, &re) {
		return re.HTTPStatusCode()
	}
	return 0
}

func isNotFound(err error) bool {
	code := errCode(err)
	return code == "NoSuchKey" || code == "NotFound" || status(err) == http.StatusNotFound
}

func (s *Store) Get(ctx context.Context, key string) ([]byte, string, error) {
	out, err := s.c.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: aws.String(s.prefix + key)})
	if err != nil {
		if isNotFound(err) {
			return nil, "", objstore.ErrNotFound
		}
		return nil, "", err
	}
	data, err := io.ReadAll(out.Body)
	return data, aws.ToString(out.ETag), errors.Join(err, out.Body.Close())
}

func (s *Store) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	k := aws.String(s.prefix + key)
	if n <= 0 {
		// A zero-length read only asks whether the object exists.
		_, err := s.c.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &s.bucket, Key: k})
		if isNotFound(err) {
			return nil, objstore.ErrNotFound
		}
		return []byte{}, err
	}
	out, err := s.c.GetObject(ctx, &s3.GetObjectInput{
		Bucket: &s.bucket, Key: k, Range: aws.String(fmt.Sprintf("bytes=%d-%d", off, off+n-1)),
	})
	if err != nil {
		switch {
		case isNotFound(err):
			return nil, objstore.ErrNotFound
		case errCode(err) == "InvalidRange" || status(err) == http.StatusRequestedRangeNotSatisfiable:
			return []byte{}, nil // the range starts at or past the end
		}
		return nil, err
	}
	data, err := io.ReadAll(out.Body)
	return data, errors.Join(err, out.Body.Close())
}

func (s *Store) Put(ctx context.Context, key string, data []byte) (string, error) {
	out, err := s.c.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &s.bucket, Key: aws.String(s.prefix + key), Body: bytes.NewReader(data),
	})
	if err != nil {
		return "", err
	}
	return aws.ToString(out.ETag), nil
}

func (s *Store) PutIfMatch(ctx context.Context, key string, data []byte, etag string) (string, error) {
	in := &s3.PutObjectInput{Bucket: &s.bucket, Key: aws.String(s.prefix + key), Body: bytes.NewReader(data)}
	if etag == "" {
		in.IfNoneMatch = aws.String("*")
	} else {
		in.IfMatch = aws.String(etag)
	}
	out, err := s.c.PutObject(ctx, in)
	if err != nil {
		code, st := errCode(err), status(err)
		// 412: the condition failed. 409: a concurrent conditional write
		// won. 404 with If-Match: the object to match does not exist.
		if code == "PreconditionFailed" || code == "ConditionalRequestConflict" ||
			st == http.StatusPreconditionFailed || st == http.StatusConflict || etag != "" && isNotFound(err) {
			return "", objstore.ErrPrecondition
		}
		return "", err
	}
	return aws.ToString(out.ETag), nil
}

func (s *Store) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	p := s3.NewListObjectsV2Paginator(s.c, &s3.ListObjectsV2Input{
		Bucket: &s.bucket, Prefix: aws.String(s.prefix + prefix),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, o := range page.Contents {
			keys = append(keys, strings.TrimPrefix(aws.ToString(o.Key), s.prefix))
		}
	}
	return keys, nil // S3 lists in key order
}

func (s *Store) Delete(ctx context.Context, key string) error {
	_, err := s.c.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &s.bucket, Key: aws.String(s.prefix + key)})
	return err
}
