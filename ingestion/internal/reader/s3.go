package reader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"sort"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// S3Config says where the datasets are in an S3-compatible store (SeaweedFS in the dev stack).
// Addressing is always path-style (http://endpoint/bucket/key), which SeaweedFS needs.
type S3Config struct {
	Endpoint  string // host:port, for example localhost:8333
	Bucket    string
	Prefix    string // optional folder inside the bucket that holds the dataset folders
	AccessKey string
	SecretKey string
	UseSSL    bool
	Region    string // default us-east-1
}

// S3Source reads datasets from an S3 bucket.
type S3Source struct {
	client *minio.Client
	bucket string
	prefix string // "" or ending in "/"
}

// NewS3Source returns a source for cfg. It does not contact the store.
func NewS3Source(cfg S3Config) (*S3Source, error) {
	if cfg.Endpoint == "" || cfg.Bucket == "" {
		return nil, errors.New("s3: endpoint and bucket are required")
	}
	region := cfg.Region
	if region == "" {
		region = "us-east-1"
	}
	c, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:        credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure:       cfg.UseSSL,
		Region:       region, // given, so the client never asks the store for it
		BucketLookup: minio.BucketLookupPath,
	})
	if err != nil {
		return nil, fmt.Errorf("s3: %w", err)
	}
	prefix := strings.Trim(cfg.Prefix, "/")
	if prefix != "" {
		prefix += "/"
	}
	return &S3Source{client: c, bucket: cfg.Bucket, prefix: prefix}, nil
}

// Open implements Source. The object's existence is checked here, so a missing file is an
// error at Open and wraps fs.ErrNotExist.
func (s *S3Source) Open(ctx context.Context, p string) (io.ReadCloser, error) {
	if !fs.ValidPath(p) {
		return nil, fmt.Errorf("bad path %q", p)
	}
	obj, err := s.client.GetObject(ctx, s.bucket, s.prefix+p, minio.GetObjectOptions{})
	if err != nil {
		return nil, s.wrap(p, err)
	}
	if _, err := obj.Stat(); err != nil {
		_ = obj.Close()
		return nil, s.wrap(p, err)
	}
	return obj, nil
}

// List implements Source.
func (s *S3Source) List(ctx context.Context, prefix string) ([]string, error) {
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	var out []string
	for o := range s.client.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{Prefix: s.prefix + prefix, Recursive: true}) {
		if o.Err != nil {
			return nil, s.wrap(prefix, o.Err)
		}
		out = append(out, strings.TrimPrefix(o.Key, s.prefix))
	}
	sort.Strings(out)
	return out, nil
}

func (s *S3Source) wrap(p string, err error) error {
	var resp minio.ErrorResponse
	if errors.As(err, &resp) && resp.Code == "NoSuchKey" {
		return fmt.Errorf("s3 %s/%s%s: %w", s.bucket, s.prefix, p, fs.ErrNotExist)
	}
	return fmt.Errorf("s3 %s/%s%s: %w", s.bucket, s.prefix, p, err)
}
