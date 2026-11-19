//go:build integration

package reader

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// Reads the valid sample from a real S3 API (the SeaweedFS of the dev stack) and compares it
// with the same sample from disk. Run with the stack up (`make up` in the umbrella):
//
//	S3_ACCESS_KEY=... S3_SECRET_KEY=... go test -tags integration ./internal/reader/
//
// The keys are the S3_ACCESS_KEY and S3_SECRET_KEY of deploy/compose/.env. S3_ENDPOINT
// (default localhost:8333) and S3_BUCKET (default ticks) can be set too. Without the keys the
// test is skipped, and says so. The sample is uploaded under a fresh prefix and removed after.
func TestIntegrationSeaweedFSEqualsDisk(t *testing.T) {
	access, secret := os.Getenv("S3_ACCESS_KEY"), os.Getenv("S3_SECRET_KEY")
	if access == "" || secret == "" {
		t.Skip("set S3_ACCESS_KEY and S3_SECRET_KEY (deploy/compose/.env) to run against the dev stack")
	}
	endpoint := getenv("S3_ENDPOINT", "localhost:8333")
	bucket := getenv("S3_BUCKET", "ticks")
	prefix := fmt.Sprintf("it-e2-1-%d", time.Now().UnixNano())
	ctx := context.Background()

	cli, err := minio.New(endpoint, &minio.Options{Creds: credentials.NewStaticV4(access, secret, ""), Region: "us-east-1", BucketLookup: minio.BucketLookupPath})
	if err != nil {
		t.Fatal(err)
	}
	var uploaded []string
	t.Cleanup(func() {
		for _, k := range uploaded {
			_ = cli.RemoveObject(ctx, bucket, k, minio.RemoveObjectOptions{})
		}
	})
	root := filepath.Join(testdata, "valid")
	err = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		key := prefix + "/valid/" + filepath.ToSlash(rel)
		// Over plain HTTP minio-go signs the body in aws-chunked form; SeaweedFS 3.83 decodes it
		// but forwards the encoded Content-Length to its filer, which fails with "unexpected EOF".
		// An unsigned plain body avoids that.
		if _, err := cli.FPutObject(ctx, bucket, key, p, minio.PutObjectOptions{DisableContentSha256: true}); err != nil {
			return fmt.Errorf("upload %s: %w", key, err)
		}
		uploaded = append(uploaded, key)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	src, err := NewS3Source(S3Config{Endpoint: endpoint, Bucket: bucket, Prefix: prefix, AccessKey: access, SecretKey: secret})
	if err != nil {
		t.Fatal(err)
	}
	ds, err := OpenDataset(ctx, src, "valid")
	if err != nil {
		t.Fatal(err)
	}
	s, err := ds.Stream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	got, rowErrs, final := drain(t, s)
	if final != nil || len(rowErrs) != 0 {
		t.Fatalf("%v %v", final, rowErrs)
	}
	want, _, _ := drain(t, openStream(t, testdata, "valid"))
	sameTicks(t, got, want)
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
