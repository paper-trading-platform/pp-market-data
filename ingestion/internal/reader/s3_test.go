package reader

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// fakeS3 serves a folder as a bucket, path-style, with just the calls the reader makes:
// ListObjectsV2 and GET/HEAD of an object. It records what it was asked.
type fakeS3 struct {
	t      *testing.T
	bucket string
	root   string // the folder the bucket holds
	seen   []string
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.seen = append(f.seen, r.Method+" "+r.URL.Path+"?"+r.URL.RawQuery)
	if r.Header.Get("Authorization") == "" {
		http.Error(w, "unsigned", http.StatusForbidden)
		return
	}
	p := strings.TrimPrefix(r.URL.Path, "/")
	bucket, key, _ := strings.Cut(p, "/")
	if bucket != f.bucket {
		http.Error(w, "wrong bucket: path-style addressing expected", http.StatusNotFound)
		return
	}
	if key == "" && r.URL.Query().Get("list-type") == "2" {
		f.list(w, r.URL.Query().Get("prefix"))
		return
	}
	b, err := os.ReadFile(filepath.Join(f.root, filepath.FromSlash(key)))
	if err != nil {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		_, _ = fmt.Fprint(w, `<?xml version="1.0"?><Error><Code>NoSuchKey</Code><Message>nope</Message></Error>`)
		return
	}
	w.Header().Set("Content-Length", fmt.Sprint(len(b)))
	w.Header().Set("ETag", `"x"`)
	w.Header().Set("Last-Modified", "Mon, 04 Jan 2026 00:00:00 GMT")
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(b)
}

func (f *fakeS3) list(w http.ResponseWriter, prefix string) {
	var keys []string
	_ = filepath.WalkDir(f.root, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			rel, _ := filepath.Rel(f.root, p)
			if k := filepath.ToSlash(rel); strings.HasPrefix(k, prefix) {
				keys = append(keys, k)
			}
		}
		return nil
	})
	sort.Strings(keys)
	type content struct {
		Key          string
		Size         int
		LastModified string
		ETag         string
	}
	res := struct {
		XMLName      xml.Name `xml:"ListBucketResult"`
		Name         string
		Prefix       string
		KeyCount     int
		MaxKeys      int
		EncodingType string
		IsTruncated  bool
		Contents     []content
	}{Name: f.bucket, Prefix: prefix, KeyCount: len(keys), MaxKeys: 1000, EncodingType: "url"}
	for _, k := range keys {
		res.Contents = append(res.Contents, content{Key: url.QueryEscape(k), Size: 1, LastModified: "2026-01-04T00:00:00.000Z", ETag: `"x"`})
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(res)
}

func newFakeS3(t *testing.T, root string) (*fakeS3, S3Config) {
	t.Helper()
	f := &fakeS3{t: t, bucket: "ticks", root: root}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, S3Config{Endpoint: strings.TrimPrefix(srv.URL, "http://"), Bucket: "ticks", AccessKey: "ak", SecretKey: "sk"}
}

func TestS3SourceGivesTheSameStreamAsDisk(t *testing.T) {
	for _, prefix := range []string{"", "datasets"} {
		t.Run("prefix="+prefix, func(t *testing.T) {
			root := testdata
			if prefix != "" { // the bucket holds the datasets inside a folder
				root = t.TempDir()
				copyTree(t, testdata, filepath.Join(root, prefix))
			}
			f, cfg := newFakeS3(t, root)
			cfg.Prefix = prefix
			src, err := NewS3Source(cfg)
			if err != nil {
				t.Fatal(err)
			}
			ds, err := OpenDataset(context.Background(), src, "valid")
			if err != nil {
				t.Fatalf("OpenDataset over S3: %v (requests: %v)", err, f.seen)
			}
			s, err := ds.Stream(context.Background())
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
			for _, r := range f.seen {
				if strings.Contains(r, "location") {
					t.Errorf("the client asked for the bucket location (%s); the region is configured", r)
				}
			}
		})
	}
}

func TestS3ChecksumAndMissingFileErrorsMatchDisk(t *testing.T) {
	_, cfg := newFakeS3(t, filepath.Join(testdata, "invalid"))
	src, err := NewS3Source(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := OpenDataset(ctx, src, "missing-file"); err == nil || !strings.Contains(err.Error(), "BTCUSDT-2026-01-02.csv.gz") {
		t.Fatalf("missing file over S3: %v", err)
	}
	ds, err := OpenDataset(ctx, src, "wrong-sha256")
	if err != nil {
		t.Fatal(err)
	}
	s, _ := ds.Stream(ctx)
	defer func() { _ = s.Close() }()
	_, _, final := drain(t, s)
	var ce *ChecksumError
	if !errors.As(final, &ce) {
		t.Fatalf("final %v, want *ChecksumError", final)
	}
}

func TestS3OpenOfAMissingObjectWrapsNotExist(t *testing.T) {
	_, cfg := newFakeS3(t, testdata)
	src, _ := NewS3Source(cfg)
	_, err := src.Open(context.Background(), "valid/nothing.csv.gz")
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("got %v, want fs.ErrNotExist", err)
	}
}

func TestS3ConfigIsChecked(t *testing.T) {
	if _, err := NewS3Source(S3Config{Bucket: "b"}); err == nil {
		t.Fatal("no endpoint must be refused")
	}
	if _, err := NewS3Source(S3Config{Endpoint: "x:1"}); err == nil {
		t.Fatal("no bucket must be refused")
	}
}
