package reader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Source is where datasets live: a folder or an S3 bucket. Paths are relative, use forward
// slashes and start with the dataset id (for example "valid/manifest.json").
type Source interface {
	// Open returns the file's bytes. A file that does not exist gives an error that wraps
	// fs.ErrNotExist.
	Open(ctx context.Context, path string) (io.ReadCloser, error)
	// List returns the paths of every file under the prefix (a folder, with or without a
	// trailing slash), recursively, sorted.
	List(ctx context.Context, prefix string) ([]string, error)
}

// FSSource reads datasets from a folder on disk.
type FSSource struct{ root string }

// NewFSSource returns a source for the datasets under root.
func NewFSSource(root string) *FSSource { return &FSSource{root: root} }

func (s *FSSource) resolve(p string) (string, error) {
	if !fs.ValidPath(p) || strings.ContainsAny(p, "\\:\x00") {
		return "", fmt.Errorf("bad path %q", p)
	}
	return filepath.Join(s.root, filepath.FromSlash(p)), nil
}

// Open implements Source.
func (s *FSSource) Open(ctx context.Context, p string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	full, err := s.resolve(p)
	if err != nil {
		return nil, err
	}
	return os.Open(full)
}

// List implements Source.
func (s *FSSource) List(ctx context.Context, prefix string) ([]string, error) {
	prefix = strings.TrimSuffix(prefix, "/")
	full, err := s.resolve(prefix)
	if err != nil {
		return nil, err
	}
	var out []string
	err = filepath.WalkDir(full, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		if d.IsDir() {
			return nil
		}
		rel, rerr := filepath.Rel(s.root, p)
		if rerr != nil {
			return rerr
		}
		out = append(out, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	sort.Strings(out)
	return out, nil
}
