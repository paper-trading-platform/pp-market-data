package reader

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strings"
)

// Dataset is an opened dataset: its manifest has been read and checked, and its folder holds
// exactly the files the manifest lists.
type Dataset struct {
	Manifest *Manifest
	src      Source
	id       string
}

// OpenDataset reads and checks <datasetID>/manifest.json, then lists the dataset's files: a file
// the manifest lists that is missing, and a tick file (*.csv.gz) the manifest does not list, are
// both errors, as the format says. No tick file is read here. Errors that say the dataset is not
// valid wrap ErrInvalidDataset.
func OpenDataset(ctx context.Context, src Source, datasetID string) (*Dataset, error) {
	if datasetID == "" || strings.ContainsAny(datasetID, "/\\:\x00") || !fs.ValidPath(datasetID) {
		return nil, fmt.Errorf("%w: bad dataset id %q", ErrInvalidDataset, datasetID)
	}
	rc, err := src.Open(ctx, datasetID+"/manifest.json")
	if err != nil {
		return nil, fmt.Errorf("open %s/manifest.json: %w", datasetID, err)
	}
	m, err := readManifest(rc)
	_ = rc.Close() // read-only; a failed close loses nothing
	if err != nil {
		return nil, err
	}
	listed, err := src.List(ctx, datasetID+"/")
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", datasetID, err)
	}
	have := make(map[string]bool, len(listed))
	for _, p := range listed {
		have[strings.TrimPrefix(p, datasetID+"/")] = true
	}
	inManifest := map[string]bool{}
	for _, s := range m.Symbols {
		for _, f := range s.Files {
			inManifest[f.Path] = true
			if !have[f.Path] {
				return nil, fmt.Errorf("%w: %s is listed in the manifest but the file is missing", ErrInvalidDataset, f.Path)
			}
		}
	}
	for p := range have {
		if strings.HasSuffix(p, ".csv.gz") && !inManifest[p] {
			return nil, fmt.Errorf("%w: %s is a tick file that is not listed in the manifest", ErrInvalidDataset, p)
		}
	}
	return &Dataset{Manifest: m, src: src, id: datasetID}, nil
}

// Stream returns a merged stream over every symbol of the dataset. Nothing is read until the
// first call to Next. Close it when done.
//
// ctx is the life of the stream: files are opened with it (an S3 object stays tied to the
// context it was opened with), so cancel it only to stop the stream for good. The context
// given to each Next only lets that one call give up.
func (d *Dataset) Stream(ctx context.Context) (*Stream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s := &Stream{}
	for _, e := range d.Manifest.Symbols {
		s.readers = append(s.readers, newSymbolReader(ctx, d.src, d.id, e))
	}
	return s, nil
}

// ErrClosed is returned by Next after Close.
var ErrClosed = errors.New("reader: stream is closed")

// Stream merges the symbols of a dataset into one stream ordered by (TsUs, Symbol, Seq). It
// holds one row per symbol, so its memory does not depend on the size of the dataset. It is
// not safe for concurrent use.
type Stream struct {
	readers     []*symbolReader
	filled      int // readers whose first row is in the heap
	heads       tickHeap
	needAdvance bool  // heads[0] was returned: replace it with its symbol's next row
	err         error // the error that ended the stream: io.EOF, or a fatal one; sticky
	closed      bool
}

// Next returns the next tick in order. It returns:
//   - a *RowError for a bad row: the row is skipped, nothing is queued, and the next call goes on;
//   - io.EOF when every file has been read;
//   - any other error (a *ChecksumError, a *FileError, an I/O error) when the stream cannot go
//     on: every later call returns the same error;
//   - the context's error if ctx is done; that one is not sticky and the call can be retried.
//
// A file's rows are returned before its checksum is known, so a *ChecksumError can follow rows
// of the file it names. Each symbol is read one row ahead, and a symbol's next row is read at the
// start of the call after the one that returned its current row, so a row error is returned
// at that point, in the position of the bad row among its symbol's rows.
func (s *Stream) Next(ctx context.Context) (Tick, error) {
	if s.closed {
		return Tick{}, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return Tick{}, err
	}
	if s.err == nil {
		if err := s.step(ctx); err != nil {
			var re *RowError
			switch {
			case errors.As(err, &re):
				return Tick{}, err // the state is intact: the next call reads on past the bad row
			case ctx.Err() != nil && errors.Is(err, ctx.Err()):
				return Tick{}, err // this call gave up; the stream is untouched and can be retried
			default:
				s.err = err
			}
		}
	}
	if s.err != nil {
		return Tick{}, s.err
	}
	s.needAdvance = true
	return s.heads[0].tick, nil
}

// step brings the heap to the state where heads[0] is the next tick, or returns io.EOF when
// there is none, a *RowError for a bad row met on the way (call again), or the error that
// stops the stream.
func (s *Stream) step(ctx context.Context) error {
	for s.filled < len(s.readers) {
		if err := s.load(ctx, s.readers[s.filled], nil); err != nil {
			return err
		}
		s.filled++
	}
	if s.needAdvance {
		if err := s.load(ctx, s.heads[0].r, s.heads[0]); err != nil {
			return err
		}
		s.needAdvance = false
	}
	if len(s.heads) == 0 {
		return io.EOF
	}
	return nil
}

// load reads one row of r: into the heap as a new head (h is nil), or in place of h, which is
// heads[0]. A symbol with no rows left leaves the heap. A bad row is returned as its *RowError.
func (s *Stream) load(ctx context.Context, r *symbolReader, h *head) error {
	t, err := r.read(ctx)
	switch {
	case err == nil:
		if h == nil {
			heap.Push(&s.heads, &head{tick: t, r: r})
		} else {
			h.tick = t
			heap.Fix(&s.heads, 0)
		}
		return nil
	case errors.Is(err, io.EOF):
		if h != nil {
			heap.Pop(&s.heads)
		}
		return nil
	default:
		return err
	}
}

// Close releases the open files. It is safe to call more than once.
func (s *Stream) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	var first error
	for _, r := range s.readers {
		if err := r.close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

type head struct {
	tick Tick
	r    *symbolReader
}

type tickHeap []*head

func (h tickHeap) Len() int { return len(h) }
func (h tickHeap) Less(i, j int) bool {
	a, b := h[i].tick, h[j].tick
	if a.TsUs != b.TsUs {
		return a.TsUs < b.TsUs
	}
	if a.Symbol != b.Symbol {
		return a.Symbol < b.Symbol
	}
	return a.Seq < b.Seq
}
func (h tickHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *tickHeap) Push(x any)   { *h = append(*h, x.(*head)) }
func (h *tickHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}
