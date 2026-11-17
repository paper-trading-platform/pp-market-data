package reader

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"time"
)

const (
	header      = "symbol,ts_us,seq,price,qty,side"
	lineBufSize = 64 << 10
)

// symbolReader streams the ticks of one symbol over its files, one file open at a time. It
// checks every row and keeps the running state (the next seq, the last timestamp) that a row
// is judged against. It is not safe for concurrent use.
type symbolReader struct {
	src     Source
	id      string // dataset id, the first element of every path
	symbol  string
	files   []FileEntry
	next    int // index of the next file to open
	cur     *fileReader
	wantSeq int64 // the seq the next row must have
	altSeq  int64 // after a seq gap: the seq that, if the next row has it, says the gap was real; 0 if none
	open    context.Context
	lastTs  int64 // ts_us of the last row returned
}

func newSymbolReader(open context.Context, src Source, id string, e SymbolEntry) *symbolReader {
	return &symbolReader{src: src, id: id, symbol: e.Symbol, files: e.Files, wantSeq: 1, open: open}
}

// read returns the next good tick of the symbol. It returns a *RowError for a bad row (the
// row is skipped; call again), io.EOF after the last file, and any other error for a failure
// that ends the symbol (a checksum mismatch, a bad file, an I/O error).
func (r *symbolReader) read(ctx context.Context) (Tick, error) {
	for {
		if err := ctx.Err(); err != nil {
			return Tick{}, err
		}
		if r.cur == nil {
			if r.next == len(r.files) {
				return Tick{}, io.EOF
			}
			f, err := r.openFile(r.files[r.next])
			if err != nil {
				return Tick{}, err
			}
			r.cur = f
			r.next++
		}
		tick, err := r.cur.readRow(r)
		switch {
		case err == nil:
			return tick, nil
		case errors.Is(err, io.EOF):
			ferr := r.cur.finish()
			r.cur = nil
			if ferr != nil {
				return Tick{}, ferr
			}
		default:
			return Tick{}, err // a *RowError, or a fatal error
		}
	}
}

func (r *symbolReader) close() error {
	if r.cur == nil {
		return nil
	}
	err := r.cur.close()
	r.cur = nil
	return err
}

func (r *symbolReader) openFile(e FileEntry) (*fileReader, error) {
	rc, err := r.src.Open(r.open, r.id+"/"+e.Path)
	if err != nil {
		return nil, &FileError{File: e.Path, Reason: "cannot open", Err: err}
	}
	h := sha256.New()
	tee := io.TeeReader(rc, h)
	zr, err := gzip.NewReader(tee)
	if err != nil {
		_ = rc.Close()
		return nil, &FileError{File: e.Path, Reason: "not a gzip file", Err: err}
	}
	day, _ := time.Parse("2006-01-02", e.Date) // validated with the manifest
	return &fileReader{
		entry: e, rc: rc, tee: tee, hash: h, zr: zr,
		br:       bufio.NewReaderSize(zr, lineBufSize),
		dayStart: day.UnixMicro(),
	}, nil
}

// fileReader is one open day file.
type fileReader struct {
	entry    FileEntry
	rc       io.ReadCloser
	tee      io.Reader // rc, feeding hash; every read of the compressed bytes goes through it
	hash     hash.Hash // over the compressed bytes, as they are read
	zr       *gzip.Reader
	br       *bufio.Reader
	dayStart int64
	line     int   // lines read so far, the header included
	rows     int64 // data lines read so far, good or bad
	closed   bool
}

func (f *fileReader) rowErr(reason string, args ...any) *RowError {
	return &RowError{File: f.entry.Path, Line: f.line, Reason: fmt.Sprintf(reason, args...)}
}

// readLine returns the next line without its LF. The slice is valid until the next call.
// A line longer than the buffer is reported as too long, and the rest of it is dropped.
func (f *fileReader) readLine() (line []byte, tooLong bool, err error) {
	line, err = f.br.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		for errors.Is(err, bufio.ErrBufferFull) {
			_, err = f.br.ReadSlice('\n')
		}
		f.line++
		return nil, true, nilIfEOF(err)
	}
	if err != nil && (!errors.Is(err, io.EOF) || len(line) == 0) {
		return nil, false, err
	}
	f.line++
	return bytes.TrimSuffix(line, []byte{'\n'}), false, nil
}

func nilIfEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

// readRow returns the next good tick of the file, a *RowError, io.EOF at the end of the file,
// or a *FileError when the stream cannot be read.
func (f *fileReader) readRow(r *symbolReader) (Tick, error) {
	if f.line == 0 {
		line, tooLong, err := f.readLine()
		if err != nil {
			return Tick{}, f.readFailure(err)
		}
		if tooLong || string(line) != header {
			return Tick{}, f.rowErr("header must be %s", header)
		}
	}
	line, tooLong, err := f.readLine()
	if err != nil {
		return Tick{}, f.readFailure(err)
	}
	f.rows++
	if tooLong {
		return Tick{}, f.rowErr("line is longer than %d bytes", lineBufSize)
	}
	return f.parseRow(r, line)
}

func (f *fileReader) readFailure(err error) error {
	if errors.Is(err, io.EOF) {
		return io.EOF
	}
	return &FileError{File: f.entry.Path, Reason: "cannot read", Err: err}
}

// parseRow checks one data line. The first thing wrong with it is the error. The row's seq is
// still counted when it parses, so one bad row is one error and not a chain of them.
func (f *fileReader) parseRow(r *symbolReader, line []byte) (Tick, error) {
	var fields [6][]byte
	rest := line
	for i := 0; i < 5; i++ {
		j := bytes.IndexByte(rest, ',')
		if j < 0 {
			return Tick{}, f.rowErr("expected 6 fields, got %d", i+1)
		}
		fields[i], rest = rest[:j], rest[j+1:]
	}
	if bytes.IndexByte(rest, ',') >= 0 {
		return Tick{}, f.rowErr("expected 6 fields, got more")
	}
	fields[5] = rest

	// seq: a row with the expected seq uses it up, good or bad, so one bad row is one error and
	// not a chain. A row that jumps ahead is an error, and the symbol is not moved on at once:
	// if the next row has the expected seq the jump was a corrupt number (one error in all), and
	// if it has the seq after the jump, rows really were lost and the symbol goes on from there.
	seq, seqOK := parseSeq(fields[2])
	if seqOK && seq != r.wantSeq && seq == r.altSeq {
		r.wantSeq = seq
	}
	if seqOK && seq == r.wantSeq {
		r.altSeq = 0
		defer func() { r.wantSeq = seq + 1 }()
	}

	if string(fields[0]) != r.symbol {
		return Tick{}, f.rowErr("symbol must be %s", r.symbol)
	}
	ts, ok := parseUint(fields[1])
	if !ok {
		return Tick{}, f.rowErr("ts_us must be a decimal integer")
	}
	if ts < f.dayStart || ts >= f.dayStart+dayMicros {
		return Tick{}, f.rowErr("ts_us is outside the file's UTC day")
	}
	if ts < r.lastTs {
		return Tick{}, f.rowErr("ts_us goes back: rows are not sorted")
	}
	if !seqOK {
		return Tick{}, f.rowErr("seq must be a positive integer without leading zeros")
	}
	if seq != r.wantSeq {
		if seq > r.wantSeq {
			r.altSeq = seq + 1
		}
		return Tick{}, f.rowErr("seq gap: expected %d, got %d", r.wantSeq, seq)
	}
	price, ok := parseDecimal8(fields[3])
	if !ok {
		return Tick{}, f.rowErr("price must be greater than 0 with exactly 8 decimals")
	}
	qty, ok := parseDecimal8(fields[4])
	if !ok {
		return Tick{}, f.rowErr("qty must be greater than 0 with exactly 8 decimals")
	}
	side, ok := parseSide(fields[5])
	if !ok {
		return Tick{}, f.rowErr("side must be buy, sell or unknown")
	}
	r.lastTs = ts
	return Tick{Symbol: r.symbol, TsUs: ts, Seq: seq, Price: price, Qty: qty, Side: side}, nil
}

// finish runs at the end of a file: it reads whatever the gzip reader left unread so the hash
// covers every byte, closes the file, and compares the checksum and the row count with the
// manifest.
func (f *fileReader) finish() error {
	_, err := io.Copy(io.Discard, f.tee)
	cerr := f.close()
	if err != nil {
		return &FileError{File: f.entry.Path, Reason: "cannot read", Err: err}
	}
	if cerr != nil {
		return &FileError{File: f.entry.Path, Reason: "cannot close", Err: cerr}
	}
	got := hex.EncodeToString(f.hash.Sum(nil))
	if got != f.entry.SHA256 {
		return &ChecksumError{File: f.entry.Path, Want: f.entry.SHA256, Got: got}
	}
	if f.rows != f.entry.Rows {
		return &FileError{File: f.entry.Path, Reason: fmt.Sprintf("rows: the manifest says %d, the file has %d", f.entry.Rows, f.rows)}
	}
	return nil
}

func (f *fileReader) close() error {
	if f.closed {
		return nil
	}
	f.closed = true
	return f.rc.Close()
}
