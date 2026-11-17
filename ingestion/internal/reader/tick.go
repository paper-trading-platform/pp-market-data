// Package reader streams a tick dataset (the E0.2 format) from disk or S3 and merges its
// symbols into one time-ordered stream, in constant memory.
package reader

import (
	"errors"
	"fmt"
	"io"
)

// Side is the aggressor side of a trade.
type Side uint8

// The three sides of the format.
const (
	SideUnknown Side = iota
	SideBuy
	SideSell
)

func (s Side) String() string {
	switch s {
	case SideBuy:
		return "buy"
	case SideSell:
		return "sell"
	default:
		return "unknown"
	}
}

func parseSide(b []byte) (Side, bool) {
	switch string(b) {
	case "buy":
		return SideBuy, true
	case "sell":
		return SideSell, true
	case "unknown":
		return SideUnknown, true
	}
	return 0, false
}

// Tick is one trade. Price and Qty are integers at scale 8 (1.00000000 is 100000000); there
// is no floating point anywhere in this package.
type Tick struct {
	Symbol string
	TsUs   int64 // microseconds since the Unix epoch, UTC
	Seq    int64 // per symbol, from 1, passed through unchanged
	Price  int64
	Qty    int64
	Side   Side
}

// ErrInvalidDataset is wrapped by every error that says the dataset as a whole is not valid
// (manifest problems, missing or unlisted files).
var ErrInvalidDataset = errors.New("invalid dataset")

// RowError is one bad row. The row is skipped and the stream goes on: the next call to Next
// continues after it, so a caller can send the error to a dead-letter topic and carry on.
// Its text is "<file>:<line>: <reason>", the format of the contract's validator.
type RowError struct {
	File   string // path inside the dataset, as in the manifest
	Line   int    // 1-based; line 1 is the header
	Reason string
}

func (e *RowError) Error() string { return fmt.Sprintf("%s:%d: %s", e.File, e.Line, e.Reason) }

// ChecksumError says the compressed bytes of a file do not match the manifest's SHA-256. It is
// found at the end of the file, after the rows of that file were already returned (a hash needs
// all the bytes, and the file is never read twice). It ends the stream: every later call to
// Next returns the same error.
type ChecksumError struct {
	File string
	Want string
	Got  string
}

func (e *ChecksumError) Error() string {
	return fmt.Sprintf("%s: sha256 does not match the manifest (want %s, got %s)", e.File, e.Want, e.Got)
}

// FileError says a file disagrees with its manifest entry in some way other than the checksum
// (the number of rows, a bad gzip stream, a read failure). Like ChecksumError it ends the
// stream, and it is found at the end of the file or where reading failed.
type FileError struct {
	File   string
	Reason string
	Err    error // the underlying error, if any
}

func (e *FileError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s: %s: %v", e.File, e.Reason, e.Err)
	}
	return fmt.Sprintf("%s: %s", e.File, e.Reason)
}

// Unwrap returns the underlying error, except io.EOF: a *FileError ends the stream with a
// failure, and a caller that tests errors.Is(err, io.EOF) for "the end" must never mistake it
// for a clean end.
func (e *FileError) Unwrap() error {
	if errors.Is(e.Err, io.EOF) {
		return nil
	}
	return e.Err
}
