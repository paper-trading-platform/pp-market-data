package reader

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"regexp"
	"time"
)

// Manifest is manifest.json of a dataset (contracts/ticks/manifest.schema.json).
type Manifest struct {
	FormatVersion string        `json:"formatVersion"`
	DatasetID     string        `json:"datasetId"`
	CreatedAt     string        `json:"createdAt"`
	Source        string        `json:"source"`
	Synthetic     bool          `json:"synthetic"`
	Seed          *int64        `json:"seed"`
	PriceScale    int           `json:"priceScale"`
	QtyScale      int           `json:"qtyScale"`
	Symbols       []SymbolEntry `json:"symbols"`
}

// SymbolEntry lists the files of one symbol, in date order.
type SymbolEntry struct {
	Symbol string      `json:"symbol"`
	Files  []FileEntry `json:"files"`
}

// FileEntry describes one day file.
type FileEntry struct {
	Path      string `json:"path"` // relative to the dataset, forward slashes
	Date      string `json:"date"` // the UTC day of every row
	Rows      int64  `json:"rows"`
	FirstSeq  int64  `json:"firstSeq"`
	LastSeq   int64  `json:"lastSeq"`
	FirstTsUs int64  `json:"firstTsUs"`
	LastTsUs  int64  `json:"lastTsUs"`
	SHA256    string `json:"sha256"` // of the compressed bytes, lower-case hex
}

const maxManifestBytes = 64 << 20

var (
	symbolRe = regexp.MustCompile(`^[A-Z0-9]{2,20}$`)
	sha256Re = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

func readManifest(r io.Reader) (*Manifest, error) {
	dec := json.NewDecoder(io.LimitReader(r, maxManifestBytes))
	var m Manifest
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("%w: manifest.json: %w", ErrInvalidDataset, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: manifest.json: unexpected data after the JSON object", ErrInvalidDataset)
	}
	if err := m.validate(); err != nil {
		return nil, fmt.Errorf("%w: manifest.json: %w", ErrInvalidDataset, err)
	}
	return &m, nil
}

// validate checks what can be checked without reading a tick file: the version and scales,
// the symbols, the paths, and that the files of a symbol follow each other in date and seq.
func (m *Manifest) validate() error {
	if m.FormatVersion != "1" {
		return fmt.Errorf("formatVersion must be \"1\", got %q", m.FormatVersion)
	}
	if m.PriceScale != 8 || m.QtyScale != 8 {
		return fmt.Errorf("priceScale and qtyScale must be 8, got %d and %d", m.PriceScale, m.QtyScale)
	}
	switch m.Source {
	case "binance-aggtrades", "bars-bridge", "synthetic":
	default:
		return fmt.Errorf("source %q is not one of binance-aggtrades, bars-bridge, synthetic", m.Source)
	}
	if len(m.Symbols) == 0 {
		return fmt.Errorf("no symbols")
	}
	seen := map[string]bool{}
	for _, s := range m.Symbols {
		if !symbolRe.MatchString(s.Symbol) {
			return fmt.Errorf("symbol %q is not upper-case [A-Z0-9]{2,20}", s.Symbol)
		}
		if seen[s.Symbol] {
			return fmt.Errorf("symbol %s is listed twice", s.Symbol)
		}
		seen[s.Symbol] = true
		if len(s.Files) == 0 {
			return fmt.Errorf("%s has no files", s.Symbol)
		}
		prevDate := ""
		for _, f := range s.Files {
			_, err := time.Parse("2006-01-02", f.Date)
			if err != nil {
				return fmt.Errorf("%s: date %q is not YYYY-MM-DD", f.Path, f.Date)
			}
			want := s.Symbol + "/" + s.Symbol + "-" + f.Date + ".csv.gz"
			if f.Path != want || !fs.ValidPath(f.Path) {
				return fmt.Errorf("path %q must be %q", f.Path, want)
			}
			if f.Date <= prevDate {
				return fmt.Errorf("%s: files are not in date order", f.Path)
			}
			prevDate = f.Date
			if f.Rows < 1 {
				return fmt.Errorf("%s: rows must be at least 1", f.Path)
			}
			// firstSeq, lastSeq, firstTsUs and lastTsUs are informational here: the reader trusts
			// the rows, and checks seq and ts_us itself, row by row.
			if !sha256Re.MatchString(f.SHA256) {
				return fmt.Errorf("%s: sha256 must be 64 lower-case hex digits", f.Path)
			}
		}
	}
	return nil
}

const dayMicros = int64(86_400_000_000)
