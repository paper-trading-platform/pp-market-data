package control

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/publish"
	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/replay"
)

// Deps is everything a real session is built from.
type Deps struct {
	Datasets reader.Source // where the dataset folders are (a folder, or S3)
	// NewTicks makes the producer of `ticks` for a replay of the dataset with the manifest's
	// datasetId. NewDLQ makes the producer of `ticks.dlq`. Both are made at every start and closed
	// when the replay ends, so a stop leaves no connection behind.
	NewTicks     func(datasetID string) (*publish.Producer, error)
	NewDLQ       func() (*publish.Producer, error)
	Clock        replay.Clock
	Log          *slog.Logger
	FlushTimeout time.Duration // how long a stop waits for the queued records (default 10 s)
	// LoadMultiplier is LOAD_MULTIPLIER (E13.1): 0 or 1 is off; N > 1 publishes every valid tick plus
	// N-1 synthetic copies. A replay whose dataset has a symbol that cannot take the copy suffix
	// does not start.
	LoadMultiplier int
}

// NewFactory returns the Factory of real sessions: the reader's merged stream, through the
// validation pipeline, paced by the scheduler, into Kafka.
func NewFactory(d Deps) Factory {
	if d.Log == nil {
		d.Log = slog.New(slog.DiscardHandler)
	}
	if d.FlushTimeout <= 0 {
		d.FlushTimeout = 10 * time.Second
	}
	if d.Clock == nil {
		d.Clock = replay.RealClock()
	}
	return func(ctx context.Context, datasetID string, speed int) (Session, error) {
		ds, err := reader.OpenDataset(ctx, d.Datasets, datasetID)
		switch {
		case errors.Is(err, fs.ErrNotExist) && !errors.Is(err, reader.ErrInvalidDataset):
			return nil, ErrDatasetNotFound
		case errors.Is(err, reader.ErrInvalidDataset):
			return nil, &DatasetInvalidError{ID: datasetID, Reason: err.Error()}
		case err != nil:
			return nil, fmt.Errorf("open dataset %s: %w", datasetID, err)
		}
		if d.LoadMultiplier > 1 {
			symbols := make([]string, len(ds.Manifest.Symbols))
			for i, s := range ds.Manifest.Symbols {
				symbols[i] = s.Symbol
			}
			if err := publish.CheckLoadSymbols(symbols, d.LoadMultiplier); err != nil {
				return nil, &ValidationError{Fields: map[string][]string{"datasetId": {err.Error()}}}
			}
		}
		sched, err := replay.New(d.Clock, speed)
		if err != nil {
			return nil, &ValidationError{Fields: map[string][]string{"speed": {err.Error()}}}
		}
		stream, err := ds.Stream(ctx)
		if err != nil {
			return nil, err
		}
		ticks, err := d.NewTicks(ds.Manifest.DatasetID)
		if err != nil {
			_ = stream.Close()
			return nil, fmt.Errorf("ticks producer: %w", err)
		}
		dlq, err := d.NewDLQ()
		if err != nil {
			_ = ticks.Close(ctx)
			_ = stream.Close()
			return nil, fmt.Errorf("dlq producer: %w", err)
		}
		pipe, err := publish.NewPipeline(ticks, dlq, publish.PipelineOptions{DatasetID: ds.Manifest.DatasetID, LoadMultiplier: d.LoadMultiplier})
		if err != nil {
			_ = ticks.Close(ctx)
			_ = dlq.Close(ctx)
			_ = stream.Close()
			return nil, err
		}
		return &session{sched: sched, stream: stream, pipe: pipe, ticks: ticks, dlq: dlq, flush: d.FlushTimeout, log: d.Log, dataset: datasetID}, nil
	}
}

type session struct {
	sched   *replay.Scheduler
	stream  *reader.Stream
	pipe    *publish.Pipeline
	ticks   *publish.Producer
	dlq     *publish.Producer
	flush   time.Duration
	log     *slog.Logger
	dataset string
}

// Run replays until the stream ends, ctx is done, or something fails, and then flushes both
// producers (with a context of its own, so that a cancelled replay still delivers what it queued)
// and closes everything.
func (s *session) Run(ctx context.Context) error {
	err := s.sched.Run(ctx, s.pipe.Filter(s.stream.Next), s.pipe.Emit)
	fctx, cancel := context.WithTimeout(context.Background(), s.flush)
	defer cancel()
	cerr := errors.Join(s.ticks.Close(fctx), s.dlq.Close(fctx), s.stream.Close())
	if st := s.pipe.Stats(); len(st.DLQ) > 0 {
		s.log.Warn("ticks sent to the dead-letter queue", "dataset", s.dataset, "byReason", st.DLQ)
	}
	if cerr != nil {
		s.log.Error("flushing at the end of the replay failed: queued records may be lost", "dataset", s.dataset, "error", cerr.Error())
		cerr = fmt.Errorf("%w: %w", errFlush, cerr)
	}
	return errors.Join(err, cerr)
}

func (s *session) Pause()  { s.sched.Pause() }
func (s *session) Resume() { s.sched.Resume() }

func (s *session) SetSpeed(speed int) error {
	if err := s.sched.SetSpeed(speed); err != nil {
		return &ValidationError{Fields: map[string][]string{"speed": {err.Error()}}}
	}
	return nil
}

func (s *session) Stats() SessionStats {
	ps, ts := s.pipe.Stats(), s.ticks.Stats()
	return SessionStats{Published: ts.Published, Synthetic: ps.Synthetic, DLQ: ps.DLQ, QueueDepth: ts.QueueDepth}
}

func (s *session) Position() (int64, int64) {
	p := s.sched.Position()
	return p.LastTsUs, p.Emitted
}

// Autostart starts the configured dataset once, at boot (REPLAY_AUTOSTART_DATASET). An empty
// dataset id does nothing. A failure is returned: a service asked to autostart that cannot
// should not come up pretending it did.
func Autostart(ctx context.Context, c *Controller, datasetID string, speed int) error {
	if datasetID == "" {
		return nil
	}
	if _, err := c.Start(ctx, datasetID, speed); err != nil {
		return fmt.Errorf("autostart of dataset %s: %w", datasetID, err)
	}
	return nil
}

// Serve runs the API on the listener until ctx is done, then shuts down in order: the running
// replay is stopped and flushed (within grace), and the HTTP server stops accepting and finishes
// the requests in flight. It returns nil on a clean shutdown.
func Serve(ctx context.Context, srv *http.Server, l net.Listener, c *Controller, grace time.Duration) error {
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(l) }()
	select {
	case err := <-errc:
		return err // the server failed on its own
	case <-ctx.Done():
	}
	gctx, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	var errs []error
	// No new requests first (a late /start would meet a cancelled context), then the replay.
	if err := srv.Shutdown(gctx); err != nil {
		errs = append(errs, err)
	}
	switch c.Status().State {
	case Running, Paused:
		if _, err := c.Stop(gctx); err != nil {
			var ill *IllegalTransitionError
			if !errors.As(err, &ill) { // "already stopped" by someone else is fine
				errs = append(errs, err)
			}
		}
	}
	if err := c.Wait(gctx); err != nil {
		errs = append(errs, err)
	}
	if err := <-errc; err != nil && !errors.Is(err, http.ErrServerClosed) {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
