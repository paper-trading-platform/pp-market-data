package control

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/publish"
	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/replay"
)

// memSink is a Kafka stand-in: it keeps what it is given, and acknowledges at once.
type memSink struct {
	mu      sync.Mutex
	records []publish.Record
	closed  atomic.Bool
}

func (m *memSink) Produce(_ context.Context, r publish.Record, done func(error)) {
	m.mu.Lock()
	m.records = append(m.records, r)
	m.mu.Unlock()
	done(nil)
}
func (m *memSink) Flush(context.Context) error { return nil }
func (m *memSink) Close()                      { m.closed.Store(true) }
func (m *memSink) all() []publish.Record {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]publish.Record(nil), m.records...)
}

type rig struct {
	t     *testing.T
	root  string
	clk   *replay.FakeClock
	ticks *memSink
	dlq   *memSink
	ds    []string // dataset ids given to NewTicks
}

func copyDir(t *testing.T, from, to string) {
	t.Helper()
	err := filepath.WalkDir(from, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(from, p)
		dst := filepath.Join(to, rel)
		if d.IsDir() {
			return os.MkdirAll(dst, 0o755)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(dst, b, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func newRig(t *testing.T) *rig {
	t.Helper()
	root := t.TempDir()
	copyDir(t, filepath.Join("testdata", "valid"), filepath.Join(root, "valid"))
	copyDir(t, filepath.Join("testdata", "invalid", "price-zero"), filepath.Join(root, "price-zero"))
	copyDir(t, filepath.Join("testdata", "invalid", "missing-file"), filepath.Join(root, "missing-file"))
	return &rig{t: t, root: root, clk: replay.NewFakeClock(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)), ticks: &memSink{}, dlq: &memSink{}}
}

func (r *rig) source() reader.Source { return reader.NewFSSource(r.root) }

func (r *rig) factory() Factory {
	return NewFactory(Deps{
		Datasets: r.source(),
		NewTicks: func(datasetID string) (*publish.Producer, error) {
			r.ds = append(r.ds, datasetID)
			return publish.New(r.ticks, publish.Options{DatasetID: datasetID, QueueSize: 100})
		},
		NewDLQ:       func() (*publish.Producer, error) { return publish.NewRaw(r.dlq, 100) },
		Clock:        r.clk,
		FlushTimeout: 5 * time.Second,
	})
}

// drive advances the fake clock until the session's Run returns.
func (r *rig) drive(done <-chan error) error {
	for {
		select {
		case err := <-done:
			return err
		case <-r.clk.Registered():
			for r.clk.AdvanceToNext() {
			}
		}
	}
}

func (r *rig) runToEnd(id string, speed int) (Session, error) {
	r.t.Helper()
	sess, err := r.factory()(context.Background(), id, speed)
	if err != nil {
		return nil, err
	}
	done := make(chan error, 1)
	go func() { done <- sess.Run(context.Background()) }()
	return sess, r.drive(done)
}

type decoded struct {
	Payload struct {
		Symbol string `json:"symbol"`
		Seq    int64  `json:"seq"`
		TsUs   int64  `json:"tsUs"`
	} `json:"payload"`
}

func TestARealSessionReplaysTheValidSampleIntoTheTicksTopic(t *testing.T) {
	r := newRig(t)
	sess, err := r.runToEnd("valid", 100)
	if err != nil {
		t.Fatal(err)
	}
	recs := r.ticks.all()
	if len(recs) != 80 {
		t.Fatalf("%d records on ticks, want 80", len(recs))
	}
	if len(r.dlq.all()) != 0 {
		t.Fatalf("%d DLQ messages for a clean dataset", len(r.dlq.all()))
	}
	last := map[string]int64{}
	var prevTs int64
	for i, rec := range recs {
		var d decoded
		if err := json.Unmarshal(rec.Value, &d); err != nil {
			t.Fatal(err)
		}
		if string(rec.Key) != d.Payload.Symbol || d.Payload.Seq != last[d.Payload.Symbol]+1 {
			t.Fatalf("record %d: key %q symbol %q seq %d after %d", i, rec.Key, d.Payload.Symbol, d.Payload.Seq, last[d.Payload.Symbol])
		}
		if d.Payload.TsUs < prevTs {
			t.Fatalf("record %d goes back in time", i)
		}
		last[d.Payload.Symbol], prevTs = d.Payload.Seq, d.Payload.TsUs
	}
	ts, n := sess.Position()
	if n != 80 || ts != prevTs {
		t.Fatalf("position %d, %d; want %d, 80", ts, n, prevTs)
	}
	if !r.ticks.closed.Load() || !r.dlq.closed.Load() {
		t.Fatal("the producers were not closed at the end of the replay")
	}
	if len(r.ds) != 1 || r.ds[0] != "valid" {
		t.Fatalf("event dataset ids %v", r.ds)
	}
}

func TestABadRowGoesToTheDLQAndTheRestStillFlows(t *testing.T) {
	r := newRig(t)
	if _, err := r.runToEnd("price-zero", 100); err != nil {
		t.Fatal(err)
	}
	if n := len(r.ticks.all()); n != 79 {
		t.Fatalf("%d on ticks, want 79", n)
	}
	if n := len(r.dlq.all()); n != 1 {
		t.Fatalf("%d on the DLQ, want 1", n)
	}
}

func TestUnknownAndInvalidDatasets(t *testing.T) {
	r := newRig(t)
	f := r.factory()
	if _, err := f(context.Background(), "no-such-set", 1); !errors.Is(err, ErrDatasetNotFound) {
		t.Fatalf("got %v", err)
	}
	var inv *DatasetInvalidError
	if _, err := f(context.Background(), "missing-file", 1); !errors.As(err, &inv) {
		t.Fatalf("got %v, want a DatasetInvalidError", err)
	}
	if _, err := f(context.Background(), "valid", 0); err == nil {
		t.Fatal("speed 0 accepted")
	}
}

// Stop (cancelling the replay's context) ends a session that is waiting for the clock, at once,
// and still closes both producers.
func TestCancellingTheContextEndsASessionWaitingForTheClock(t *testing.T) {
	r := newRig(t)
	sess, err := r.factory()(context.Background(), "valid", 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sess.Run(ctx) }()
	r.clk.WaitPending(1) // waiting for the second tick
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after the cancel")
	}
	if !r.ticks.closed.Load() || !r.dlq.closed.Load() {
		t.Fatal("producers left open")
	}
}

func TestPauseResumeAndSpeedGoThroughTheScheduler(t *testing.T) {
	r := newRig(t)
	sess, err := r.factory()(context.Background(), "valid", 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := sess.SetSpeed(0); err == nil {
		t.Fatal("speed 0 accepted by the session")
	}
	if err := sess.SetSpeed(50); err != nil {
		t.Fatal(err)
	}
	sess.Pause()
	sess.Resume()
	done := make(chan error, 1)
	go func() { done <- sess.Run(context.Background()) }()
	if err := r.drive(done); err != nil {
		t.Fatal(err)
	}
	if len(r.ticks.all()) != 80 {
		t.Fatal("not everything arrived")
	}
}

// The whole thing through the controller: autostart exactly once, status, stop.
func TestAutostartStartsExactlyOnceAndTheControllerStopsIt(t *testing.T) {
	r := newRig(t)
	calls := 0
	f := r.factory()
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := New(base, func(ctx context.Context, id string, speed int) (Session, error) {
		calls++
		return f(ctx, id, speed)
	}, nil)
	if err := Autostart(context.Background(), c, "valid", 5); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || c.Status().State != Running || c.Status().Speed != 5 || c.Status().DatasetID != "valid" {
		t.Fatalf("calls %d, status %+v", calls, c.Status())
	}
	if err := Autostart(context.Background(), c, "valid", 5); err == nil {
		t.Fatal("a second autostart must fail: the replay is running")
	}
	if calls != 1 {
		t.Fatalf("the factory ran %d times", calls)
	}
	r.clk.WaitPending(1)
	if _, err := c.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !r.ticks.closed.Load() {
		t.Fatal("Stop returned before the producers were closed")
	}
}

func TestAutostartWithNoDatasetDoesNothingAndAFailureIsAnError(t *testing.T) {
	r := newRig(t)
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := New(base, r.factory(), nil)
	if err := Autostart(context.Background(), c, "", 1); err != nil || c.Status().State != Idle {
		t.Fatalf("%v %+v", err, c.Status())
	}
	err := Autostart(context.Background(), c, "no-such-set", 1)
	if !errors.Is(err, ErrDatasetNotFound) {
		t.Fatalf("got %v", err)
	}
}

// Shutdown through Serve: the running replay is stopped and flushed, then the server stops.
func TestServeStopsTheReplayAndTheServerOnShutdown(t *testing.T) {
	r := newRig(t)
	base, cancelBase := context.WithCancel(context.Background())
	defer cancelBase()
	c := New(base, r.factory(), nil)
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: Handler(c, nil, testGuard), ReadHeaderTimeout: 5 * time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, srv, l, c, 10*time.Second) }()
	res, _ := send(t, "POST", "http://"+l.Addr().String()+"/start", `{"datasetId":"valid","speed":1}`)
	if res.StatusCode != 200 {
		t.Fatalf("start: %d", res.StatusCode)
	}
	r.clk.WaitPending(1)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("shutdown: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("Serve did not return")
	}
	if c.Status().State != Stopped || !r.ticks.closed.Load() {
		t.Fatalf("state %s, producers closed: %v", c.Status().State, r.ticks.closed.Load())
	}
}

// ---------------------------------------------------------------- load mode (E13.1)

func (r *rig) loadFactory(multiplier int) Factory {
	return NewFactory(Deps{
		Datasets: r.source(),
		NewTicks: func(datasetID string) (*publish.Producer, error) {
			r.ds = append(r.ds, datasetID)
			return publish.New(r.ticks, publish.Options{DatasetID: datasetID, QueueSize: 100})
		},
		NewDLQ:         func() (*publish.Producer, error) { return publish.NewRaw(r.dlq, 100) },
		Clock:          r.clk,
		FlushTimeout:   5 * time.Second,
		LoadMultiplier: multiplier,
	})
}

func TestARealSessionWithAMultiplierPublishesEveryTickNTimesAndMarksTheCopies(t *testing.T) {
	r := newRig(t)
	sess, err := r.loadFactory(3)(context.Background(), "valid", 100)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- sess.Run(context.Background()) }()
	if err := r.drive(done); err != nil {
		t.Fatal(err)
	}
	recs := r.ticks.all()
	if len(recs) != 240 {
		t.Fatalf("%d records, want 80 × 3", len(recs))
	}
	if len(r.dlq.all()) != 0 {
		t.Fatalf("%d DLQ messages: copies must never go to the DLQ", len(r.dlq.all()))
	}
	bySymbol := map[string]int{}
	for _, rec := range recs {
		var d struct {
			Payload struct {
				Symbol    string `json:"symbol"`
				DatasetID string `json:"datasetId"`
			} `json:"payload"`
		}
		if err := json.Unmarshal(rec.Value, &d); err != nil {
			t.Fatal(err)
		}
		bySymbol[d.Payload.Symbol]++
		wantDS := "valid.synthetic"
		if d.Payload.Symbol == "BTCUSDT" || d.Payload.Symbol == "ETHUSDT" {
			wantDS = "valid"
		}
		if d.Payload.DatasetID != wantDS {
			t.Errorf("%s: dataset id %q, want %q", d.Payload.Symbol, d.Payload.DatasetID, wantDS)
		}
	}
	for _, s := range []string{"BTCUSDT", "BTCUSDTX001", "BTCUSDTX002", "ETHUSDT", "ETHUSDTX001", "ETHUSDTX002"} {
		if bySymbol[s] != 40 {
			t.Errorf("%s: %d ticks, want 40", s, bySymbol[s])
		}
	}
	st := sess.Stats()
	if st.Published != 240 || st.Synthetic != 160 {
		t.Fatalf("stats %+v, want 240 published and 160 synthetic", st)
	}
	if _, n := sess.Position(); n != 80 {
		t.Fatalf("the scheduler emitted %d ticks, want 80: copies take no part in pacing", n)
	}
}

func TestASessionWithAMultiplierRefusesASymbolThatCannotTakeTheSuffixBeforeAnythingIsPublished(t *testing.T) {
	r := newRig(t)
	long := "ABCDEFGHIJKLMNOPQ" // 17 letters: 17 + 4 > 20
	dir := filepath.Join(r.root, "long-symbol")
	copyDir(t, filepath.Join("testdata", "valid"), dir)
	if err := os.Rename(filepath.Join(dir, "BTCUSDT"), filepath.Join(dir, long)); err != nil {
		t.Fatal(err)
	}
	entries, _ := os.ReadDir(filepath.Join(dir, long))
	for _, e := range entries {
		if err := os.Rename(filepath.Join(dir, long, e.Name()), filepath.Join(dir, long, strings.ReplaceAll(e.Name(), "BTCUSDT", long))); err != nil {
			t.Fatal(err)
		}
	}
	mpath := filepath.Join(dir, "manifest.json")
	m, err := os.ReadFile(mpath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(mpath, []byte(strings.ReplaceAll(string(m), "BTCUSDT", long)), 0o644); err != nil {
		t.Fatal(err)
	}

	_, err = r.loadFactory(2)(context.Background(), "long-symbol", 1)
	var verr *ValidationError
	if !errors.As(err, &verr) || !strings.Contains(err.Error(), long) {
		t.Fatalf("got %v, want a ValidationError naming %s", err, long)
	}
	if len(r.ds) != 0 {
		t.Fatalf("a producer was made (%v) for a replay that cannot start", r.ds)
	}
	// with the mode off the same dataset is fine
	if _, err := r.loadFactory(1)(context.Background(), "long-symbol", 1); err != nil {
		t.Fatalf("multiplier 1: %v", err)
	}
}
