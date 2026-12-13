package control

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/publish"
)

// A slow factory (a slow store, a slow broker) must not hold up Status or the other calls.
func TestAStartThatIsStillOpeningTheDatasetDoesNotBlockStatusOrAnotherStart(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{})
	var once sync.Once
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := New(base, func(_ context.Context, _ string, _ int) (Session, error) {
		once.Do(func() { close(entered) })
		<-release
		return newFake(), nil
	}, nil)
	started := make(chan error, 1)
	go func() { _, err := c.Start(ctx, "sample", 1); started <- err }()
	<-entered
	if s := c.Status(); s.State != Idle { // answers at once, in the state it was
		t.Fatalf("status %+v", s)
	}
	var ill *IllegalTransitionError
	if _, err := c.Start(ctx, "sample", 1); !errors.As(err, &ill) || !strings.Contains(ill.Detail, "already starting") {
		t.Fatalf("a second start while one is opening: %v", err)
	}
	close(release)
	if err := <-started; err != nil {
		t.Fatal(err)
	}
	if c.Status().State != Running {
		t.Fatalf("state %s", c.Status().State)
	}
}

func TestAStartThatTakesTooLongFailsAndLeavesTheControllerIdle(t *testing.T) {
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := New(base, func(rctx context.Context, _ string, _ int) (Session, error) {
		<-rctx.Done() // the watchdog cancels it
		return newFake(), nil
	}, nil)
	// shrink the watchdog for the test: a factory that only returns after cancellation
	c.base = base
	old := startTimeoutForTest(50 * time.Millisecond)
	defer old()
	if _, err := c.Start(ctx, "sample", 1); err == nil || !strings.Contains(err.Error(), "took longer") {
		t.Fatalf("got %v", err)
	}
	if c.Status().State != Idle {
		t.Fatalf("state %s", c.Status().State)
	}
}

// A panic in the replay goroutine must not take the process down: the state ends stopped.
func TestAPanicInTheReplayEndsStoppedAndTheControllerLives(t *testing.T) {
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := New(base, func(context.Context, string, int) (Session, error) { return &panicRun{}, nil }, nil)
	if _, err := c.Start(ctx, "sample", 1); err != nil {
		t.Fatal(err)
	}
	if err := c.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if c.Status().State != Stopped {
		t.Fatalf("state %s", c.Status().State)
	}
}

type panicRun struct{ stuckSession }

func (*panicRun) Run(context.Context) error { panic("bug in the replay") }

// A stop whose own context expires says so as a 409 with a plain sentence, not a bare 500.
func TestStopThatCannotFinishInTimeIsAClearConflict(t *testing.T) {
	stuck := make(chan struct{})
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := New(base, func(context.Context, string, int) (Session, error) { return &stuckSession{release: stuck}, nil }, nil)
	if _, err := c.Start(ctx, "sample", 1); err != nil {
		t.Fatal(err)
	}
	short, cancelShort := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancelShort()
	_, err := c.Stop(short)
	var ill *IllegalTransitionError
	if !errors.As(err, &ill) || !strings.Contains(ill.Detail, "still stopping") {
		t.Fatalf("got %v", err)
	}
	close(stuck)
}

// A flush that fails at the end of a replay is reported, also when the replay was stopped.
func TestAFailedFlushOnStopIsReportedNotSwallowed(t *testing.T) {
	r := newRig(t)
	bad := &flushFails{memSink: r.ticks}
	f := NewFactory(Deps{
		Datasets: r.source(),
		NewTicks: func(id string) (*publish.Producer, error) {
			return publish.New(bad, publish.Options{DatasetID: id, QueueSize: 10})
		},
		NewDLQ:       func() (*publish.Producer, error) { return publish.NewRaw(r.dlq, 10) },
		Clock:        r.clk,
		FlushTimeout: time.Second,
	})
	sess, err := f(context.Background(), "valid", 1)
	if err != nil {
		t.Fatal(err)
	}
	rctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sess.Run(rctx) }()
	r.clk.WaitPending(1)
	cancel()
	err = <-done
	if !errors.Is(err, context.Canceled) || !errors.Is(err, errFlush) {
		t.Fatalf("got %v, want the cancel and the flush failure", err)
	}
}

type flushFails struct{ *memSink }

func (*flushFails) Flush(context.Context) error { return errors.New("broker unreachable") }

func TestARealReasonStaysOutOfTheResponseOfAnInvalidDataset(t *testing.T) {
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := New(base, func(context.Context, string, int) (Session, error) {
		return nil, &DatasetInvalidError{ID: "sample", Reason: `open C:\secret\datasets\sample\manifest.json: boom`}
	}, nil)
	srv := httptest.NewServer(Handler(c, nil, testGuard))
	defer srv.Close()
	res, body := send(t, "POST", srv.URL+"/start", `{"datasetId":"sample"}`)
	if res.StatusCode != 500 || strings.Contains(string(body), "secret") || strings.Contains(string(body), "manifest.json") {
		t.Fatalf("%d %s", res.StatusCode, body)
	}
}

func TestSpeedNullIsAValidationErrorAndABadSpeedIsA400InAnyState(t *testing.T) {
	c, _ := newCtl(t, "sample")
	srv := httptest.NewServer(Handler(c, nil, testGuard))
	defer srv.Close()
	for _, tc := range []struct{ path, body string }{
		{"/start", `{"datasetId":"sample","speed":null}`},
		{"/speed", `{"speed":null}`},
		{"/speed", `{"speed":500}`}, // in the idle state, where a legal speed would be a 409
		{"/speed", `{"speed":"fast"}`},
	} {
		if res, body := send(t, "POST", srv.URL+tc.path, tc.body); res.StatusCode != 400 {
			t.Errorf("%s %s: %d %s", tc.path, tc.body, res.StatusCode, body)
		}
	}
	if res, _ := send(t, "POST", srv.URL+"/speed", `{"speed":5}`); res.StatusCode != 409 {
		t.Errorf("a good speed while idle must be a 409, got %d", res.StatusCode)
	}
}

// startTimeoutForTest sets the start watchdog and returns the function that restores it.
func startTimeoutForTest(d time.Duration) func() {
	old := startTimeout
	startTimeout = d
	return func() { startTimeout = old }
}
