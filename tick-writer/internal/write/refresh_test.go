package write

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
)

type call struct{ from, to time.Time }

type refreshHarness struct {
	now   time.Time
	calls []call
	fail  error
	in    *Inserter
}

func newRefreshHarness() *refreshHarness {
	h := &refreshHarness{now: time.Date(2026, 3, 2, 12, 0, 0, 0, time.UTC)}
	h.in = New(Config{
		Now:          func() time.Time { return h.now },
		RefreshEvery: 5 * time.Second,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		RefreshFunc: func(_ context.Context, from, to time.Time) error {
			h.calls = append(h.calls, call{from, to})
			return h.fail
		},
	})
	return h
}

func at(h, m, s int) time.Time { return time.Date(2026, 3, 2, h, m, s, 0, time.UTC) }

func TestNothingIsRefreshedWhenNothingWasWritten(t *testing.T) {
	h := newRefreshHarness()
	h.now = h.now.Add(time.Hour)
	h.in.Refresh(context.Background())
	if len(h.calls) != 0 {
		t.Fatalf("%d refreshes with nothing written", len(h.calls))
	}
}

func TestManyWritesGiveOneRefreshOfTheWholeRangeUpToTheLastTick(t *testing.T) {
	h := newRefreshHarness()
	for i := 0; i < 100; i++ { // 100 flushes in one interval
		h.in.noteWritten(at(12, 0, i%50), at(12, 0, i%50+1))
	}
	h.in.noteWritten(at(12, 0, 0), at(12, 0, 59))
	h.in.Refresh(context.Background())
	if len(h.calls) != 1 {
		t.Fatalf("%d refreshes; want 1 (debounced)", len(h.calls))
	}
	// to is the last tick, not the end of the day: the open buckets stay real-time (E3.1 README).
	if got := h.calls[0]; !got.from.Equal(at(12, 0, 0)) || !got.to.Equal(at(12, 0, 59)) {
		t.Fatalf("refreshed %v to %v", got.from, got.to)
	}
}

func TestNothingNewMeansNoSecondLiveRefresh(t *testing.T) {
	h := newRefreshHarness()
	h.in.noteWritten(at(12, 0, 0), at(12, 0, 30))
	h.in.Refresh(context.Background())
	h.now = h.now.Add(10 * time.Second) // not idle long enough to finalize
	h.in.Refresh(context.Background())
	if len(h.calls) != 1 {
		t.Fatalf("%d refreshes; want 1", len(h.calls))
	}
}

func TestAnOlderRangeWrittenLaterIsRefreshedToo(t *testing.T) {
	h := newRefreshHarness()
	h.in.noteWritten(at(12, 0, 0), at(12, 0, 30))
	h.in.Refresh(context.Background())
	h.in.noteWritten(at(9, 0, 0), at(9, 5, 0)) // a replay of an older range
	h.in.Refresh(context.Background())
	if len(h.calls) != 2 {
		t.Fatalf("%d refreshes", len(h.calls))
	}
	if got := h.calls[1]; !got.from.Equal(at(9, 0, 0)) {
		t.Fatalf("the older range starts at %v; it must be refreshed", got.from)
	}
}

func TestNoRefreshEverReachesPastTheLastTick(t *testing.T) {
	h := newRefreshHarness()
	h.in.noteWritten(at(12, 0, 0), at(12, 0, 30))
	h.in.Refresh(context.Background())
	h.now = h.now.Add(24 * time.Hour) // a very long pause
	h.in.Refresh(context.Background())
	h.in.Refresh(context.Background())
	if len(h.calls) != 1 {
		t.Fatalf("%d refreshes; a pause must not trigger one", len(h.calls))
	}
	for _, c := range h.calls {
		if c.to.After(at(12, 0, 30)) {
			t.Fatalf("refreshed to %v, past the last tick: it would hide the ticks that come after a pause", c.to)
		}
	}
}

func TestAWriteDuringARefreshIsNotForgotten(t *testing.T) {
	h := newRefreshHarness()
	h.in.noteWritten(at(12, 0, 0), at(12, 0, 30))
	first := true
	h.in.cfg.RefreshFunc = func(_ context.Context, from, to time.Time) error {
		h.calls = append(h.calls, call{from, to})
		if first {
			first = false
			h.in.noteWritten(at(12, 0, 10), at(12, 0, 20)) // inside the range being refreshed
		}
		return nil
	}
	h.in.Refresh(context.Background())
	h.in.Refresh(context.Background())
	if len(h.calls) != 2 {
		t.Fatalf("%d refreshes; the write that arrived during the first must get its own", len(h.calls))
	}
	if !h.calls[1].from.Equal(at(12, 0, 0)) {
		t.Fatalf("second refresh from %v; the range must not have been advanced past the unrefreshed write", h.calls[1].from)
	}
}

func TestAFailedRefreshIsRetriedAndKeepsTheRange(t *testing.T) {
	h := newRefreshHarness()
	h.in.noteWritten(at(12, 0, 0), at(12, 0, 30))
	h.fail = errors.New("database busy")
	h.in.Refresh(context.Background())
	h.fail = nil
	h.in.Refresh(context.Background())
	if len(h.calls) != 2 || !h.calls[1].from.Equal(at(12, 0, 0)) || !h.calls[1].to.Equal(at(12, 0, 30)) {
		t.Fatalf("calls %+v; the retry must cover the same range", h.calls)
	}
	h.in.Refresh(context.Background())
	if len(h.calls) != 2 {
		t.Fatalf("%d refreshes after success; want no more", len(h.calls))
	}
}
