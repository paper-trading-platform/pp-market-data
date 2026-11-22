package consume

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// checkFunc is a Checker made of a function.
type checkFunc func(Tick) *Rejection

func (f checkFunc) Check(t Tick) *Rejection { return f(t) }

func TestATickTheCheckerRefusesGoesToTheRejecterAndNeverToTheHandlers(t *testing.T) {
	src := &fakeSource{polls: [][]Record{{rec(0, 0, 1), rec(0, 1, 2), rec(0, 2, 3), rec(0, 3, 4)}}}
	var mu sync.Mutex
	var handled []int64
	var rejected []Rejected
	c, err := newConsumer(Config{
		MaxBatch: 10, Logger: quiet(),
		Quality: checkFunc(func(tk Tick) *Rejection {
			if tk.Seq%2 == 0 {
				return &Rejection{Code: "even", Message: "seq is even"}
			}
			return nil
		}),
		Rejecter: rejectFunc(func(_ context.Context, r Rejected) error {
			mu.Lock()
			defer mu.Unlock()
			rejected = append(rejected, r)
			return nil
		}),
		Handlers: []Handler{handlerFunc(func(_ context.Context, b []Tick) error {
			mu.Lock()
			defer mu.Unlock()
			for _, tk := range b {
				handled = append(handled, tk.Seq)
			}
			return nil
		})},
	}, src, sleepContext)
	if err != nil {
		t.Fatal(err)
	}
	run(t, c, func() bool { src.mu.Lock(); defer src.mu.Unlock(); return len(src.commits) == 1 })

	mu.Lock()
	defer mu.Unlock()
	if len(handled) != 2 || handled[0] != 1 || handled[1] != 3 {
		t.Fatalf("handled %v, want [1 3]", handled)
	}
	if len(rejected) != 2 {
		t.Fatalf("rejected %d, want 2", len(rejected))
	}
	for _, r := range rejected {
		if r.Code != "even" || r.Reason != "seq is even" || len(r.Value) == 0 || r.Topic != "ticks" {
			t.Fatalf("rejected %+v: the code, the reason and the original record must travel with it", r)
		}
	}
	if len(src.commits) != 1 || len(src.commits[0]) != 1 || src.commits[0][0].Offset != 3 {
		t.Fatalf("commits %+v: all four records are done, the highest offset is committed", src.commits)
	}
}

func TestADecodeFailureIsRejectedWithTheInvalidTickCode(t *testing.T) {
	bad := Record{Topic: "ticks", Partition: 0, Offset: 1, Key: []byte("k"), Value: []byte("{not json")}
	src := &fakeSource{polls: [][]Record{{rec(0, 0, 1), bad}}}
	var got []Rejected
	var mu sync.Mutex
	c, err := newConsumer(Config{
		MaxBatch: 10, Logger: quiet(),
		Rejecter: rejectFunc(func(_ context.Context, r Rejected) error { mu.Lock(); got = append(got, r); mu.Unlock(); return nil }),
		Handlers: []Handler{handlerFunc(func(context.Context, []Tick) error { return nil })},
	}, src, sleepContext)
	if err != nil {
		t.Fatal(err)
	}
	run(t, c, func() bool { src.mu.Lock(); defer src.mu.Unlock(); return len(src.commits) == 1 })
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || got[0].Code != CodeInvalidTick || string(got[0].Key) != "k" || string(got[0].Value) != "{not json" {
		t.Fatalf("got %+v", got)
	}
}

func TestARejecterThatFailsHoldsBackTheCommit(t *testing.T) {
	src := &fakeSource{polls: [][]Record{{rec(0, 0, 1)}}}
	attempts := 0
	c, err := newConsumer(Config{
		MaxBatch: 10, Logger: quiet(), BackoffMin: 1, BackoffMax: 1,
		Quality: checkFunc(func(Tick) *Rejection { return &Rejection{Code: "x", Message: "refused"} }),
		Rejecter: rejectFunc(func(context.Context, Rejected) error {
			attempts++
			if attempts < 3 {
				return context.DeadlineExceeded // the DLQ topic is down
			}
			return nil
		}),
		Handlers: []Handler{handlerFunc(func(context.Context, []Tick) error { return nil })},
	}, src, sleepContext)
	if err != nil {
		t.Fatal(err)
	}
	run(t, c, func() bool { src.mu.Lock(); defer src.mu.Unlock(); return len(src.commits) == 1 })
	if attempts != 3 {
		t.Fatalf("attempts %d: a DLQ publish that fails must be retried, and the batch is committed only after it worked", attempts)
	}
}
