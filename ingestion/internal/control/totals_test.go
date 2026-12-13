package control

import "testing"

func TestTotalsAddUpEveryReplayAndNeverGoDownAcrossAStop(t *testing.T) {
	c, f := newCtl(t, "sample")
	if tot := c.Totals(); tot.Published != 0 || len(tot.DLQ) != 0 || tot.QueueDepth != 0 {
		t.Fatalf("idle totals %+v", tot)
	}
	if _, err := c.Start(ctx, "sample", 1); err != nil {
		t.Fatal(err)
	}
	f.last().mu.Lock()
	f.last().stats = SessionStats{Published: 10, DLQ: map[string]uint64{"INVALID_PRICE": 2}, QueueDepth: 4}
	f.last().mu.Unlock()
	tot := c.Totals()
	if tot.Published != 10 || tot.DLQ["INVALID_PRICE"] != 2 || tot.QueueDepth != 4 {
		t.Fatalf("running totals %+v", tot)
	}
	if _, err := c.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	tot = c.Totals() // the session is counted once, as finished
	if tot.Published != 10 || tot.DLQ["INVALID_PRICE"] != 2 || tot.QueueDepth != 0 {
		t.Fatalf("after stop %+v", tot)
	}
	if _, err := c.Start(ctx, "sample", 1); err != nil {
		t.Fatal(err)
	}
	f.last().mu.Lock()
	f.last().stats = SessionStats{Published: 5, DLQ: map[string]uint64{"INVALID_PRICE": 1, "ROW_ERROR": 3}}
	f.last().mu.Unlock()
	tot = c.Totals()
	if tot.Published != 15 || tot.DLQ["INVALID_PRICE"] != 3 || tot.DLQ["ROW_ERROR"] != 3 {
		t.Fatalf("second replay totals %+v", tot)
	}
	close(f.last().finish) // the dataset ends by itself
	if err := c.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if again := c.Totals(); again.Published != 15 || again.DLQ["ROW_ERROR"] != 3 {
		t.Fatalf("after the natural end %+v", again)
	}
}

// Totals are read while sessions start and stop: no race, and the count never decreases.
func TestTotalsNeverDecreaseWhileSessionsComeAndGo(t *testing.T) {
	c, f := newCtl(t, "sample")
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 30; i++ {
			if _, err := c.Start(ctx, "sample", 1); err != nil {
				return
			}
			s := f.last()
			s.mu.Lock()
			s.stats = SessionStats{Published: 7}
			s.mu.Unlock()
			if _, err := c.Stop(ctx); err != nil {
				return
			}
			if err := c.Wait(ctx); err != nil {
				return
			}
		}
	}()
	var last uint64
	for open := true; open; {
		select {
		case <-done:
			open = false
		default:
		}
		if p := c.Totals().Published; p < last {
			t.Fatalf("the counter went from %d to %d", last, p)
		} else {
			last = p
		}
	}
}

func TestSyntheticTotalsAddUpLikeThePublishedOnes(t *testing.T) {
	c, f := newCtl(t, "sample")
	if _, err := c.Start(ctx, "sample", 1); err != nil {
		t.Fatal(err)
	}
	f.last().mu.Lock()
	f.last().stats = SessionStats{Published: 100, Synthetic: 90}
	f.last().mu.Unlock()
	if tot := c.Totals(); tot.Synthetic != 90 {
		t.Fatalf("running %+v", tot)
	}
	if _, err := c.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if tot := c.Totals(); tot.Synthetic != 90 {
		t.Fatalf("after stop %+v", tot)
	}
	if _, err := c.Start(ctx, "sample", 1); err != nil {
		t.Fatal(err)
	}
	f.last().mu.Lock()
	f.last().stats = SessionStats{Published: 10, Synthetic: 9}
	f.last().mu.Unlock()
	if tot := c.Totals(); tot.Synthetic != 99 || tot.Published != 110 {
		t.Fatalf("second replay %+v", tot)
	}
}
