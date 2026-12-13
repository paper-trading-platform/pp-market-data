package ops

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/control"
)

type fakeReplay struct {
	st  control.Status
	tot control.Totals
}

func (f *fakeReplay) Snapshot() (control.Status, control.Totals) { return f.st, f.tot }

type fakePinger struct {
	err   error
	calls atomic.Int32
	block bool
}

func (f *fakePinger) Ping(ctx context.Context) error {
	f.calls.Add(1)
	if f.block {
		<-ctx.Done()
		return ctx.Err()
	}
	return f.err
}

func get(t *testing.T, h http.Handler, path string) (int, string, http.Header) {
	t.Helper()
	srv := httptest.NewServer(h)
	defer srv.Close()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(res.Body)
	if cerr := res.Body.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, string(b), res.Header
}

func pos(n int64) *int64 { return &n }

func TestHealthzIsReadyWhenKafkaAnswers(t *testing.T) {
	r := &fakeReplay{st: control.Status{State: control.Running, DatasetID: "sample", Speed: 5}}
	code, body, hdr := get(t, Handler(r, &fakePinger{}, nil), "/healthz")
	if code != 200 || hdr.Get("Content-Type") != "application/json" {
		t.Fatalf("%d %v %s", code, hdr, body)
	}
	var b struct {
		Status string `json:"status"`
		Kafka  struct {
			Reachable bool   `json:"reachable"`
			Error     string `json:"error"`
		} `json:"kafka"`
		Replay struct {
			State     string  `json:"state"`
			DatasetID *string `json:"datasetId"`
		} `json:"replay"`
	}
	if err := json.Unmarshal([]byte(body), &b); err != nil {
		t.Fatal(err)
	}
	if b.Status != "ok" || !b.Kafka.Reachable || b.Kafka.Error != "" || b.Replay.State != "running" || b.Replay.DatasetID == nil || *b.Replay.DatasetID != "sample" {
		t.Fatalf("%+v", b)
	}
}

func TestHealthzIsUnavailableWhenKafkaIsDown(t *testing.T) {
	r := &fakeReplay{st: control.Status{State: control.Idle, Speed: 1}}
	code, body, _ := get(t, Handler(r, &fakePinger{err: errors.New("dial tcp: connection refused")}, nil), "/healthz")
	if code != 503 {
		t.Fatalf("%d %s", code, body)
	}
	if !strings.Contains(body, `"status":"unavailable"`) || !strings.Contains(body, `"reachable":false`) || !strings.Contains(body, "kafka is not reachable") {
		t.Fatalf("%s", body)
	}
	if strings.Contains(body, "connection refused") || strings.Contains(body, "dial") {
		t.Fatalf("the unauthenticated body leaks the cause: %s", body)
	}
	if !strings.Contains(body, `"datasetId":null`) {
		t.Fatalf("an idle replay has no dataset: %s", body)
	}
}

func TestHealthzDoesNotChangeWithTheReplayState(t *testing.T) {
	for _, s := range []control.State{control.Idle, control.Running, control.Paused, control.Stopped} {
		code, _, _ := get(t, Handler(&fakeReplay{st: control.Status{State: s, Speed: 1}}, &fakePinger{}, nil), "/healthz")
		if code != 200 {
			t.Errorf("state %s: %d", s, code)
		}
	}
}

func TestOnlyGETIsServed(t *testing.T) {
	srv := httptest.NewServer(Handler(&fakeReplay{st: control.Status{Speed: 1}}, &fakePinger{}, nil))
	defer srv.Close()
	for _, p := range []string{"/healthz", "/metrics"} {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+p, nil)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = res.Body.Close()
		if res.StatusCode != 405 {
			t.Errorf("POST %s: %d", p, res.StatusCode)
		}
	}
}

// ---------------------------------------------------------------- metrics

func line(body, prefix string) string {
	for _, l := range strings.Split(body, "\n") {
		if strings.HasPrefix(l, prefix) {
			return l
		}
	}
	return ""
}

func TestMetricsHaveEveryNameOfTheSpecWithHelpAndType(t *testing.T) {
	r := &fakeReplay{
		st:  control.Status{State: control.Running, Speed: 20, PositionTsUs: pos(1767312000000000)},
		tot: control.Totals{Published: 5, DLQ: map[string]uint64{"INVALID_PRICE": 2}, QueueDepth: 3},
	}
	code, body, hdr := get(t, Handler(r, &fakePinger{}, nil), "/metrics")
	if code != 200 || !strings.HasPrefix(hdr.Get("Content-Type"), "text/plain") {
		t.Fatalf("%d %v", code, hdr)
	}
	for _, want := range []string{
		"# TYPE ingestion_ticks_published_total counter",
		"# TYPE ingestion_ticks_dlq_total counter",
		"# TYPE ingestion_producer_queue_depth gauge",
		"# TYPE ingestion_replay_position_ts_us gauge",
		"# TYPE ingestion_replay_state gauge",
		"# TYPE ingestion_replay_speed gauge",
		"# HELP ingestion_ticks_published_total ",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in:\n%s", want, body)
		}
	}
	if l := line(body, "ingestion_ticks_published_total"); l != "ingestion_ticks_published_total 5" {
		t.Errorf("%q", l)
	}
	if l := line(body, `ingestion_ticks_dlq_total{reason="INVALID_PRICE"}`); l != `ingestion_ticks_dlq_total{reason="INVALID_PRICE"} 2` {
		t.Errorf("%q", l)
	}
	if l := line(body, "ingestion_producer_queue_depth"); l != "ingestion_producer_queue_depth 3" {
		t.Errorf("%q", l)
	}
	if l := line(body, "ingestion_replay_speed"); l != "ingestion_replay_speed 20" {
		t.Errorf("%q", l)
	}
	if l := line(body, "ingestion_replay_position_ts_us"); !strings.HasPrefix(l, "ingestion_replay_position_ts_us 1.7673") {
		t.Errorf("%q", l)
	}
	for state, want := range map[string]string{"idle": "0", "running": "1", "paused": "0", "stopped": "0"} {
		if l := line(body, `ingestion_replay_state{state="`+state+`"}`); !strings.HasSuffix(l, " "+want) {
			t.Errorf("state %s: %q", state, l)
		}
	}
}

func TestThePositionIsAbsentBeforeTheFirstTick(t *testing.T) {
	_, body, _ := get(t, Handler(&fakeReplay{st: control.Status{State: control.Idle, Speed: 1}}, &fakePinger{}, nil), "/metrics")
	if strings.Contains(body, "\ningestion_replay_position_ts_us ") {
		t.Fatalf("a position was reported before a tick:\n%s", body)
	}
	if line(body, "ingestion_ticks_published_total") != "ingestion_ticks_published_total 0" {
		t.Fatal("the counter must exist at 0")
	}
}

// The values move as the replay publishes: scrape, publish, scrape.
func TestMetricsValuesMoveAfterPublishingInAFakeRun(t *testing.T) {
	r := &fakeReplay{st: control.Status{State: control.Running, Speed: 1}}
	h := Handler(r, &fakePinger{}, nil)
	scrape := func() string { _, b, _ := get(t, h, "/metrics"); return b }
	if l := line(scrape(), "ingestion_ticks_published_total"); l != "ingestion_ticks_published_total 0" {
		t.Fatal(l)
	}
	r.tot = control.Totals{Published: 100, DLQ: map[string]uint64{"ROW_ERROR": 1}, QueueDepth: 7}
	r.st.PositionTsUs = pos(1767312000000000)
	b := scrape()
	if line(b, "ingestion_ticks_published_total") != "ingestion_ticks_published_total 100" || line(b, `ingestion_ticks_dlq_total{reason="ROW_ERROR"}`) == "" {
		t.Fatalf("after publishing:\n%s", b)
	}
	r.tot.Published = 250
	r.st.State = control.Paused
	b = scrape()
	if line(b, "ingestion_ticks_published_total") != "ingestion_ticks_published_total 250" || !strings.HasSuffix(line(b, `ingestion_replay_state{state="paused"}`), " 1") {
		t.Fatalf("after more:\n%s", b)
	}
}

// With the real controller and a session that publishes, end to end.
type liveSession struct{ published atomic.Uint64 }

func (s *liveSession) Run(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
func (*liveSession) Pause()                          {}
func (*liveSession) Resume()                         {}
func (*liveSession) SetSpeed(int) error              { return nil }
func (s *liveSession) Position() (int64, int64)      { return 1767312000000000, int64(s.published.Load()) }
func (s *liveSession) Stats() control.SessionStats {
	return control.SessionStats{Published: s.published.Load(), DLQ: map[string]uint64{"INVALID_QTY": 1}, QueueDepth: 2}
}

func TestMetricsOverTheRealControllerAcrossTwoReplays(t *testing.T) {
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	var sessions []*liveSession
	c := control.New(base, func(context.Context, string, int) (control.Session, error) {
		s := &liveSession{}
		sessions = append(sessions, s)
		return s, nil
	}, nil)
	h := Handler(c, &fakePinger{}, nil)
	c1 := func() string { _, b, _ := get(t, h, "/metrics"); return line(b, "ingestion_ticks_published_total") }
	if _, err := c.Start(context.Background(), "sample", 3); err != nil {
		t.Fatal(err)
	}
	sessions[0].published.Store(40)
	if c1() != "ingestion_ticks_published_total 40" {
		t.Fatal(c1())
	}
	if _, err := c.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c1() != "ingestion_ticks_published_total 40" {
		t.Fatalf("the count must survive the stop: %s", c1())
	}
	if _, err := c.Start(context.Background(), "sample", 3); err != nil {
		t.Fatal(err)
	}
	sessions[1].published.Store(10)
	if c1() != "ingestion_ticks_published_total 50" {
		t.Fatalf("the second replay adds: %s", c1())
	}
}

// ---------------------------------------------------------------- the cached ping

func TestCachedPingAsksOncePerTTLAndGivesEveryProbeTheAnswer(t *testing.T) {
	p := &fakePinger{err: errors.New("down")}
	c := NewCachedPinger(p, 5*time.Second, time.Second)
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	c.now = func() time.Time { return now }
	for i := 0; i < 5; i++ {
		if err := c.Ping(context.Background()); err == nil {
			t.Fatal("the failure must be returned")
		}
	}
	if p.calls.Load() != 1 {
		t.Fatalf("%d asks within the ttl, want 1", p.calls.Load())
	}
	now = now.Add(3 * time.Second) // a failure is remembered for half the ttl only
	p.err = nil
	if err := c.Ping(context.Background()); err != nil || p.calls.Load() != 2 {
		t.Fatalf("after the ttl: %v, %d asks", err, p.calls.Load())
	}
}

func TestCachedPingHasItsOwnTimeoutWhateverTheCallersContext(t *testing.T) {
	p := &fakePinger{block: true}
	c := NewCachedPinger(p, time.Second, 50*time.Millisecond)
	start := time.Now()
	if err := c.Ping(context.Background()); err == nil {
		t.Fatal("a hung broker must read as unreachable")
	}
	if time.Since(start) > 10*time.Second {
		t.Fatal("the ping did not time out")
	}
}

func TestTheRealKafkaPingerReportsAnUnreachableBroker(t *testing.T) {
	k, err := NewKafkaPinger([]string{"127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := k.Ping(ctx); err == nil {
		t.Fatal("nothing listens on port 1")
	}
}

// ---------------------------------------------------------------- the container health check

func TestCheckPassesOn200AndFailsOtherwise(t *testing.T) {
	ok := httptest.NewServer(Handler(&fakeReplay{st: control.Status{Speed: 1}}, &fakePinger{}, nil))
	defer ok.Close()
	if err := Check(context.Background(), strings.TrimPrefix(ok.URL, "http://")); err != nil {
		t.Fatal(err)
	}
	down := httptest.NewServer(Handler(&fakeReplay{st: control.Status{Speed: 1}}, &fakePinger{err: errors.New("x")}, nil))
	defer down.Close()
	if err := Check(context.Background(), strings.TrimPrefix(down.URL, "http://")); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("got %v", err)
	}
	if err := Check(context.Background(), "127.0.0.1:1"); err == nil {
		t.Fatal("nothing listens there")
	}
	if err := Check(context.Background(), "no-port"); err == nil {
		t.Fatal("a bad address must be refused")
	}
}

func TestCheckTreatsAWildcardListenAddressAsLoopback(t *testing.T) {
	srv := httptest.NewServer(Handler(&fakeReplay{st: control.Status{Speed: 1}}, &fakePinger{}, nil))
	defer srv.Close()
	port := srv.URL[strings.LastIndex(srv.URL, ":")+1:]
	for _, host := range []string{"0.0.0.0", ""} {
		if err := Check(context.Background(), host+":"+port); err != nil {
			t.Errorf("host %q: %v", host, err)
		}
	}
}

// Probes that arrive while an ask is running share its answer: one ask, no queue of turns.
func TestProbesDuringASlowPingShareOneAsk(t *testing.T) {
	gate := make(chan struct{})
	p := &gatedPinger{gate: gate, entered: make(chan struct{})}
	c := NewCachedPinger(p, 5*time.Second, 5*time.Second)
	results := make(chan error, 8)
	go func() { results <- c.Ping(context.Background()) }()
	<-p.entered // the first ask is running
	for i := 0; i < 5; i++ {
		go func() { results <- c.Ping(context.Background()) }()
	}
	close(gate)
	for i := 0; i < 6; i++ {
		if err := <-results; err == nil || err.Error() != "down" {
			t.Fatalf("probe %d: %v", i, err)
		}
	}
	if p.calls.Load() != 1 {
		t.Fatalf("%d asks for 6 probes, want 1", p.calls.Load())
	}
}

type gatedPinger struct {
	gate    chan struct{}
	entered chan struct{}
	calls   atomic.Int32
}

func (g *gatedPinger) Ping(context.Context) error {
	if g.calls.Add(1) == 1 {
		close(g.entered)
	}
	<-g.gate
	return errors.New("down")
}

func TestAProbeWaitingForAnAskGivesUpWhenItsOwnContextIsDone(t *testing.T) {
	gate := make(chan struct{})
	p := &gatedPinger{gate: gate, entered: make(chan struct{})}
	c := NewCachedPinger(p, 5*time.Second, 5*time.Second)
	go func() { _ = c.Ping(context.Background()) }()
	<-p.entered
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.Ping(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	close(gate)
}

// E2.7: the control API needs a token, these routes do not (the container's HEALTHCHECK and the
// Prometheus scrape send none), whatever an Authorization header says.
func TestHealthAndMetricsNeedNoTokenAndIgnoreOne(t *testing.T) {
	h := Handler(&fakeReplay{st: control.Status{State: control.Idle, Speed: 1}}, &fakePinger{}, nil)
	for _, authorization := range []string{"", "Bearer not-a-token"} {
		for _, path := range []string{"/healthz", "/metrics"} {
			srv := httptest.NewServer(h)
			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+path, nil)
			if err != nil {
				t.Fatal(err)
			}
			if authorization != "" {
				req.Header.Set("Authorization", authorization)
			}
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = res.Body.Close()
			srv.Close()
			if res.StatusCode != 200 {
				t.Errorf("%s with Authorization %q: %d", path, authorization, res.StatusCode)
			}
		}
	}
}

// The synthetic counter is always there (0 when the load mode is off) and shows the copies only.
func TestTheSyntheticCounterIsExposedAndStartsAtZero(t *testing.T) {
	_, body, _ := get(t, Handler(&fakeReplay{st: control.Status{State: control.Idle, Speed: 1}}, &fakePinger{}, nil), "/metrics")
	if line(body, "ingestion_synthetic_ticks_total") != "ingestion_synthetic_ticks_total 0" {
		t.Fatalf("the counter must exist at 0:\n%s", body)
	}
	if !strings.Contains(body, "# TYPE ingestion_synthetic_ticks_total counter") || !strings.Contains(body, "# HELP ingestion_synthetic_ticks_total ") {
		t.Fatalf("no help or type:\n%s", body)
	}
	r := &fakeReplay{st: control.Status{State: control.Running, Speed: 1}, tot: control.Totals{Published: 1000, Synthetic: 990}}
	_, body, _ = get(t, Handler(r, &fakePinger{}, nil), "/metrics")
	if line(body, "ingestion_synthetic_ticks_total") != "ingestion_synthetic_ticks_total 990" || line(body, "ingestion_ticks_published_total") != "ingestion_ticks_published_total 1000" {
		t.Fatalf("%s", body)
	}
}
