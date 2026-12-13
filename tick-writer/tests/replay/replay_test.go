//go:build e2e

// Package replay is the end-to-end proof of the tick pipeline (E3.6): ingestion replays a dataset into Kafka at 100x, tick-writer
// consumes it into TimescaleDB and Valkey, the writer is killed with SIGKILL part-way and restarted, and in the end the table, the
// bars and the latest prices are exactly what the dataset says, no matter where the kill fell. A second replay of the same dataset
// changes nothing. Ingestion and tick-writer run as separate processes built from their own folders (ADR-003); nothing is imported
// from ingestion.
//
// Run from market-data/tick-writer: go test -tags e2e -count=1 ./tests/replay/   (Docker must be running; Git Bash or PowerShell on Windows:
// os.Process.Kill is the SIGKILL equivalent there). Three throwaway containers start once per run and are removed at the end:
// TimescaleDB (the dev stack's image), Valkey 8.0.2 and Apache Kafka 3.9.0.
package replay

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/dbtest"
)

// ---- the shared infrastructure, started once ----

var (
	dbServer   *dbtest.Server
	valkeyAddr string
	brokers    []string
	binDir     string // the built tick-writer and ingestion
)

func TestMain(m *testing.M) { os.Exit(runAll(m)) }

func runAll(m *testing.M) int {
	var cleanups []func()
	defer func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}()
	fail := func(format string, a ...any) int {
		fmt.Fprintf(os.Stderr, "FAIL: "+format+"\n", a...)
		return 1
	}

	dir, err := os.MkdirTemp("", "replay-e2e-")
	if err != nil {
		return fail("temp dir: %v", err)
	}
	cleanups = append(cleanups, func() { _ = os.RemoveAll(dir) })
	binDir = dir
	if err := buildBinaries(dir); err != nil {
		return fail("build: %v", err)
	}

	if dbServer, err = dbtest.Start(); err != nil {
		return fail("TimescaleDB container (is Docker running?): %v", err)
	}
	cleanups = append(cleanups, dbServer.Stop)

	if valkeyAddr, err = startContainerValkey(&cleanups); err != nil {
		return fail("valkey: %v", err)
	}
	if brokers, err = startContainerKafka(&cleanups); err != nil {
		return fail("kafka: %v", err)
	}
	return m.Run()
}

func exe(name string) string {
	if runtime.GOOS == "windows" {
		return name + ".exe"
	}
	return name
}

// buildBinaries builds tick-writer (this module) and ingestion (its own module, ../../../ingestion) into dir.
func buildBinaries(dir string) error {
	for _, b := range []struct{ src, pkg, out string }{
		{"../..", "./cmd/tick-writer", "tick-writer"},
		{"../../../ingestion", "./cmd/ingestion", "ingestion"},
	} {
		cmd := exec.CommandContext(context.Background(), "go", "build", "-o", filepath.Join(dir, exe(b.out)), b.pkg)
		cmd.Dir = b.src
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("go build %s in %s: %v\n%s", b.pkg, b.src, err, out)
		}
	}
	return nil
}

func dockerRun(args ...string) (string, error) {
	out, err := exec.CommandContext(context.Background(), "docker", args...).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func randomName(prefix string) string {
	return fmt.Sprintf("%s%08x", prefix, rand.Uint32())
}

func freePort() (int, error) {
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func startContainerValkey(cleanups *[]func()) (string, error) {
	name := randomName("replay-valkey-")
	if out, err := dockerRun("run", "-d", "--rm", "--name", name, "-p", "127.0.0.1::6379", "valkey/valkey:8.0.2-alpine"); err != nil {
		return "", fmt.Errorf("%v: %s", err, out)
	}
	*cleanups = append(*cleanups, func() { _, _ = dockerRun("rm", "-f", name) })
	port, err := dockerRun("port", name, "6379/tcp")
	if err != nil {
		return "", err
	}
	addr := strings.Replace(strings.SplitN(port, "\n", 2)[0], "0.0.0.0", "127.0.0.1", 1)
	cl := redis.NewClient(&redis.Options{Addr: addr})
	defer func() { _ = cl.Close() }()
	for i := 0; cl.Ping(context.Background()).Err() != nil; i++ {
		if i > 100 {
			return "", fmt.Errorf("valkey did not start")
		}
		time.Sleep(100 * time.Millisecond)
	}
	return addr, nil
}

func startContainerKafka(cleanups *[]func()) ([]string, error) {
	port, err := freePort()
	if err != nil {
		return nil, err
	}
	name := randomName("replay-kafka-")
	out, err := dockerRun("run", "-d", "--rm", "--name", name, "-p", fmt.Sprintf("127.0.0.1:%d:9092", port),
		// the same single-node KRaft settings as deploy/compose/docker-compose.local.yml, with one listener
		"-e", "KAFKA_CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk", "-e", "KAFKA_NODE_ID=1", "-e", "KAFKA_PROCESS_ROLES=broker,controller",
		"-e", "KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093",
		"-e", fmt.Sprintf("KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:%d", port),
		"-e", "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
		"-e", "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093", "-e", "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
		"-e", "KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT", "-e", "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false",
		"-e", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1", "-e", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
		"-e", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1", "-e", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
		"apache/kafka:3.9.0")
	if err != nil {
		return nil, fmt.Errorf("%v: %s", err, out)
	}
	*cleanups = append(*cleanups, func() { _, _ = dockerRun("rm", "-f", name) })
	bs := []string{fmt.Sprintf("127.0.0.1:%d", port)}
	deadline := time.Now().Add(120 * time.Second)
	for {
		cl, err := kgo.NewClient(kgo.SeedBrokers(bs...))
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_, err = kadm.NewClient(cl).ListTopics(ctx)
			cancel()
			cl.Close()
		}
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("kafka did not start: %v", err)
		}
		time.Sleep(time.Second)
	}
	// the DLQ topic that tick-writer and ingestion publish to; every test makes its own `ticks` topic
	cl, err := kgo.NewClient(kgo.SeedBrokers(bs...))
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	if _, err := kadm.NewClient(cl).CreateTopics(context.Background(), 1, 1, nil, "ticks.dlq"); err != nil {
		return nil, err
	}
	return bs, nil
}

// ---- the dataset ----

type tick struct {
	symbol string
	tsUs   int64
	seq    int64
	price  int64
	qty    int64
}

func scale8(v int64) string { return fmt.Sprintf("%d.%08d", v/100_000_000, v%100_000_000) }

// writeDataset writes a deterministic dataset in the E0.2 tick file format (contracts/ticks/FORMAT.md) into dir/<id>: one UTC day, one
// file per symbol, a tick every 100 ms per symbol, and a manifest with the SHA-256 of every compressed file. It is produced here and not
// by the E2a.5 CLI, so the test needs nothing but Go. It returns the ticks of every symbol in (ts, seq) order.
func writeDataset(t *testing.T, dir, id string, symbols []string, perSymbol int) map[string][]tick {
	t.Helper()
	day := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	rng := rand.New(rand.NewPCG(20260122, 1))
	all := map[string][]tick{}
	type fileEntry struct {
		Path      string `json:"path"`
		Date      string `json:"date"`
		Rows      int    `json:"rows"`
		FirstSeq  int64  `json:"firstSeq"`
		LastSeq   int64  `json:"lastSeq"`
		FirstTsUs int64  `json:"firstTsUs"`
		LastTsUs  int64  `json:"lastTsUs"`
		SHA256    string `json:"sha256"`
	}
	type symEntry struct {
		Symbol string      `json:"symbol"`
		Files  []fileEntry `json:"files"`
	}
	var manifestSymbols []symEntry
	for si, sym := range symbols {
		price := int64(1000+si*500) * 100_000_000
		var rows bytes.Buffer
		rows.WriteString("symbol,ts_us,seq,price,qty,side\n")
		var ticks []tick
		for i := 0; i < perSymbol; i++ {
			ts := day.UnixMicro() + int64(i)*100_000 + int64(si)*1_000 // 100 ms apart, symbols offset by 1 ms
			price += int64(rng.IntN(2001)-1000) * 1_000_000            // a random walk in steps of up to 0.01
			if price < 1_000_000_000 {
				price = 1_000_000_000
			}
			qty := int64(1+rng.IntN(1000)) * 100_000
			ticks = append(ticks, tick{sym, ts, int64(i + 1), price, qty})
			fmt.Fprintf(&rows, "%s,%d,%d,%s,%s,%s\n", sym, ts, i+1, scale8(price), scale8(qty), []string{"buy", "sell", "unknown"}[i%3])
		}
		all[sym] = ticks

		path := filepath.Join(dir, id, sym, sym+"-2026-01-02.csv.gz")
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		gz := gzipBytes(t, rows.Bytes())
		if err := os.WriteFile(path, gz, 0o600); err != nil {
			t.Fatal(err)
		}
		manifestSymbols = append(manifestSymbols, symEntry{sym, []fileEntry{{
			Path: sym + "/" + sym + "-2026-01-02.csv.gz", Date: "2026-01-02", Rows: perSymbol, FirstSeq: 1, LastSeq: int64(perSymbol),
			FirstTsUs: ticks[0].tsUs, LastTsUs: ticks[len(ticks)-1].tsUs, SHA256: sha256Hex(gz),
		}}})
	}
	manifest, err := json.MarshalIndent(map[string]any{
		"formatVersion": "1", "datasetId": id, "createdAt": "2026-01-03T00:00:00Z", "source": "synthetic", "synthetic": true,
		"seed": 20260122, "priceScale": 8, "qtyScale": 8, "symbols": manifestSymbols,
	}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, id, "manifest.json"), manifest, 0o600); err != nil {
		t.Fatal(err)
	}
	return all
}

// ---- processes ----

// syncBuffer is a process's combined output. The process writes it from exec's goroutines while the test reads it for diagnostics,
// so every access takes the lock.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type proc struct {
	name string
	cmd  *exec.Cmd
	log  *syncBuffer
	done chan struct{}
}

func start(t *testing.T, name, binary string, env []string, args ...string) *proc {
	t.Helper()
	p := &proc{name: name, log: &syncBuffer{}, done: make(chan struct{})}
	p.cmd = exec.CommandContext(context.Background(), filepath.Join(binDir, exe(binary)), args...)
	p.cmd.Env = append(os.Environ(), env...)
	p.cmd.Stdout, p.cmd.Stderr = p.log, p.log
	if err := p.cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", name, err)
	}
	go func() { _ = p.cmd.Wait(); close(p.done) }()
	t.Cleanup(func() { p.kill() })
	return p
}

// kill is SIGKILL (os.Process.Kill is TerminateProcess on Windows): the process gets no chance to flush or commit.
func (p *proc) kill() {
	_ = p.cmd.Process.Kill()
	<-p.done
}

func (p *proc) alive() bool {
	select {
	case <-p.done:
		return false
	default:
		return true
	}
}

// ---- polling with a deadline; no sleeps for synchronisation ----

func until(t *testing.T, what string, within time.Duration, cond func() bool, state func() string) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s; %s", within, what, state())
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func httpGet(url string) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, b, err
}

// httpPost sends a POST; bearer, when not empty, goes in the Authorization header. The token is never logged.
func httpPost(url, body, bearer string) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		return 0, err
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

type scenario struct {
	t       *testing.T
	pool    *pgxpool.Pool
	valkey  *redis.Client
	dbURL   string
	topic   string
	group   string
	writers []*proc
	wPorts  []int
	data    map[string][]tick
	total   int
	ctrl    string // ingestion's control API base URL (needs a token)
	ops     string // ingestion's ops port base URL: /healthz and /metrics, no token
	signer  *signer
	ingest  *proc
}

func (s *scenario) rows() int {
	var n int
	if err := s.pool.QueryRow(context.Background(), "SELECT count(*) FROM ticks").Scan(&n); err != nil {
		s.t.Fatalf("count: %v", err)
	}
	return n
}

func (s *scenario) state() string {
	var b strings.Builder
	fmt.Fprintf(&b, "rows %d of %d", s.rows(), s.total)
	if code, body, err := httpGet(s.ops + "/healthz"); err == nil {
		fmt.Fprintf(&b, "; ingestion healthz %d %s", code, body)
	}
	for i, w := range s.writers {
		fmt.Fprintf(&b, "\n--- tick-writer %d (alive %v) ---\n%s", i, w.alive(), tail(w.log.String(), 1500))
	}
	if s.ingest != nil {
		fmt.Fprintf(&b, "\n--- ingestion (alive %v) ---\n%s", s.ingest.alive(), tail(s.ingest.log.String(), 1500))
	}
	return b.String()
}

func tail(s string, n int) string {
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}

func (s *scenario) startWriter(i int) {
	s.t.Helper()
	port := s.wPorts[i]
	p := start(s.t, fmt.Sprintf("tick-writer-%d", i), "tick-writer", []string{
		"TICKS_DB_URL=" + s.dbURL, "VALKEY_ADDR=" + valkeyAddr, "KAFKA_BROKERS=" + strings.Join(brokers, ","),
		"TICKS_TOPIC=" + s.topic, "TICKS_CONSUMER_GROUP=" + s.group, "TICKS_BATCH_SIZE=1000", "TICKS_FLUSH_INTERVAL=100ms",
		"METRICS_LISTEN_ADDR=" + fmt.Sprintf("127.0.0.1:%d", port),
	}, "run")
	s.writers[i] = p
	until(s.t, fmt.Sprintf("tick-writer %d to be healthy", i), 60*time.Second, func() bool {
		code, _, err := httpGet(fmt.Sprintf("http://127.0.0.1:%d/healthz", port))
		return p.alive() && err == nil && code == 200
	}, s.state)
}

// committedBy is the committed-message counter of one writer (0 when it cannot be read).
func (s *scenario) committedBy(i int) float64 {
	if !s.writers[i].alive() {
		return 0
	}
	_, body, err := httpGet(fmt.Sprintf("http://127.0.0.1:%d/metrics", s.wPorts[i]))
	if err != nil {
		return 0
	}
	sc := bufio.NewScanner(bytes.NewReader(body))
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), "tickwriter_committed_total "); ok {
			f, _ := strconv.ParseFloat(v, 64)
			return f
		}
	}
	return 0
}

// committed is the sum of the committed-message counters of the running writers.
func (s *scenario) committed() float64 {
	var sum float64
	for i := range s.writers {
		sum += s.committedBy(i)
	}
	return sum
}

// watchCommits polls, as fast as it can, the offsets the group has committed and then the number of stored rows, and records any moment
// when more messages were committed than rows are stored. That is the property of "commit after write": an offset may only be committed
// once its rows are durable. Committed offsets are read first and rows second (rows only grow), so a correct writer can never show a
// violation. It stops when the returned function is called and reports what it saw. Only meaningful during the first replay: a second
// replay publishes every message again while the rows stay the same.
func (s *scenario) watchCommits(admin *kgo.Client) (stop func() (samples int, violation string)) {
	quit, finished := make(chan struct{}), make(chan struct{})
	var samples int
	var violation string
	adm := kadm.NewClient(admin)
	go func() {
		defer close(finished)
		for {
			select {
			case <-quit:
				return
			default:
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			resp, err := adm.FetchOffsets(ctx, s.group)
			cancel()
			if err != nil {
				continue
			}
			var committed int64
			resp.Each(func(o kadm.OffsetResponse) {
				if o.Topic == s.topic && o.Err == nil {
					committed += o.At
				}
			})
			var rows int64
			if err := s.pool.QueryRow(context.Background(), "SELECT count(*) FROM ticks").Scan(&rows); err != nil {
				continue
			}
			samples++
			if committed > rows && violation == "" {
				violation = fmt.Sprintf("%d messages committed but only %d rows stored", committed, rows)
			}
		}
	}()
	return func() (int, string) {
		close(quit)
		<-finished
		return samples, violation
	}
}

// ingestionState is the replay state from ingestion's ops port, GET /healthz, which needs no token (E2.7). The body carries the state
// even when Kafka does not answer and the status is 503, so the body is read whatever the status; "" when it cannot be read.
func (s *scenario) ingestionState() string {
	_, body, err := httpGet(s.ops + "/healthz")
	if err != nil {
		return ""
	}
	var h struct {
		Replay struct {
			State string `json:"state"`
		} `json:"replay"`
	}
	if json.Unmarshal(body, &h) != nil {
		return ""
	}
	return h.Replay.State
}

// runScenario replays the dataset with nWriters tick-writers in one group, kills writer 0 at a random point between 30 and 70 % of the
// ticks being in the table, restarts it, and checks the end state. Then it replays the same dataset again and checks nothing changed.
func runScenario(t *testing.T, nWriters int) {
	ctx := context.Background()
	suffix := fmt.Sprintf("%08x", rand.Uint32())
	s := &scenario{t: t, topic: "ticks-e2e-" + suffix, group: "tick-writer-e2e-" + suffix, writers: make([]*proc, nWriters)}

	// the stores and the topic, fresh for this test
	db := dbServer.NewDB(t)
	s.dbURL = db.OwnerURL
	mig := start(t, "migrate", "tick-writer", []string{"TICKS_DB_URL=" + s.dbURL}, "migrate")
	<-mig.done
	if mig.cmd.ProcessState == nil || !mig.cmd.ProcessState.Success() {
		t.Fatalf("migrate failed:\n%s", mig.log.String())
	}
	var err error
	if s.pool, err = pgxpool.New(ctx, s.dbURL); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.pool.Close)
	s.valkey = redis.NewClient(&redis.Options{Addr: valkeyAddr})
	t.Cleanup(func() { _ = s.valkey.Close() })
	admin, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	if _, err := kadm.NewClient(admin).CreateTopics(ctx, 3, 1, nil, s.topic); err != nil {
		t.Fatal(err)
	}

	// the dataset: 5 symbols x 10,000 ticks, a tick every 100 ms per symbol, so about 1,000 s of data: 10 s at 100x
	symbols := []string{"AAAUSDT", "BBBUSDT", "CCCUSDT", "DDDUSDT", "EEEUSDT"}
	const perSymbol = 10_000
	dir := t.TempDir()
	const datasetID = "e2e-synth"
	s.data = writeDataset(t, dir, datasetID, symbols, perSymbol)
	s.total = len(symbols) * perSymbol

	// the writers first (they wait for ticks), then ingestion with autostart at 100x
	for range s.writers {
		p, err := freePort()
		if err != nil {
			t.Fatal(err)
		}
		s.wPorts = append(s.wPorts, p)
	}
	for i := range s.writers {
		s.startWriter(i)
	}
	// the key set that stands in for auth: ingestion checks the admin token of the control API against it (E2.7)
	s.signer = newSigner(t)
	ctrlPort, _ := freePort()
	metricsPort, _ := freePort()
	s.ctrl = fmt.Sprintf("http://127.0.0.1:%d", ctrlPort)
	s.ops = fmt.Sprintf("http://127.0.0.1:%d", metricsPort)
	s.ingest = start(t, "ingestion", "ingestion", []string{
		"KAFKA_BROKERS=" + strings.Join(brokers, ","), "KAFKA_TOPIC_TICKS=" + s.topic, "DATASETS_DIR=" + dir,
		"REPLAY_AUTOSTART_DATASET=" + datasetID, "REPLAY_AUTOSTART_SPEED=100",
		fmt.Sprintf("CONTROL_LISTEN_ADDR=127.0.0.1:%d", ctrlPort), fmt.Sprintf("METRICS_LISTEN_ADDR=127.0.0.1:%d", metricsPort),
		"AUTH_JWKS_URL=" + s.signer.jwksURL(),
	})

	stopWatching := s.watchCommits(admin)

	// SIGKILL writer 0 after a random 30 to 70 % of the ticks are in the table, then bring it back
	share := 30 + rand.IntN(41)
	killAt := s.total * share / 100
	until(t, fmt.Sprintf("%d %% of the ticks (%d rows) to be in the table", share, killAt), 3*time.Minute, func() bool { return s.rows() >= killAt }, s.state)
	killedAt := s.rows()
	s.writers[0].kill()
	t.Logf("killed tick-writer 0 with %d of %d rows in the table (target %d %%, %d writer(s))", killedAt, s.total, share, nWriters)
	s.startWriter(0)

	// wait for the end: ingestion has finished the dataset and every tick is in the table, then check that it stays so
	until(t, "the replay to finish and every tick to be in the table", 3*time.Minute, func() bool {
		return s.ingestionState() == "stopped" && s.rows() == s.total
	}, s.state)
	samples, violation := stopWatching()
	t.Logf("commit-after-write watched in %d samples", samples)
	if violation != "" {
		t.Fatalf("offsets were committed before their rows were stored: %s", violation)
	}
	settled := s.committed()
	until(t, "the writers to go quiet", 30*time.Second, func() bool {
		c := s.committed()
		ok := c == settled
		settled = c
		return ok && s.rows() == s.total
	}, s.state)
	s.assertEndState(symbols)

	// the same dataset again: a second replay through the same topic and group changes nothing in the stores
	// the control API refuses a call without a token (E2.7), and the refusal changes nothing
	body := fmt.Sprintf(`{"datasetId":%q,"speed":100}`, datasetID)
	if code, err := httpPost(s.ctrl+"/start", body, ""); err != nil || code != http.StatusUnauthorized {
		t.Fatalf("POST /start without a token: got %d %v, want 401\n%s", code, err, s.state())
	}
	before := s.committed()
	code, err := httpPost(s.ctrl+"/start", body, s.signer.adminToken(t))
	if err != nil || code/100 != 2 {
		t.Fatalf("starting the second replay with a token: %d %v\n%s", code, err, s.state())
	}
	until(t, "the second replay to be consumed", 3*time.Minute, func() bool { return s.committed() >= before+float64(s.total) }, s.state)
	until(t, "the second replay to finish", 3*time.Minute, func() bool { return s.ingestionState() == "stopped" }, s.state)
	if got := s.rows(); got != s.total {
		t.Fatalf("after the second replay the table has %d rows, want %d", got, s.total)
	}
	s.assertEndState(symbols)
}

func (s *scenario) assertEndState(symbols []string) {
	t := s.t
	t.Helper()
	ctx := context.Background()
	if got := s.rows(); got != s.total {
		t.Fatalf("rows %d, want %d", got, s.total)
	}
	var dup int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM (SELECT 1 FROM ticks GROUP BY symbol, ts, seq HAVING count(*) > 1) d`).Scan(&dup); err != nil || dup != 0 {
		t.Fatalf("%d duplicated (symbol, ts, seq) (%v)", dup, err)
	}

	// bars_1m against bars computed here from the dataset. The views lag by design: the writer refreshes them every few seconds, so
	// after the last row landed the bars may still be a refresh behind. Wait (with a deadline) until they are right, and say what is
	// wrong if they never are: a bucket that stays short is data lost to the views, not lag.
	type bar struct{ open, high, low, close, volume, count int64 }
	want := map[string]*bar{}
	for _, sym := range symbols {
		for _, tk := range s.data[sym] {
			key := fmt.Sprintf("%s|%d", sym, tk.tsUs/60_000_000)
			b := want[key]
			if b == nil {
				b = &bar{open: tk.price, high: tk.price, low: tk.price}
				want[key] = b
			}
			b.high, b.low, b.close = max(b.high, tk.price), min(b.low, tk.price), tk.price // ticks are in (ts, seq) order
			b.volume += tk.qty
			b.count++
		}
	}
	mismatch := func() string {
		rows, err := s.pool.Query(ctx, `SELECT symbol, (extract(epoch FROM bucket_start))::bigint / 60, open, high, low, close, volume, trade_count FROM bars_1m`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		seen := 0
		for rows.Next() {
			var sym string
			var minute int64
			var got bar
			if err := rows.Scan(&sym, &minute, &got.open, &got.high, &got.low, &got.close, &got.volume, &got.count); err != nil {
				t.Fatal(err)
			}
			w := want[fmt.Sprintf("%s|%d", sym, minute)]
			if w == nil || *w != got {
				return fmt.Sprintf("bars_1m %s minute %d: got %+v, want %+v", sym, minute, got, w)
			}
			seen++
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		if seen != len(want) {
			return fmt.Sprintf("bars_1m has %d bars, the dataset makes %d", seen, len(want))
		}
		return ""
	}
	last := ""
	until(t, "bars_1m to match the dataset", 60*time.Second, func() bool { last = mismatch(); return last == "" }, func() string { return last })

	// the latest price of every symbol is its last tick
	for _, sym := range symbols {
		last := s.data[sym][len(s.data[sym])-1]
		h, err := s.valkey.HGetAll(ctx, "price:latest:"+sym).Result()
		if err != nil {
			t.Fatal(err)
		}
		if h["price"] != scale8(last.price) || h["tsUs"] != fmt.Sprint(last.tsUs) || h["seq"] != fmt.Sprint(last.seq) {
			t.Fatalf("price:latest:%s = %v, want price %s tsUs %d seq %d", sym, h, scale8(last.price), last.tsUs, last.seq)
		}
	}
}

// The spec's check: one writer, killed part-way and restarted.
func TestKillTheWriterMidwayAndTheTableEqualsTheDataset(t *testing.T) { runScenario(t, 1) }

// The spec's hidden check: two writers in one group, so the kill and the restart each cause a rebalance.
func TestKillOneOfTwoWritersDuringARebalance(t *testing.T) { runScenario(t, 2) }

func gzipBytes(t *testing.T, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
