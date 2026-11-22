package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/consume"
	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/latest"
	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/ops"
	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/quality"
	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/write"
)

// stallLimit is how long a batch may keep failing before /healthz says so. A handler error that can
// never succeed (a row the database refuses) blocks every partition; this makes it visible to the
// orchestrator instead of only in a counter.
const stallLimit = 2 * time.Minute

func envOr(getenv func(string) string, key, def string) string {
	if v := strings.TrimSpace(getenv(key)); v != "" {
		return v
	}
	return def
}

// metricsAddr is where /healthz and /metrics listen. The default is the loopback; the image sets
// METRICS_LISTEN_ADDR=0.0.0.0:9102.
func metricsAddr(getenv func(string) string) string {
	return envOr(getenv, "METRICS_LISTEN_ADDR", "127.0.0.1:9102")
}

// serviceConfig is everything `run` reads from the environment, checked.
type serviceConfig struct {
	dbURL       string
	valkeyAddr  string // VALKEY_ADDR: when set, the latest-price updater (E3.4) runs
	rules       quality.Rules
	metricsAddr string
	consumer    consume.Config // without Handlers, Metrics and Logger: runService adds them
}

// loadServiceConfig reads and checks the environment of `run`. hasExtraHandlers says whether a
// handler is supplied by other means (tests): with no handler at all `run` refuses to start, because
// a consumer without one would commit offsets for ticks it never stored.
func loadServiceConfig(getenv func(string) string, hasExtraHandlers bool) (serviceConfig, error) {
	dbURL := strings.TrimSpace(getenv("TICKS_DB_URL"))
	valkeyAddr := strings.TrimSpace(getenv("VALKEY_ADDR"))
	if dbURL == "" && valkeyAddr == "" && !hasExtraHandlers {
		return serviceConfig{}, errors.New("TICKS_DB_URL is not set: the inserter needs it, and without a handler nothing is consumed (committing offsets for ticks that were not stored would lose them)")
	}
	batch, err := strconv.Atoi(envOr(getenv, "TICKS_BATCH_SIZE", "5000"))
	if err != nil || batch < 1 {
		return serviceConfig{}, errors.New("TICKS_BATCH_SIZE must be a positive whole number")
	}
	linger, err := time.ParseDuration(envOr(getenv, "TICKS_FLUSH_INTERVAL", "200ms"))
	if err != nil || linger < 0 {
		return serviceConfig{}, errors.New("TICKS_FLUSH_INTERVAL must be a duration such as 200ms")
	}
	rules := quality.Rules{}
	if v := strings.TrimSpace(getenv("TICKS_MIN_TS")); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			return serviceConfig{}, errors.New("TICKS_MIN_TS must be an RFC 3339 time such as 2009-01-03T00:00:00Z")
		}
		rules.MinTsUs = t.UnixMicro()
	}
	if v := strings.TrimSpace(getenv("TICKS_MAX_AHEAD")); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return serviceConfig{}, errors.New("TICKS_MAX_AHEAD must be a positive duration such as 24h")
		}
		rules.MaxAhead = d
	}
	return serviceConfig{
		rules:       rules,
		dbURL:       dbURL,
		valkeyAddr:  valkeyAddr,
		metricsAddr: metricsAddr(getenv),
		consumer: consume.Config{
			Brokers:         strings.Split(envOr(getenv, "KAFKA_BROKERS", "localhost:29092"), ","),
			Group:           envOr(getenv, "TICKS_CONSUMER_GROUP", "tick-writer"),
			Topic:           envOr(getenv, "TICKS_TOPIC", "ticks"),
			MaxBatch:        batch,
			Linger:          linger,
			BackoffMin:      200 * time.Millisecond,
			BackoffMax:      10 * time.Second,
			ShutdownTimeout: 20 * time.Second,
		},
	}, nil
}

// newOpsServer serves /healthz and /metrics. Healthy means Kafka answers and the loop is not stuck
// on a batch that keeps failing.
func newOpsServer(addr string, reg *prometheus.Registry, c *consume.Consumer) *http.Server {
	health := func(ctx context.Context) error {
		if c.Stalled(stallLimit) {
			return errors.New("a batch has been failing for too long")
		}
		return c.Ping(ctx)
	}
	return &http.Server{Addr: addr, Handler: ops.Handler(reg, health, 5*time.Second, time.Now), ReadHeaderTimeout: 5 * time.Second}
}

// background owns the goroutines that run next to the consumer: the ops server, the lag reporter
// and the refresh loop. They get their own context, so that if the consumer fails for good while
// the signal context is still live they are stopped too; otherwise the process would never exit and
// nothing would restart it.
type background struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func startBackground(ctx context.Context, say func(string, ...any), srv *http.Server, cfg consume.Config, inserter *write.Inserter) *background {
	bgCtx, cancel := context.WithCancel(ctx)
	b := &background{cancel: cancel}
	b.go1(func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			say("error: health and metrics server: %v", err)
		}
	})
	b.go1(func() {
		if err := consume.ReportLag(bgCtx, cfg, cfg.Metrics.Lag, 10*time.Second); err != nil {
			say("error: lag reporter: %v", err)
		}
	})
	if inserter != nil {
		b.go1(func() { inserter.RefreshLoop(bgCtx) }) // refreshes once more when bgCtx ends
	}
	return b
}

func (b *background) go1(f func()) {
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		f()
	}()
}

// stop ends the goroutines and waits for them, the ops server first.
func (b *background) stop(ctx context.Context, srv *http.Server) {
	b.cancel()
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdown)
	b.wg.Wait()
}

// runService consumes the ticks topic until ctx ends or the consumer fails for good, and returns
// the exit code. The inserter (E3.3) is a handler whenever TICKS_DB_URL is set; E3.4 adds the
// latest-price updater. extra are further handlers (tests).
func runService(ctx context.Context, getenv func(string) string, extra []consume.Handler, stderr io.Writer) int {
	say := func(format string, a ...any) { _, _ = fmt.Fprintf(stderr, format+"\n", a...) }
	sc, err := loadServiceConfig(getenv, len(extra) > 0)
	if err != nil {
		say("error: %v", err)
		return 2
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	reg := prometheus.NewRegistry()

	handlers := append([]consume.Handler(nil), extra...)
	var inserter *write.Inserter
	if sc.dbURL != "" {
		pool, err := pgxpool.New(ctx, sc.dbURL)
		if err != nil {
			say("error: database: %v", err) // pgx hides the password in its errors
			return 1
		}
		defer pool.Close() // runs last, after the refresh loop has done its final pass
		inserter = write.New(write.Config{Pool: pool, Metrics: write.NewMetrics(reg), Logger: logger})
		handlers = append(handlers, inserter)
	}

	if sc.valkeyAddr != "" {
		vc := redis.NewClient(&redis.Options{Addr: sc.valkeyAddr, Password: getenv("VALKEY_PASSWORD")})
		defer func() { _ = vc.Close() }()
		handlers = append(handlers, latest.New(latest.Config{Client: vc}))
	}

	// E3.5: a tick that fails the rules, and a message that does not decode, go to ticks.dlq before any
	// handler sees the batch. A DLQ publish that fails keeps the batch from being committed.
	producer, err := quality.NewKafkaProducer(sc.consumer.Brokers)
	if err != nil {
		say("error: DLQ producer: %v", err)
		return 1
	}
	defer producer.Close()

	cfg := sc.consumer
	cfg.Handlers, cfg.Metrics, cfg.Logger = handlers, consume.NewMetrics(reg), logger
	cfg.Rejecter = quality.NewDLQ(quality.DLQConfig{Producer: producer, Metrics: quality.NewMetrics(reg)})
	cfg.Quality = sc.rules
	c, err := consume.New(cfg)
	if err != nil {
		say("error: %v", err)
		return 1
	}

	srv := newOpsServer(sc.metricsAddr, reg, c)
	bg := startBackground(ctx, say, srv, cfg, inserter)
	code := 0
	if err := c.Run(ctx); err != nil {
		say("error: %v", err)
		code = 1
	}
	bg.stop(ctx, srv)
	return code
}

// healthcheck asks this process's own /healthz; the exit code is the answer (for the image's HEALTHCHECK).
func healthcheck(ctx context.Context, getenv func(string) string, stderr io.Writer) int {
	addr := metricsAddr(getenv)
	if host, port, err := net.SplitHostPort(addr); err == nil && (host == "" || host == "0.0.0.0" || host == "::") {
		addr = net.JoinHostPort("127.0.0.1", port)
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/healthz", nil)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "unhealthy:", err)
		return 1
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "unhealthy:", err)
		return 1
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		_, _ = fmt.Fprintln(stderr, "unhealthy: status", resp.StatusCode)
		return 1
	}
	return 0
}
