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

	"github.com/prometheus/client_golang/prometheus"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/consume"
	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/ops"
)

// registeredHandlers are the handlers `run` starts with. E3.3 adds the inserter and E3.4 the
// latest-price updater here. With none, `run` refuses to start: a consumer without a handler would
// commit offsets for ticks it never stored.
// stallLimit is how long a batch may keep failing before /healthz says so. A handler error that can
// never succeed (a row the database refuses) blocks every partition; this makes it visible to the
// orchestrator instead of only in a counter.
const stallLimit = 2 * time.Minute

func registeredHandlers() []consume.Handler { return nil }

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

func runService(ctx context.Context, getenv func(string) string, handlers []consume.Handler, stderr io.Writer) int {
	say := func(format string, a ...any) { _, _ = fmt.Fprintf(stderr, format+"\n", a...) }
	if len(handlers) == 0 {
		say("error: no handlers are registered yet (the inserter arrives with E3.3); not consuming, because committing offsets without storing the ticks would lose them")
		return 1
	}
	batch, err := strconv.Atoi(envOr(getenv, "TICKS_BATCH_SIZE", "500"))
	if err != nil || batch < 1 {
		say("error: TICKS_BATCH_SIZE must be a positive whole number")
		return 2
	}
	cfg := consume.Config{
		Brokers:         strings.Split(envOr(getenv, "KAFKA_BROKERS", "localhost:29092"), ","),
		Group:           envOr(getenv, "TICKS_CONSUMER_GROUP", "tick-writer"),
		Topic:           envOr(getenv, "TICKS_TOPIC", "ticks"),
		Handlers:        handlers,
		MaxBatch:        batch,
		BackoffMin:      200 * time.Millisecond,
		BackoffMax:      10 * time.Second,
		ShutdownTimeout: 20 * time.Second,
		Logger:          slog.New(slog.NewJSONHandler(os.Stderr, nil)),
	}
	reg := prometheus.NewRegistry()
	cfg.Metrics = consume.NewMetrics(reg)
	c, err := consume.New(cfg)
	if err != nil {
		say("error: %v", err)
		return 1
	}

	srv := &http.Server{Addr: metricsAddr(getenv), Handler: ops.Handler(reg, func(ctx context.Context) error {
		// Healthy means Kafka answers and the loop is not stuck on a batch that keeps failing.
		if c.Stalled(stallLimit) {
			return errors.New("a batch has been failing for too long")
		}
		return c.Ping(ctx)
	}, 5*time.Second, time.Now), ReadHeaderTimeout: 5 * time.Second}
	// The lag reporter gets its own context: if Run fails for good while the signal context is still
	// live, it must be stopped too, or the process would never exit and nothing would restart it.
	bgCtx, stopBackground := context.WithCancel(ctx)
	defer stopBackground()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			say("error: health and metrics server: %v", err)
		}
	}()
	go func() {
		defer wg.Done()
		if err := consume.ReportLag(bgCtx, cfg, cfg.Metrics.Lag, 10*time.Second); err != nil {
			say("error: lag reporter: %v", err)
		}
	}()

	code := 0
	if err := c.Run(ctx); err != nil {
		say("error: %v", err)
		code = 1
	}
	stopBackground()
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdown)
	wg.Wait()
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
