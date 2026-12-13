// Command ingestion replays tick datasets into Kafka and serves the replay control API
// (contracts/openapi/admin-replay.yaml). Configuration comes from the environment only; see the
// README. Every route of the control API needs an access token with the `replay:control`
// permission, checked here (E2.7); /healthz and /metrics are open.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/auth"
	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/config"
	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/control"
	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/ops"
	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/publish"
	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/replay"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if len(os.Args) > 1 && (os.Args[1] == "--version" || os.Args[1] == "version") {
		fmt.Println("ingestion", version)
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(healthcheck())
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("ingestion stopped", "error", err.Error())
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	cfg, err := config.FromEnv()
	if err != nil {
		return err
	}
	log.Info("ingestion starting", "version", version, "config", cfg)
	if cfg.LoadMultiplier > 1 {
		log.Warn("load mode on", "multiplier", cfg.LoadMultiplier,
			"note", "output is synthetic: every tick is also published as copies with the symbols <SYMBOL>X001 and up and the datasetId <dataset>.synthetic")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	src, err := datasetSource(cfg)
	if err != nil {
		return err
	}
	ticksCfg, dlqCfg := cfg.Kafka, cfg.Kafka
	dlqCfg.Topic = cfg.DLQTopic
	factory := control.NewFactory(control.Deps{
		Datasets: src,
		NewTicks: func(datasetID string) (*publish.Producer, error) {
			sink, err := publish.NewKafkaSink(ticksCfg)
			if err != nil {
				return nil, err
			}
			return publish.New(sink, publish.Options{DatasetID: datasetID, QueueSize: ticksCfg.QueueSize})
		},
		NewDLQ: func() (*publish.Producer, error) {
			sink, err := publish.NewKafkaSink(dlqCfg)
			if err != nil {
				return nil, err
			}
			return publish.NewRaw(sink, 1000)
		},
		Clock:          replay.RealClock(),
		Log:            log,
		LoadMultiplier: cfg.LoadMultiplier,
	})
	ctl := control.New(ctx, factory, log)

	l, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("control API: %w", err)
	}
	srv := &http.Server{
		Handler:           control.Handler(ctl, log, controlGuard(cfg, log)),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second, // a body that trickles in does not hold a connection for ever
		IdleTimeout:       60 * time.Second,
		// no WriteTimeout: Stop may take up to the flush timeout before it answers
	}
	log.Info("replay control API listening", "addr", l.Addr().String())

	pinger, err := ops.NewKafkaPinger(cfg.Kafka.Brokers)
	if err != nil {
		_ = l.Close()
		return err
	}
	defer pinger.Close()
	ml, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.MetricsAddr)
	if err != nil {
		_ = l.Close()
		return fmt.Errorf("metrics: %w", err)
	}
	opsSrv := &http.Server{
		Handler:           ops.Handler(ctl, ops.NewCachedPinger(pinger, 5*time.Second, 3*time.Second), log),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	opsDone := make(chan error, 1)
	go func() {
		err := opsSrv.Serve(ml)
		opsDone <- err
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("the health and metrics server failed; stopping, so that nothing runs without them", "error", err.Error())
			stop() // a service without /healthz would be reported unhealthy for ever: end it
		}
	}()
	log.Info("health and metrics listening", "addr", ml.Addr().String())

	if err := control.Autostart(ctx, ctl, cfg.AutostartDataset, cfg.AutostartSpeed); err != nil {
		stop()
		_ = l.Close()
		_ = opsSrv.Close()
		return err
	}
	serveErr := control.Serve(ctx, srv, l, ctl, 20*time.Second)
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = opsSrv.Shutdown(sctx)
	opsErr := <-opsDone
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		return serveErr
	}
	if opsErr != nil && !errors.Is(opsErr, http.ErrServerClosed) {
		return fmt.Errorf("health and metrics server: %w", opsErr)
	}
	log.Info("ingestion stopped cleanly")
	return nil
}

// controlGuard is the token check in front of every route of the control API: a valid access token
// from auth (its keys come from AUTH_JWKS_URL, fetched on first use) that carries `replay:control`.
// The service starts and replays even when auth cannot be reached; the calls are refused until it can.
func controlGuard(cfg config.Config, log *slog.Logger) control.Guard {
	keys := auth.NewKeySet(auth.KeySetConfig{
		URL: cfg.AuthJWKSURL, CacheTTL: cfg.AuthJWKSCache, MinRefresh: cfg.AuthJWKSMinRefresh,
		FetchTimeout: 5 * time.Second, Log: log,
	})
	return auth.Require(auth.NewVerifier(keys, nil), replayControl, log)
}

// replayControl is the permission of admin-replay.yaml (ADR-016).
const replayControl = "replay:control"

func datasetSource(cfg config.Config) (reader.Source, error) {
	if cfg.S3 == nil {
		return reader.NewFSSource(cfg.DatasetsDir), nil
	}
	return reader.NewS3Source(reader.S3Config{Endpoint: cfg.S3.Endpoint, Bucket: cfg.S3.Bucket, Prefix: cfg.S3.Prefix,
		AccessKey: cfg.S3.AccessKey, SecretKey: cfg.S3.SecretKey, UseSSL: cfg.S3.UseSSL})
}

// healthcheck is the container's HEALTHCHECK: the image has no shell, wget or curl, so the binary
// asks its own /healthz. It exits 0 when that answers 200 and 1 otherwise.
func healthcheck() int {
	addr := os.Getenv("METRICS_LISTEN_ADDR")
	if addr == "" {
		addr = "0.0.0.0:9101"
	}
	if err := ops.Check(context.Background(), addr); err != nil {
		fmt.Fprintln(os.Stderr, "unhealthy:", err)
		return 1
	}
	return 0
}
