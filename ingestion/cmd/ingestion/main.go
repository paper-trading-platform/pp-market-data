// Command ingestion replays tick datasets into Kafka and serves the replay control API
// (contracts/openapi/admin-replay.yaml). Configuration comes from the environment only; see the
// README. Layer 1 has no authentication on the control API: it is for the internal network.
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

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/config"
	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/control"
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
		Clock: replay.RealClock(),
		Log:   log,
	})
	ctl := control.New(ctx, factory, log)

	l, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("control API: %w", err)
	}
	srv := &http.Server{
		Handler:           control.Handler(ctl, log),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second, // a body that trickles in does not hold a connection for ever
		IdleTimeout:       60 * time.Second,
		// no WriteTimeout: Stop may take up to the flush timeout before it answers
	}
	if host, _, err := net.SplitHostPort(l.Addr().String()); err == nil {
		if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
			log.Warn("the control API is listening beyond loopback and has no authentication in Layer 1: keep it on the internal network", "addr", l.Addr().String())
		}
	}
	log.Info("replay control API listening", "addr", l.Addr().String())

	if err := control.Autostart(ctx, ctl, cfg.AutostartDataset, cfg.AutostartSpeed); err != nil {
		stop()
		_ = l.Close()
		return err
	}
	if err := control.Serve(ctx, srv, l, ctl, 20*time.Second); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	log.Info("ingestion stopped cleanly")
	return nil
}

func datasetSource(cfg config.Config) (reader.Source, error) {
	if cfg.S3 == nil {
		return reader.NewFSSource(cfg.DatasetsDir), nil
	}
	return reader.NewS3Source(reader.S3Config{Endpoint: cfg.S3.Endpoint, Bucket: cfg.S3.Bucket, Prefix: cfg.S3.Prefix,
		AccessKey: cfg.S3.AccessKey, SecretKey: cfg.S3.SecretKey, UseSSL: cfg.S3.UseSSL})
}
