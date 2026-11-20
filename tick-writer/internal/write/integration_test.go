//go:build integration

package write_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/consume"
	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/migrate"
	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/write"
)

// Run with the dev stack's Kafka up (`make up` in deploy/): the database is a throwaway container.
//
//	go test -tags integration -run TestEndToEndFromKafka ./internal/write/

func brokers() []string {
	if b := os.Getenv("KAFKA_BROKERS"); b != "" {
		return strings.Split(b, ",")
	}
	return []string{"localhost:29092"}
}

func TestEndToEndFromKafka(t *testing.T) {
	e := setup(t)
	const n = 20_000

	topic := fmt.Sprintf("e3-3-%d", time.Now().UnixNano())
	admin, err := kgo.NewClient(kgo.SeedBrokers(brokers()...))
	if err != nil {
		t.Fatal(err)
	}
	adm := kadm.NewClient(admin)
	if _, err := adm.CreateTopic(context.Background(), 6, 1, nil, topic); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = adm.DeleteTopics(context.Background(), topic); admin.Close() })

	// The test's own producer: Tick v1 events, keyed by symbol, as ingestion sends them.
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers()...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	var recs []*kgo.Record
	for i := 1; i <= n; i++ {
		sym := fmt.Sprintf("SYM%d", i%5)
		ts := day.Add(time.Duration(i) * 10 * time.Millisecond).UnixMicro()
		v := fmt.Sprintf(`{"eventId":"0e4d8fc8-3f37-4d39-b55e-1605df1da302","type":"Tick","version":1,"occurredAt":"2026-03-02T00:00:00Z","payload":{"symbol":"%s","tsUs":%d,"seq":%d,"price":"%d.00000000","qty":"0.50000000","side":"buy","datasetId":"e2e"}}`,
			sym, ts, i, i%1000+1)
		recs = append(recs, &kgo.Record{Topic: topic, Key: []byte(sym), Value: []byte(v)})
	}
	if err := producer.ProduceSync(context.Background(), recs...).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}

	pool, err := pgxpool.New(context.Background(), e.url)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	in := write.New(write.Config{Pool: pool, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	c, err := consume.New(consume.Config{
		Brokers: brokers(), Group: topic + "-g", Topic: topic, Handlers: []consume.Handler{in},
		MaxBatch: 5000, Linger: 200 * time.Millisecond, BackoffMin: 50 * time.Millisecond, BackoffMax: time.Second,
		ShutdownTimeout: 10 * time.Second, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	var runErr error
	go func() { defer wg.Done(); runErr = c.Run(ctx) }()

	deadline := time.Now().Add(90 * time.Second)
	for e.count(t) < n {
		if time.Now().After(deadline) {
			cancel()
			wg.Wait()
			t.Fatalf("only %d of %d rows after 90 s", e.count(t), n)
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	wg.Wait()
	if runErr != nil {
		t.Fatal(runErr)
	}
	if got := e.count(t); got != n {
		t.Fatalf("%d rows; want exactly %d", got, n)
	}

	in.Refresh(context.Background()) // what RefreshLoop does
	var bars, trades int64
	if err := e.conn.QueryRow(context.Background(), `SELECT count(*), sum(trade_count) FROM bars_1m`).Scan(&bars, &trades); err != nil {
		t.Fatal(err)
	}
	if bars == 0 || trades != n {
		t.Fatalf("bars_1m: %d bars counting %d trades; want %d trades", bars, trades, n)
	}
}

var _ = migrate.Options{} // the schema comes from setup()
