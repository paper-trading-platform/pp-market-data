//go:build integration

package quality_test

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/consume"
	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/dbtest"
	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/latest"
	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/migrate"
	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/quality"
	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/write"
)

// Run: go test -tags integration ./internal/quality/ (Docker must be running).
// It starts three throwaway containers, each removed at the end: TimescaleDB (the dev stack's image, through dbtest),
// Valkey 8.0.2 and Apache Kafka 3.9.0 (single node, KRaft). KAFKA_BROKERS and VALKEY_ADDR use servers that already run.

func randomName(prefix string) string {
	b := make([]byte, 4)
	_, _ = cryptorand.Read(b)
	return prefix + hex.EncodeToString(b)
}

func docker(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.CommandContext(context.Background(), "docker", args...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker %s: %v: %s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port
}

func startValkey(t *testing.T) string {
	t.Helper()
	if a := os.Getenv("VALKEY_ADDR"); a != "" {
		return a
	}
	name := randomName("quality-valkey-")
	docker(t, "run", "-d", "--rm", "--name", name, "-p", "127.0.0.1::6379", "valkey/valkey:8.0.2-alpine")
	t.Cleanup(func() { _ = exec.CommandContext(context.Background(), "docker", "rm", "-f", name).Run() })
	addr := strings.Replace(strings.SplitN(docker(t, "port", name, "6379/tcp"), "\n", 2)[0], "0.0.0.0", "127.0.0.1", 1)
	cl := redis.NewClient(&redis.Options{Addr: addr})
	defer func() { _ = cl.Close() }()
	for i := 0; cl.Ping(context.Background()).Err() != nil; i++ {
		if i > 100 {
			t.Fatal("valkey did not start")
		}
		time.Sleep(100 * time.Millisecond)
	}
	return addr
}

func startKafka(t *testing.T) []string {
	t.Helper()
	if b := os.Getenv("KAFKA_BROKERS"); b != "" {
		return strings.Split(b, ",")
	}
	port := freePort(t)
	name := randomName("quality-kafka-")
	docker(t, "run", "-d", "--rm", "--name", name,
		"-p", fmt.Sprintf("127.0.0.1:%d:9092", port),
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
	t.Cleanup(func() { _ = exec.CommandContext(context.Background(), "docker", "rm", "-f", name).Run() })
	brokers := []string{fmt.Sprintf("127.0.0.1:%d", port)}
	deadline := time.Now().Add(120 * time.Second)
	for {
		cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_, err = kadm.NewClient(cl).ListTopics(ctx)
			cancel()
			cl.Close()
		}
		if err == nil {
			return brokers
		}
		if time.Now().After(deadline) {
			t.Fatalf("kafka did not start: %v", err)
		}
		time.Sleep(time.Second)
	}
}

func eventJSON(symbol string, tsUs, seq int64, price string) []byte {
	id := fmt.Sprintf("00000000-0000-4000-8000-%012d", seq)
	return []byte(fmt.Sprintf(`{"eventId":"%s","type":"Tick","version":1,"occurredAt":"2026-01-02T00:00:00Z","payload":{"symbol":"%s","tsUs":%d,"seq":%d,"price":"%s","qty":"1.00000000","side":"buy","datasetId":"q"}}`,
		id, symbol, tsUs, seq, price))
}

func TestThreeBadTicksAmong100Go97ToTheTableAndThreeToTheDlq(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// the three stores
	srv, err := dbtest.Start()
	if err != nil {
		t.Fatalf("TimescaleDB container: %v", err)
	}
	defer srv.Stop()
	db := srv.NewDB(t)
	if _, err := migrate.Run(ctx, db.OwnerURL, migrate.Options{}); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, db.OwnerURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	valkey := redis.NewClient(&redis.Options{Addr: startValkey(t)})
	defer func() { _ = valkey.Close() }()
	brokers := startKafka(t)

	suffix := randomName("")
	topic, dlqTopic := "ticks-q-"+suffix, "ticks.dlq-q-"+suffix
	admin, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err := kadm.NewClient(admin).CreateTopics(ctx, 1, 1, nil, topic, dlqTopic); err != nil {
		t.Fatal(err)
	}

	// 100 messages for one symbol: 97 good ones with tsUs now-97s .. now-1s, and three bad ones placed so that a missing rule would
	// show: the far-future tick would become the "latest price", the old one and the malformed one would be rows or crash the batch
	now := time.Now()
	base := now.Add(-100 * time.Second).UnixMicro()
	var records []*kgo.Record
	badAt := map[int]bool{10: true, 50: true, 90: true}
	good := 0
	for i := 0; i < 100; i++ {
		var v []byte
		switch i {
		case 10:
			v = []byte(`{"eventId": "broken", "payload": {"symbol": "BTCUSDT",, }`) // malformed JSON
		case 50:
			v = eventJSON("BTCUSDT", 1_000, int64(1000+i), "999.00000000") // 1970
		case 90:
			v = eventJSON("BTCUSDT", now.Add(72*time.Hour).UnixMicro(), int64(1000+i), "999.00000000") // 3 days ahead
		default:
			good++
			v = eventJSON("BTCUSDT", base+int64(good)*1_000_000, int64(good), fmt.Sprintf("%d.50000000", 100+good))
		}
		records = append(records, &kgo.Record{Topic: topic, Key: []byte("BTCUSDT"), Value: v})
	}
	if good != 97 || len(badAt) != 3 {
		t.Fatalf("test data: %d good", good)
	}
	if err := admin.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}

	// the service's pieces, wired as runService wires them
	reg := prometheus.NewRegistry()
	producer, err := quality.NewKafkaProducer(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	c, err := consume.New(consume.Config{
		Brokers: brokers, Group: "quality-" + suffix, Topic: topic,
		Handlers: []consume.Handler{write.New(write.Config{Pool: pool}), latest.New(latest.Config{Client: valkey})},
		Rejecter: quality.NewDLQ(quality.DLQConfig{Producer: producer, Topic: dlqTopic, Metrics: quality.NewMetrics(reg)}),
		Quality:  quality.Rules{},
		Metrics:  consume.NewMetrics(reg),
		MaxBatch: 500, Linger: 200 * time.Millisecond, BackoffMin: 100 * time.Millisecond, BackoffMax: time.Second,
		ShutdownTimeout: 10 * time.Second,
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- c.Run(runCtx) }()
	defer func() { stop(); <-done }() //nolint:errcheck // the error was checked by the assertions above; this only waits for Run to return

	var rows int
	deadline := time.Now().Add(90 * time.Second)
	for {
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM ticks").Scan(&rows); err != nil {
			t.Fatal(err)
		}
		if rows == 97 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("rows %d, want 97", rows)
		}
		time.Sleep(200 * time.Millisecond)
	}
	// nothing more arrives later
	time.Sleep(time.Second)
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM ticks").Scan(&rows); err != nil || rows != 97 {
		t.Fatalf("rows %d (%v), want 97", rows, err)
	}
	var bad int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM ticks WHERE price = 99900000000").Scan(&bad); err != nil || bad != 0 {
		t.Fatalf("%d rows of the bad ticks reached the table (%v)", bad, err)
	}

	// the latest price is the newest VALID tick, not the three-days-ahead one
	h, err := valkey.HGetAll(ctx, "price:latest:BTCUSDT").Result()
	if err != nil {
		t.Fatal(err)
	}
	wantTs := fmt.Sprint(base + 97*1_000_000)
	if h["tsUs"] != wantTs || h["seq"] != "97" || h["price"] != "197.50000000" {
		t.Fatalf("latest %v, want tsUs %s seq 97 price 197.50000000", h, wantTs)
	}

	// three messages on the DLQ, each with its reason and its original bytes
	cons, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(dlqTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	codes := map[string]int{}
	var seen int
	pollCtx, pollCancel := context.WithTimeout(ctx, 30*time.Second)
	defer pollCancel()
	for seen < 3 && pollCtx.Err() == nil {
		cons.PollRecords(pollCtx, 10).EachRecord(func(r *kgo.Record) {
			seen++
			var env struct {
				Type    string `json:"type"`
				Payload struct {
					OriginalTopic string `json:"originalTopic"`
					OriginalKey   string `json:"originalKey"`
					OriginalValue string `json:"originalValue"`
					Service       string `json:"service"`
					Reason        struct{ Code, Message string }
				} `json:"payload"`
			}
			if err := json.Unmarshal(r.Value, &env); err != nil {
				t.Errorf("DLQ message is not JSON: %v", err)
				return
			}
			if env.Type != "DlqEnvelope" || env.Payload.Service != "tick-writer" || env.Payload.OriginalTopic != topic || env.Payload.OriginalKey != "BTCUSDT" || string(r.Key) != "BTCUSDT" {
				t.Errorf("envelope %+v key %q", env, r.Key)
			}
			codes[env.Payload.Reason.Code]++
			if env.Payload.Reason.Code == consume.CodeInvalidTick && !strings.Contains(env.Payload.OriginalValue, `"broken"`) {
				t.Errorf("the malformed payload was not kept: %q", env.Payload.OriginalValue)
			}
		})
	}
	want := map[string]int{consume.CodeInvalidTick: 1, quality.CodeTimestampTooOld: 1, quality.CodeTimestampTooFarAhead: 1}
	if fmt.Sprint(codes) != fmt.Sprint(want) {
		t.Fatalf("DLQ codes %v, want %v", codes, want)
	}
	shortCtx, shortCancel := context.WithTimeout(ctx, 3*time.Second)
	defer shortCancel()
	if extra := cons.PollRecords(shortCtx, 1); len(extra.Records()) != 0 {
		t.Fatal("more than 3 messages on the DLQ")
	}
}
