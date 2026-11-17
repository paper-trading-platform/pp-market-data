//go:build integration

package publish

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
)

// The same ten ticks with two bad ones, through real Kafka: eight records on the ticks topic and
// two on the DLQ topic. Needs the dev stack (broker on localhost:29092, or KAFKA_BROKERS); it
// makes its own two topics and deletes them.
//
//	go test -tags integration ./internal/publish/
func TestIntegrationTenTicksTwoBadGiveEightOnTicksAndTwoOnTheDLQ(t *testing.T) {
	brokers := []string{"localhost:29092"}
	if v := os.Getenv("KAFKA_BROKERS"); v != "" {
		brokers = strings.Split(v, ",")
	}
	suffix := time.Now().UnixNano()
	ticksTopic, dlqTopic := fmt.Sprintf("it-ticks-%d", suffix), fmt.Sprintf("it-dlq-%d", suffix)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	admin, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	adm := kadm.NewClient(admin)
	for topic, parts := range map[string]int32{ticksTopic: 6, dlqTopic: 1} {
		if _, err := adm.CreateTopic(ctx, parts, 1, nil, topic); err != nil {
			t.Fatalf("cannot create %s on %v (is the stack up?): %v", topic, brokers, err)
		}
		defer func(topic string) { _, _ = adm.DeleteTopics(context.Background(), topic) }(topic)
	}

	mk := func(topic string) *Producer {
		sink, err := NewKafkaSink(Config{Brokers: brokers, Topic: topic, QueueSize: 20, DeliveryTimeout: 30 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		p, err := NewRaw(sink, 20)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	tickSink, err := NewKafkaSink(Config{Brokers: brokers, Topic: ticksTopic, QueueSize: 20, DeliveryTimeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	tickProd, err := New(tickSink, Options{DatasetID: "it-dataset", QueueSize: 20})
	if err != nil {
		t.Fatal(err)
	}
	dlqProd := mk(dlqTopic)
	pipe, err := NewPipeline(tickProd, dlqProd, PipelineOptions{DatasetID: "it-dataset"})
	if err != nil {
		t.Fatal(err)
	}

	i := int64(0)
	next := func(context.Context) (reader.Tick, error) {
		if i == 10 {
			return reader.Tick{}, io.EOF
		}
		i++
		tk := reader.Tick{Symbol: "BTCUSDT", TsUs: 1767312000000000 + i, Seq: i, Price: 100000000, Qty: 100000000, Side: reader.SideBuy}
		if i == 4 {
			tk.Price = 0
		}
		if i == 8 {
			tk.Symbol = "btc"
		}
		return tk, nil
	}
	f := pipe.Filter(next)
	for {
		tk, err := f(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := pipe.Emit(ctx, tk); err != nil {
			t.Fatal(err)
		}
	}
	if err := tickProd.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := dlqProd.Close(ctx); err != nil {
		t.Fatal(err)
	}

	count := func(topic string, want int) {
		cons, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
		if err != nil {
			t.Fatal(err)
		}
		defer cons.Close()
		got := 0
		for got < want {
			fetches := cons.PollFetches(ctx)
			if err := fetches.Err(); err != nil {
				if ctx.Err() == nil && got == 0 {
					continue // metadata may still be on its way right after CreateTopic
				}
				t.Fatalf("%s after %d records: %v", topic, got, err)
			}
			got += fetches.NumRecords()
		}
		// nothing more may arrive: a short extra poll
		extra, cancelExtra := context.WithTimeout(ctx, 2*time.Second)
		defer cancelExtra()
		got += cons.PollFetches(extra).NumRecords()
		if got != want {
			t.Errorf("%s: %d records, want %d", topic, got, want)
		}
	}
	count(ticksTopic, 8)
	count(dlqTopic, 2)
}
