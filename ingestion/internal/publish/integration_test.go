//go:build integration

package publish

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
)

// Publishes 1,000 ticks over 5 symbols to a real Kafka and reads them back. It needs the dev
// stack (`make up` in the umbrella): the broker is on localhost:29092, or KAFKA_BROKERS. The
// test makes its own topic with the contract's 6 partitions and deletes it afterwards, so it
// does not touch `ticks`.
//
//	go test -tags integration ./internal/publish/
func TestIntegrationThousandTicksOverFiveSymbolsKeepPartitionAndOrder(t *testing.T) {
	brokers := []string{"localhost:29092"}
	if v := os.Getenv("KAFKA_BROKERS"); v != "" {
		brokers = strings.Split(v, ",")
	}
	topic := fmt.Sprintf("it-ticks-%d", time.Now().UnixNano())
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	admin, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	adm := kadm.NewClient(admin)
	if _, err := adm.CreateTopic(ctx, 6, 1, nil, topic); err != nil {
		t.Fatalf("cannot create a topic on %v (is the stack up?): %v", brokers, err)
	}
	defer func() { _, _ = adm.DeleteTopics(context.Background(), topic) }()

	sink, err := NewKafkaSink(Config{Brokers: brokers, Topic: topic, QueueSize: 50})
	if err != nil {
		t.Fatal(err)
	}
	p, err := New(sink, Options{DatasetID: "it-dataset", QueueSize: 50})
	if err != nil {
		t.Fatal(err)
	}
	symbols := []string{"BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT"}
	next := map[string]int64{}
	for i := 0; i < 1000; i++ {
		sym := symbols[(i*7)%len(symbols)]
		next[sym]++
		tk := reader.Tick{Symbol: sym, TsUs: 1767312000000000 + int64(i)*1000, Seq: next[sym], Price: 100000000 + int64(i), Qty: 100000000, Side: reader.SideBuy}
		if err := p.Publish(ctx, tk); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	if err := p.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
	if st := p.Stats(); st.Published != 1000 || st.Failed != 0 || st.QueueDepth != 0 {
		t.Fatalf("stats %+v", st)
	}

	cons, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	partitionOf := map[string]int32{}
	lastSeq := map[string]int64{}
	got := 0
	for got < 1000 {
		fetches := cons.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			if ctx.Err() == nil && got == 0 {
				continue // the topic's metadata may still be on its way right after CreateTopic
			}
			t.Fatalf("after %d records: %v", got, err)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			got++
			var e struct {
				Payload struct {
					Symbol string `json:"symbol"`
					Seq    int64  `json:"seq"`
				} `json:"payload"`
			}
			if err := json.Unmarshal(r.Value, &e); err != nil {
				t.Errorf("record %d is not JSON: %v", got, err)
				return
			}
			sym := e.Payload.Symbol
			if string(r.Key) != sym {
				t.Errorf("key %q, symbol %q", r.Key, sym)
			}
			if part, seen := partitionOf[sym]; seen && part != r.Partition {
				t.Errorf("%s on partitions %d and %d", sym, part, r.Partition)
			}
			partitionOf[sym] = r.Partition
			if e.Payload.Seq != lastSeq[sym]+1 {
				t.Errorf("%s: seq %d after %d", sym, e.Payload.Seq, lastSeq[sym])
			}
			lastSeq[sym] = e.Payload.Seq
		})
	}
	for _, sym := range symbols {
		if lastSeq[sym] != next[sym] {
			t.Errorf("%s: %d of %d arrived", sym, lastSeq[sym], next[sym])
		}
	}
}
