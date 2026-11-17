//go:build integration

package control

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/publish"
	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/reader"
	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/replay"
)

// writeDataset makes a dataset of two symbols, `perSymbol` ticks each, 100 ms apart, all inside
// one UTC day, so that a replay at 1x takes about perSymbol/10 seconds.
func writeDataset(t *testing.T, root, id string, perSymbol int) {
	t.Helper()
	dayStart := int64(1767312000000000) // 2026-01-02 00:00:00 UTC
	dir := filepath.Join(root, id)
	type file struct {
		Path      string `json:"path"`
		Date      string `json:"date"`
		Rows      int    `json:"rows"`
		FirstSeq  int64  `json:"firstSeq"`
		LastSeq   int64  `json:"lastSeq"`
		FirstTsUs int64  `json:"firstTsUs"`
		LastTsUs  int64  `json:"lastTsUs"`
		Sha256    string `json:"sha256"`
	}
	type sym struct {
		Symbol string `json:"symbol"`
		Files  []file `json:"files"`
	}
	m := map[string]any{"formatVersion": "1", "datasetId": id, "createdAt": "2026-01-04T00:00:00Z", "source": "synthetic",
		"synthetic": true, "seed": nil, "priceScale": 8, "qtyScale": 8}
	var syms []sym
	for si, s := range []string{"BTCUSDT", "ETHUSDT"} {
		if err := os.MkdirAll(filepath.Join(dir, s), 0o755); err != nil {
			t.Fatal(err)
		}
		rel := fmt.Sprintf("%s/%s-2026-01-02.csv.gz", s, s)
		f, err := os.Create(filepath.Join(dir, rel))
		if err != nil {
			t.Fatal(err)
		}
		h := sha256.New()
		zw := gzip.NewWriter(io.MultiWriter(f, h))
		w := bufio.NewWriter(zw)
		_, _ = w.WriteString("symbol,ts_us,seq,price,qty,side\n")
		first, last := int64(0), int64(0)
		for i := 0; i < perSymbol; i++ {
			ts := dayStart + int64(i)*100_000 + int64(si)
			if i == 0 {
				first = ts
			}
			last = ts
			_, _ = fmt.Fprintf(w, "%s,%d,%d,100.00000000,1.00000000,buy\n", s, ts, i+1)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		syms = append(syms, sym{Symbol: s, Files: []file{{Path: rel, Date: "2026-01-02", Rows: perSymbol, FirstSeq: 1, LastSeq: int64(perSymbol),
			FirstTsUs: first, LastTsUs: last, Sha256: hex.EncodeToString(h.Sum(nil))}}})
	}
	m["symbols"] = syms
	b, _ := json.MarshalIndent(m, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), b, 0o644); err != nil {
		t.Fatal(err)
	}
}

// A replay through the controller against a real Kafka: all rows arrive on the ticks topic, and
// pause and resume work end to end (nothing is published while paused). Needs the dev stack
// (broker on localhost:29092, or KAFKA_BROKERS); it makes its own topics and deletes them.
//
//	go test -tags integration ./...
func TestIntegrationReplayPauseResumeAgainstRealKafka(t *testing.T) {
	brokers := []string{"localhost:29092"}
	if v := os.Getenv("KAFKA_BROKERS"); v != "" {
		brokers = strings.Split(v, ",")
	}
	suffix := time.Now().UnixNano()
	ticksTopic, dlqTopic := fmt.Sprintf("it-ctl-ticks-%d", suffix), fmt.Sprintf("it-ctl-dlq-%d", suffix)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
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

	root := t.TempDir()
	const perSymbol = 60 // 120 ticks in all, about 6 seconds at 1x
	writeDataset(t, root, "it-dataset", perSymbol)

	mk := func(topic string) publish.Config {
		return publish.Config{Brokers: brokers, Topic: topic, QueueSize: 100, DeliveryTimeout: 30 * time.Second}
	}
	factory := NewFactory(Deps{
		Datasets: reader.NewFSSource(root),
		NewTicks: func(id string) (*publish.Producer, error) {
			s, err := publish.NewKafkaSink(mk(ticksTopic))
			if err != nil {
				return nil, err
			}
			return publish.New(s, publish.Options{DatasetID: id, QueueSize: 100})
		},
		NewDLQ: func() (*publish.Producer, error) {
			s, err := publish.NewKafkaSink(mk(dlqTopic))
			if err != nil {
				return nil, err
			}
			return publish.NewRaw(s, 10)
		},
		Clock: replay.RealClock(),
	})
	c := New(ctx, factory, nil)
	if _, err := c.Start(ctx, "it-dataset", 1); err != nil {
		t.Fatal(err)
	}
	waitFor := func(what string, cond func() bool) {
		t.Helper()
		for deadline := time.Now().Add(60 * time.Second); !cond(); {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s; status %+v", what, c.Status())
			}
			<-time.After(20 * time.Millisecond)
		}
	}
	waitFor("some ticks", func() bool { return c.Status().TicksPublished >= 20 })
	if _, err := c.Pause(); err != nil {
		t.Fatal(err)
	}
	<-time.After(300 * time.Millisecond) // a tick already due may still go out: let it settle
	paused := c.Status().TicksPublished
	<-time.After(1500 * time.Millisecond)
	if after := c.Status().TicksPublished; after != paused {
		t.Fatalf("%d ticks while paused: %d then %d", after-paused, paused, after)
	}
	if _, err := c.Resume(); err != nil {
		t.Fatal(err)
	}
	waitFor("the end of the dataset", func() bool { return c.Status().State == Stopped })
	if got := c.Status().TicksPublished; got != 2*perSymbol {
		t.Fatalf("%d ticks published, want %d", got, 2*perSymbol)
	}

	cons, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(ticksTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	got, lastSeq := 0, map[string]int64{}
	for got < 2*perSymbol {
		fetches := cons.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			if ctx.Err() == nil && got == 0 {
				continue
			}
			t.Fatalf("after %d records: %v", got, err)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			got++
			var d decoded
			if err := json.Unmarshal(r.Value, &d); err != nil {
				t.Errorf("not JSON: %v", err)
				return
			}
			if string(r.Key) != d.Payload.Symbol || d.Payload.Seq != lastSeq[d.Payload.Symbol]+1 {
				t.Errorf("key %q symbol %q seq %d after %d", r.Key, d.Payload.Symbol, d.Payload.Seq, lastSeq[d.Payload.Symbol])
			}
			lastSeq[d.Payload.Symbol] = d.Payload.Seq
		})
	}
}
