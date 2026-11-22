//go:build integration

package latest

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/consume"
)

// Run: go test -tags integration ./internal/latest/
// With VALKEY_ADDR set the tests use that server; otherwise they start a throwaway valkey/valkey:8.0.2-alpine
// container with the Docker CLI (the dev stack's image) and remove it at the end.
var addr string

func TestMain(m *testing.M) {
	os.Exit(runAll(m))
}

func runAll(m *testing.M) int {
	if addr = os.Getenv("VALKEY_ADDR"); addr != "" {
		return m.Run()
	}
	b := make([]byte, 4)
	_, _ = cryptorand.Read(b)
	name := "latest-test-" + hex.EncodeToString(b)
	out, err := exec.CommandContext(context.Background(), "docker", "run", "-d", "--rm", "--name", name, "-p", "127.0.0.1::6379", "valkey/valkey:8.0.2-alpine").CombinedOutput()
	if err != nil {
		fmt.Fprintf(os.Stderr, "docker run valkey: %v: %s\n", err, out)
		return 1
	}
	defer func() { _ = exec.CommandContext(context.Background(), "docker", "rm", "-f", name).Run() }()
	port, err := exec.CommandContext(context.Background(), "docker", "port", name, "6379/tcp").Output()
	if err != nil {
		fmt.Fprintf(os.Stderr, "docker port: %v\n", err)
		return 1
	}
	addr = strings.TrimSpace(strings.Split(string(port), "\n")[0])
	addr = strings.Replace(addr, "0.0.0.0", "127.0.0.1", 1)
	cl := redis.NewClient(&redis.Options{Addr: addr})
	defer func() { _ = cl.Close() }()
	for i := 0; ; i++ {
		if cl.Ping(context.Background()).Err() == nil {
			break
		}
		if i > 100 {
			fmt.Fprintln(os.Stderr, "valkey did not start")
			return 1
		}
		time.Sleep(100 * time.Millisecond)
	}
	return m.Run()
}

func newUpdater(t *testing.T) (*Updater, *redis.Client, string) {
	t.Helper()
	cl := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = cl.Close() })
	return New(Config{Client: cl}), cl, fmt.Sprintf("T%d", time.Now().UnixNano())
}

func get(t *testing.T, cl *redis.Client, sym string) map[string]string {
	t.Helper()
	m, err := cl.HGetAll(context.Background(), "price:latest:"+sym).Result()
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestWritesThePriceTsAndSeq(t *testing.T) {
	u, cl, sym := newUpdater(t)
	if err := u.Handle(context.Background(), []consume.Tick{tk(sym, 1700000000000000, 7, 6543210012345)}); err != nil {
		t.Fatal(err)
	}
	m := get(t, cl, sym)
	if m["price"] != "65432.10012345" || m["tsUs"] != "1700000000000000" || m["seq"] != "7" || len(m) != 3 {
		t.Fatalf("got %v", m)
	}
}

func TestAnOlderTickAfterANewerOneChangesNothing(t *testing.T) {
	u, cl, sym := newUpdater(t)
	ctx := context.Background()
	_ = u.Handle(ctx, []consume.Tick{tk(sym, 200, 5, 20000000000)})
	before := get(t, cl, sym)
	_ = u.Handle(ctx, []consume.Tick{tk(sym, 100, 99, 10000000000)})
	_ = u.Handle(ctx, []consume.Tick{tk(sym, 200, 4, 10000000000)})
	if after := get(t, cl, sym); fmt.Sprint(after) != fmt.Sprint(before) || before["seq"] != "5" {
		t.Fatalf("changed: %v -> %v", before, after)
	}
}

func TestEqualTsWithHigherSeqWins(t *testing.T) {
	u, cl, sym := newUpdater(t)
	ctx := context.Background()
	_ = u.Handle(ctx, []consume.Tick{tk(sym, 200, 5, 1)})
	_ = u.Handle(ctx, []consume.Tick{tk(sym, 200, 6, 2)})
	if m := get(t, cl, sym); m["seq"] != "6" || m["price"] != "0.00000002" {
		t.Fatalf("got %v", m)
	}
}

func TestRedeliveringABatchChangesNothing(t *testing.T) {
	u, cl, sym := newUpdater(t)
	ctx := context.Background()
	batch := []consume.Tick{tk(sym, 10, 1, 1), tk(sym, 30, 2, 3), tk(sym, 20, 3, 2)}
	_ = u.Handle(ctx, batch)
	first := get(t, cl, sym)
	for range 3 {
		if err := u.Handle(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	if fmt.Sprint(get(t, cl, sym)) != fmt.Sprint(first) || first["tsUs"] != "30" {
		t.Fatalf("got %v, first %v", get(t, cl, sym), first)
	}
}

func TestValuesPastTwoToThe53AreComparedExactly(t *testing.T) {
	u, cl, sym := newUpdater(t)
	ctx := context.Background()
	const big = int64(253402300799999990) // far above 2^53: a float comparison cannot tell these apart
	_ = u.Handle(ctx, []consume.Tick{tk(sym, big, 1, 1)})
	_ = u.Handle(ctx, []consume.Tick{tk(sym, big+1, 1, 2)})
	_ = u.Handle(ctx, []consume.Tick{tk(sym, big-1, 1, 3)})
	if m := get(t, cl, sym); m["tsUs"] != fmt.Sprint(big+1) || m["price"] != "0.00000002" {
		t.Fatalf("got %v", m)
	}
}

func TestEightGoroutinesShuffledEndWithTheTrueNewest(t *testing.T) {
	u, cl, sym := newUpdater(t)
	ctx := context.Background()
	for round := 0; round < 50; round++ {
		s := fmt.Sprintf("%s%d", sym, round)
		ticks := make([]consume.Tick, 400)
		for i := range ticks {
			ticks[i] = tk(s, int64(1000+i/4), int64(i%4+1), int64(i+1)) // ties on tsUs, seq 1..4
		}
		rand.Shuffle(len(ticks), func(i, j int) { ticks[i], ticks[j] = ticks[j], ticks[i] })
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				part := ticks[g*50 : (g+1)*50]
				for i := 0; i < len(part); i += 5 { // several small batches per goroutine
					if err := u.Handle(ctx, part[i:i+5]); err != nil {
						t.Error(err)
						return
					}
				}
			}()
		}
		wg.Wait()
		m := get(t, cl, s)
		if m["tsUs"] != "1099" || m["seq"] != "4" || m["price"] != FormatPrice(400) {
			t.Fatalf("round %d: got %v", round, m)
		}
	}
}

func TestInterleavedSymbolsStayIndependent(t *testing.T) {
	u, cl, sym := newUpdater(t)
	ctx := context.Background()
	a, b := sym+"A", sym+"B"
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 1; i <= 100; i++ {
				_ = u.Handle(ctx, []consume.Tick{tk(a, int64(i*(g+1)), 1, int64(i)), tk(b, int64(1000-i*(g+1)), 1, int64(i))})
			}
		}()
	}
	wg.Wait()
	if m := get(t, cl, a); m["tsUs"] != "400" {
		t.Fatalf("a: %v", m)
	}
	if m := get(t, cl, b); m["tsUs"] != "999" {
		t.Fatalf("b: %v", m)
	}
}

func TestHandleReturnsAnErrorWhenValkeyIsDown(t *testing.T) {
	cl := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialTimeout: 200 * time.Millisecond})
	defer func() { _ = cl.Close() }()
	if err := New(Config{Client: cl}).Handle(context.Background(), []consume.Tick{tk("AAA", 1, 1, 1)}); err == nil {
		t.Fatal("expected an error: the harness must not commit a batch that was not stored")
	}
}
