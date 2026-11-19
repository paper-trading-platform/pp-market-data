package ops

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func get(t *testing.T, h http.Handler, path string) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, path, nil))
	return rec.Code, rec.Body.String()
}

func TestHealthzFollowsThePingAndCachesIt(t *testing.T) {
	now := time.Unix(1000, 0)
	var calls int
	var failure error
	h := Handler(prometheus.NewRegistry(), func(context.Context) error { calls++; return failure }, 5*time.Second, func() time.Time { return now })

	if code, _ := get(t, h, "/healthz"); code != 200 {
		t.Fatalf("code %d", code)
	}
	failure = errors.New("broker kafka-1.internal:9092 refused")
	if code, _ := get(t, h, "/healthz"); code != 200 || calls != 1 {
		t.Fatalf("within the ttl: code %d, %d pings; want the cached 200 and 1 ping", code, calls)
	}
	now = now.Add(6 * time.Second)
	code, body := get(t, h, "/healthz")
	if code != 503 || calls != 2 {
		t.Fatalf("after the ttl: code %d, %d pings", code, calls)
	}
	if strings.Contains(body, "kafka-1") {
		t.Fatalf("the cause leaked into the response: %q", body)
	}
}

func TestMetricsServesTheRegistry(t *testing.T) {
	reg := prometheus.NewRegistry()
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: "tickwriter_probe_total", Help: "x"})
	reg.MustRegister(c)
	c.Inc()
	h := Handler(reg, func(context.Context) error { return nil }, time.Second, time.Now)
	code, body := get(t, h, "/metrics")
	if code != 200 || !strings.Contains(body, "tickwriter_probe_total 1") {
		t.Fatalf("code %d body %q", code, body)
	}
}
