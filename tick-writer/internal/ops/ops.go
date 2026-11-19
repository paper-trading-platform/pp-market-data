// Package ops serves /healthz and /metrics.
package ops

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Handler serves /healthz (200 when ping succeeds, 503 otherwise; the answer is cached for ttl so
// a probe every few seconds does not become a Kafka request each time) and /metrics.
func Handler(reg *prometheus.Registry, ping func(context.Context) error, ttl time.Duration, now func() time.Time) http.Handler {
	var (
		mu      sync.Mutex
		checked time.Time
		healthy bool
	)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if checked.IsZero() || now().Sub(checked) >= ttl {
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			healthy = ping(ctx) == nil
			cancel()
			checked = now()
		}
		ok := healthy
		mu.Unlock()
		if !ok {
			http.Error(w, "kafka does not answer", http.StatusServiceUnavailable) // never the cause: it can name a host
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	return mux
}
