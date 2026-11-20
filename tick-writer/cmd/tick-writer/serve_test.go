package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRunRefusesToConsumeWithoutADatabase(t *testing.T) {
	code, _, msg := runWith(nil, "run")
	if code != 2 || !strings.Contains(msg, "TICKS_DB_URL") {
		t.Fatalf("code %d %q", code, msg)
	}
}

func TestHealthcheckExitCodeIsTheAnswer(t *testing.T) {
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			t.Errorf("asked %s", r.URL.Path)
		}
		w.WriteHeader(status)
	}))
	defer srv.Close()
	env := map[string]string{"METRICS_LISTEN_ADDR": strings.TrimPrefix(srv.URL, "http://")}
	if code, _, msg := runWith(env, "healthcheck"); code != 0 {
		t.Fatalf("healthy: code %d %q", code, msg)
	}
	status = http.StatusServiceUnavailable
	if code, _, _ := runWith(env, "healthcheck"); code != 1 {
		t.Fatalf("503: code %d", code)
	}
	if code, _, _ := runWith(map[string]string{"METRICS_LISTEN_ADDR": "127.0.0.1:1"}, "healthcheck"); code != 1 {
		t.Fatalf("nothing listening: code %d", code)
	}
}

func TestBadBatchSizeIsRefused(t *testing.T) {
	// Handlers are required first, so this checks the config path through runService directly.
	var errOut strings.Builder
	code := runService(t.Context(), func(k string) string {
		if k == "TICKS_BATCH_SIZE" {
			return "0"
		}
		return ""
	}, registeredHandlersForTest(), &errOut)
	if code != 2 || !strings.Contains(errOut.String(), "TICKS_BATCH_SIZE") {
		t.Fatalf("code %d %q", code, errOut.String())
	}
}

func TestLoadServiceConfigDefaultsAndErrors(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	sc, err := loadServiceConfig(env(map[string]string{"TICKS_DB_URL": "postgres://x"}), false)
	if err != nil {
		t.Fatal(err)
	}
	if sc.consumer.MaxBatch != 5000 || sc.consumer.Linger.String() != "200ms" || sc.consumer.Group != "tick-writer" ||
		sc.consumer.Topic != "ticks" || sc.metricsAddr != "127.0.0.1:9102" || sc.consumer.Brokers[0] != "localhost:29092" {
		t.Fatalf("%+v", sc)
	}
	for name, m := range map[string]map[string]string{
		"no database":        {},
		"zero batch":         {"TICKS_DB_URL": "x", "TICKS_BATCH_SIZE": "0"},
		"batch not a number": {"TICKS_DB_URL": "x", "TICKS_BATCH_SIZE": "many"},
		"bad linger":         {"TICKS_DB_URL": "x", "TICKS_FLUSH_INTERVAL": "soon"},
		"negative linger":    {"TICKS_DB_URL": "x", "TICKS_FLUSH_INTERVAL": "-1s"},
	} {
		if _, err := loadServiceConfig(env(m), false); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	if _, err := loadServiceConfig(env(nil), true); err != nil {
		t.Fatalf("an extra handler stands in for the database: %v", err)
	}
}
