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
