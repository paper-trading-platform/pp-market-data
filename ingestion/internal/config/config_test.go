package config

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func env(kv map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := kv[k]; return v, ok }
}

func clearKafka(t *testing.T) {
	t.Helper()
	for _, k := range []string{"KAFKA_BROKERS", "KAFKA_TOPIC_TICKS", "PRODUCER_QUEUE_SIZE", "PRODUCER_DELIVERY_TIMEOUT"} {
		t.Setenv(k, "")
	}
}

func TestDefaultsWithAFolderOfDatasets(t *testing.T) {
	clearKafka(t)
	c, err := fromLookup(env(map[string]string{"DATASETS_DIR": "/datasets"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.MetricsAddr != "0.0.0.0:9101" {
		t.Fatalf("metrics addr %q", c.MetricsAddr)
	}
	if c.ListenAddr != "127.0.0.1:8081" || c.DatasetsDir != "/datasets" || c.S3 != nil || c.AutostartDataset != "" || c.AutostartSpeed != 1 || c.DLQTopic != "ticks.dlq" {
		t.Fatalf("%+v", c)
	}
	if c.Kafka.Topic != "ticks" || len(c.Kafka.Brokers) != 1 {
		t.Fatalf("kafka %+v", c.Kafka)
	}
}

func TestAnS3BucketAndAutostart(t *testing.T) {
	clearKafka(t)
	c, err := fromLookup(env(map[string]string{
		"DATASETS_S3_BUCKET": "ticks", "DATASETS_S3_ENDPOINT": "seaweedfs:8333", "DATASETS_S3_PREFIX": "datasets",
		"S3_ACCESS_KEY": "ak-1234", "S3_SECRET_KEY": "very-secret", "DATASETS_S3_USE_SSL": "false",
		"REPLAY_AUTOSTART_DATASET": "binance-2025-11-2026-10", "REPLAY_AUTOSTART_SPEED": "20",
		"CONTROL_LISTEN_ADDR": "0.0.0.0:8081", "KAFKA_TOPIC_DLQ": "dlq-test",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.S3 == nil || c.S3.Bucket != "ticks" || c.S3.Endpoint != "seaweedfs:8333" || c.S3.Prefix != "datasets" || c.AutostartSpeed != 20 ||
		c.AutostartDataset != "binance-2025-11-2026-10" || c.ListenAddr != "0.0.0.0:8081" || c.DLQTopic != "dlq-test" {
		t.Fatalf("%+v", c)
	}
}

func TestEveryProblemIsReportedAtOnce(t *testing.T) {
	clearKafka(t)
	t.Setenv("PRODUCER_QUEUE_SIZE", "zero")
	_, err := fromLookup(env(map[string]string{
		"CONTROL_LISTEN_ADDR": "nope", "DATASETS_DIR": "/d", "DATASETS_S3_BUCKET": "b",
		"REPLAY_AUTOSTART_DATASET": "Bad_Name", "REPLAY_AUTOSTART_SPEED": "101",
	}))
	if err == nil {
		t.Fatal("accepted")
	}
	for _, want := range []string{"CONTROL_LISTEN_ADDR", "only one of DATASETS_DIR", "REPLAY_AUTOSTART_DATASET", "REPLAY_AUTOSTART_SPEED", "PRODUCER_QUEUE_SIZE"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the message does not mention %s:\n%v", want, err)
		}
	}
}

func TestNoDatasetsAndIncompleteS3AreRefused(t *testing.T) {
	clearKafka(t)
	if _, err := fromLookup(env(nil)); err == nil || !strings.Contains(err.Error(), "DATASETS_DIR") {
		t.Fatalf("got %v", err)
	}
	_, err := fromLookup(env(map[string]string{"DATASETS_S3_BUCKET": "b"}))
	if err == nil || !strings.Contains(err.Error(), "DATASETS_S3_ENDPOINT") || !strings.Contains(err.Error(), "S3_ACCESS_KEY") {
		t.Fatalf("got %v", err)
	}
	if _, err := fromLookup(env(map[string]string{"DATASETS_S3_BUCKET": "b", "DATASETS_S3_ENDPOINT": "e:1", "S3_ACCESS_KEY": "a", "S3_SECRET_KEY": "s", "DATASETS_S3_USE_SSL": "maybe"})); err == nil {
		t.Fatal("a bad boolean accepted")
	}
}

func TestSpeedBoundariesAndNumbers(t *testing.T) {
	clearKafka(t)
	for v, ok := range map[string]bool{"1": true, "100": true, "0": false, "101": false, "-5": false, "2.5": false, "fast": false} {
		_, err := fromLookup(env(map[string]string{"DATASETS_DIR": "/d", "REPLAY_AUTOSTART_SPEED": v}))
		if (err == nil) != ok {
			t.Errorf("speed %q: err %v, want ok=%v", v, err, ok)
		}
	}
}

func TestTheSecretIsNeverLogged(t *testing.T) {
	clearKafka(t)
	c, err := fromLookup(env(map[string]string{"DATASETS_S3_BUCKET": "b", "DATASETS_S3_ENDPOINT": "e:1", "S3_ACCESS_KEY": "AKIAEXAMPLE", "S3_SECRET_KEY": "s3cr3t-value"}))
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("config", "config", c)
	out := buf.String()
	if strings.Contains(out, "s3cr3t-value") || strings.Contains(out, "AKIAEXAMPLE") {
		t.Fatalf("a secret reached the log: %s", out)
	}
	if !strings.Contains(out, "listenAddr") || !strings.Contains(out, "redacted") {
		t.Fatalf("the log line is missing its content: %s", out)
	}
}

func TestFromEnvReadsTheProcessEnvironment(t *testing.T) {
	clearKafka(t)
	t.Setenv("DATASETS_DIR", "/from-env")
	t.Setenv("DATASETS_S3_BUCKET", "")
	c, err := FromEnv()
	if err != nil || c.DatasetsDir != "/from-env" {
		t.Fatalf("%+v %v", c, err)
	}
}

func TestMetricsAddressIsCheckedAndMustDifferFromTheControlAddress(t *testing.T) {
	clearKafka(t)
	c, err := fromLookup(env(map[string]string{"DATASETS_DIR": "/d", "METRICS_LISTEN_ADDR": "127.0.0.1:9999"}))
	if err != nil || c.MetricsAddr != "127.0.0.1:9999" {
		t.Fatalf("%+v %v", c, err)
	}
	if _, err := fromLookup(env(map[string]string{"DATASETS_DIR": "/d", "METRICS_LISTEN_ADDR": "9101"})); err == nil {
		t.Fatal("a port without a host accepted")
	}
	_, err = fromLookup(env(map[string]string{"DATASETS_DIR": "/d", "METRICS_LISTEN_ADDR": "127.0.0.1:8081"}))
	if err == nil || !strings.Contains(err.Error(), "must differ") {
		t.Fatalf("got %v", err)
	}
}

func TestTheKeySetSettingsHaveTheDefaultsOfMarketDataAPI(t *testing.T) {
	clearKafka(t)
	c, err := fromLookup(env(map[string]string{"DATASETS_DIR": "/d"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.AuthJWKSURL != "http://auth:8080/.well-known/jwks.json" || c.AuthJWKSCache != 300*time.Second || c.AuthJWKSMinRefresh != 30*time.Second {
		t.Fatalf("%q %v %v", c.AuthJWKSURL, c.AuthJWKSCache, c.AuthJWKSMinRefresh)
	}
	c, err = fromLookup(env(map[string]string{"DATASETS_DIR": "/d", "AUTH_JWKS_URL": "https://auth.example/keys", "AUTH_JWKS_CACHE_SECONDS": "60", "AUTH_JWKS_MIN_REFRESH_SECONDS": "5"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.AuthJWKSURL != "https://auth.example/keys" || c.AuthJWKSCache != time.Minute || c.AuthJWKSMinRefresh != 5*time.Second {
		t.Fatalf("%q %v %v", c.AuthJWKSURL, c.AuthJWKSCache, c.AuthJWKSMinRefresh)
	}
}

func TestBadKeySetSettingsRefuseToStart(t *testing.T) {
	clearKafka(t)
	for name, kv := range map[string]map[string]string{
		"not a URL":         {"AUTH_JWKS_URL": "auth:8080/keys"},
		"not http":          {"AUTH_JWKS_URL": "file:///etc/passwd"},
		"cache zero":        {"AUTH_JWKS_CACHE_SECONDS": "0"},
		"cache negative":    {"AUTH_JWKS_CACHE_SECONDS": "-1"},
		"cache not a whole": {"AUTH_JWKS_CACHE_SECONDS": "1.5"},
		"refresh zero":      {"AUTH_JWKS_MIN_REFRESH_SECONDS": "0"},
		"refresh text":      {"AUTH_JWKS_MIN_REFRESH_SECONDS": "soon"},
	} {
		kv["DATASETS_DIR"] = "/d"
		if _, err := fromLookup(env(kv)); err == nil || !strings.Contains(err.Error(), "AUTH_JWKS") {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestLoadMultiplierIsOffByDefaultAndTakesWholeNumbersFrom1To1000(t *testing.T) {
	clearKafka(t)
	c, err := fromLookup(env(map[string]string{"DATASETS_DIR": "/d"}))
	if err != nil || c.LoadMultiplier != 1 {
		t.Fatalf("default: %+v %v", c, err)
	}
	for v, want := range map[string]int{"1": 1, "2": 2, "100": 100, "1000": 1000} {
		c, err := fromLookup(env(map[string]string{"DATASETS_DIR": "/d", "LOAD_MULTIPLIER": v}))
		if err != nil || c.LoadMultiplier != want {
			t.Errorf("LOAD_MULTIPLIER %q: got %d, %v; want %d", v, c.LoadMultiplier, err, want)
		}
	}
}

func TestLoadMultiplierIgnoresSurroundingSpaces(t *testing.T) {
	clearKafka(t)
	c, err := fromLookup(env(map[string]string{"DATASETS_DIR": "/d", "LOAD_MULTIPLIER": " 50 "}))
	if err != nil || c.LoadMultiplier != 50 {
		t.Fatalf("%d, %v", c.LoadMultiplier, err)
	}
}

func TestEachBadLoadMultiplierRefusesToStartAndSaysWhy(t *testing.T) {
	clearKafka(t)
	for _, v := range []string{"0", "-1", "-1000", "1001", "100000", "abc", "2.5", "1e3", "0x10", "one", "+5"} {
		_, err := fromLookup(env(map[string]string{"DATASETS_DIR": "/d", "LOAD_MULTIPLIER": v}))
		if err == nil || !strings.Contains(err.Error(), "LOAD_MULTIPLIER") || !strings.Contains(err.Error(), "1 to 1000") {
			t.Errorf("LOAD_MULTIPLIER %q: err = %v", v, err)
		}
	}
}

func TestTheLoadMultiplierIsInTheLoggedConfig(t *testing.T) {
	clearKafka(t)
	c, err := fromLookup(env(map[string]string{"DATASETS_DIR": "/d", "LOAD_MULTIPLIER": "7"}))
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("config", "config", c)
	if !strings.Contains(buf.String(), `"loadMultiplier":7`) {
		t.Fatalf("%s", buf.String())
	}
}
