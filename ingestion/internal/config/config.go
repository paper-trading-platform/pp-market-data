// Package config reads the service's configuration from the environment, once, at start, and
// refuses to start on anything wrong (all the problems at once, not one at a time).
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/publish"
)

var datasetIDRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,63}$`)

// S3 is where the datasets are when they are not in a folder.
type S3 struct {
	Endpoint  string
	Bucket    string
	Prefix    string
	AccessKey string
	SecretKey string // never logged: see LogValue
	UseSSL    bool
}

// Config of the ingestion service.
type Config struct {
	ListenAddr       string // CONTROL_LISTEN_ADDR, default 127.0.0.1:8081
	MetricsAddr      string // METRICS_LISTEN_ADDR, default 0.0.0.0:9101: /healthz and /metrics
	DatasetsDir      string // DATASETS_DIR: datasets are folders in here
	S3               *S3    // DATASETS_S3_*: or in this bucket (exactly one of the two)
	AutostartDataset string // REPLAY_AUTOSTART_DATASET: replay this dataset at boot
	AutostartSpeed   int    // REPLAY_AUTOSTART_SPEED, default 1
	Kafka            publish.Config
	DLQTopic         string // KAFKA_TOPIC_DLQ, default ticks.dlq
}

// FromEnv reads the configuration from the process environment.
func FromEnv() (Config, error) { return fromLookup(os.LookupEnv) }

func fromLookup(lookup func(string) (string, bool)) (Config, error) {
	get := func(k string) string { v, _ := lookup(k); return strings.TrimSpace(v) }
	var problems []string
	bad := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }

	c := Config{ListenAddr: "127.0.0.1:8081", MetricsAddr: "0.0.0.0:9101", AutostartSpeed: 1, DLQTopic: "ticks.dlq"}
	if v := get("CONTROL_LISTEN_ADDR"); v != "" {
		c.ListenAddr = v
	}
	if !strings.Contains(c.ListenAddr, ":") {
		bad("CONTROL_LISTEN_ADDR must be host:port, got %q", c.ListenAddr)
	}

	if v := get("METRICS_LISTEN_ADDR"); v != "" {
		c.MetricsAddr = v
	}
	if !strings.Contains(c.MetricsAddr, ":") {
		bad("METRICS_LISTEN_ADDR must be host:port, got %q", c.MetricsAddr)
	}
	if c.MetricsAddr == c.ListenAddr {
		bad("METRICS_LISTEN_ADDR and CONTROL_LISTEN_ADDR must differ, both are %q", c.ListenAddr)
	}

	c.DatasetsDir = get("DATASETS_DIR")
	bucket := get("DATASETS_S3_BUCKET")
	switch {
	case c.DatasetsDir == "" && bucket == "":
		bad("set DATASETS_DIR (a folder of datasets) or DATASETS_S3_BUCKET (and DATASETS_S3_ENDPOINT)")
	case c.DatasetsDir != "" && bucket != "":
		bad("set only one of DATASETS_DIR and DATASETS_S3_BUCKET")
	case bucket != "":
		s3 := &S3{Endpoint: get("DATASETS_S3_ENDPOINT"), Bucket: bucket, Prefix: get("DATASETS_S3_PREFIX"),
			AccessKey: get("S3_ACCESS_KEY"), SecretKey: get("S3_SECRET_KEY")}
		if s3.Endpoint == "" {
			bad("DATASETS_S3_ENDPOINT is required with DATASETS_S3_BUCKET")
		}
		if s3.AccessKey == "" || s3.SecretKey == "" {
			bad("S3_ACCESS_KEY and S3_SECRET_KEY are required with DATASETS_S3_BUCKET")
		}
		if v := get("DATASETS_S3_USE_SSL"); v != "" {
			b, err := strconv.ParseBool(v)
			if err != nil {
				bad("DATASETS_S3_USE_SSL must be true or false, got %q", v)
			}
			s3.UseSSL = b
		}
		c.S3 = s3
	}

	c.AutostartDataset = get("REPLAY_AUTOSTART_DATASET")
	if c.AutostartDataset != "" && !datasetIDRe.MatchString(c.AutostartDataset) {
		bad("REPLAY_AUTOSTART_DATASET must match %s, got %q", datasetIDRe, c.AutostartDataset)
	}
	if v := get("REPLAY_AUTOSTART_SPEED"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 100 {
			bad("REPLAY_AUTOSTART_SPEED must be a whole number from 1 to 100, got %q", v)
		} else {
			c.AutostartSpeed = n
		}
	}
	if v := get("KAFKA_TOPIC_DLQ"); v != "" {
		c.DLQTopic = v
	}

	k, err := publish.ConfigFromEnv()
	if err != nil {
		problems = append(problems, err.Error())
	}
	c.Kafka = k

	if len(problems) > 0 {
		return Config{}, errors.New("invalid configuration:\n  - " + strings.Join(problems, "\n  - "))
	}
	return c, nil
}

// LogValue lets a Config be logged without its secret.
func (c Config) LogValue() slog.Value {
	attrs := []slog.Attr{
		slog.String("listenAddr", c.ListenAddr),
		slog.String("metricsAddr", c.MetricsAddr),
		slog.String("datasetsDir", c.DatasetsDir),
		slog.String("autostartDataset", c.AutostartDataset),
		slog.Int("autostartSpeed", c.AutostartSpeed),
		slog.Any("kafkaBrokers", c.Kafka.Brokers),
		slog.String("kafkaTopic", c.Kafka.Topic),
		slog.String("dlqTopic", c.DLQTopic),
	}
	if c.S3 != nil {
		attrs = append(attrs, slog.Group("s3", slog.String("endpoint", c.S3.Endpoint), slog.String("bucket", c.S3.Bucket),
			slog.String("prefix", c.S3.Prefix), slog.Bool("useSSL", c.S3.UseSSL), slog.String("accessKey", redact(c.S3.AccessKey)), slog.String("secretKey", "[redacted]")))
	}
	return slog.GroupValue(attrs...)
}

func redact(s string) string {
	if len(s) <= 4 {
		return "[redacted]"
	}
	return s[:2] + "…[redacted]"
}
