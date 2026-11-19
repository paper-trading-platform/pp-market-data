package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func runWith(env map[string]string, args ...string) (int, string, string) {
	var out, errOut bytes.Buffer
	code := run(context.Background(), args, func(k string) string { return env[k] }, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestUsageAndMissingURL(t *testing.T) {
	if code, _, msg := runWith(nil); code != 2 || !strings.Contains(msg, "usage") {
		t.Fatalf("no arguments: code %d %q", code, msg)
	}
	if code, _, msg := runWith(nil, "serve"); code != 2 || !strings.Contains(msg, "usage") {
		t.Fatalf("unknown command: code %d %q", code, msg)
	}
	if code, _, msg := runWith(nil, "migrate"); code != 2 || !strings.Contains(msg, "TICKS_DB_URL") {
		t.Fatalf("no URL: code %d %q", code, msg)
	}
}

func TestAFailedMigrateNeverPrintsThePassword(t *testing.T) {
	env := map[string]string{"TICKS_DB_URL": "postgres://tickwriter:s3cr3t-pass@127.0.0.1:1/ticks"}
	code, out, msg := runWith(env, "migrate")
	if code != 1 {
		t.Fatalf("code %d; want 1", code)
	}
	if strings.Contains(out+msg, "s3cr3t-pass") {
		t.Fatalf("the password was printed: %q", out+msg)
	}
}
