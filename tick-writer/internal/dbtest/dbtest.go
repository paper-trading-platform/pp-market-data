// Package dbtest starts a throwaway TimescaleDB for tests: a container of the dev stack's image,
// started with the Docker CLI, one container per test binary and one fresh database per test. The
// credentials are made up at run time. It is used only by tests.
package dbtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"net/url"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// Image is the dev stack's TimescaleDB (deploy/compose/docker-compose.yml).
const Image = "timescale/timescaledb:2.17.2-pg17"

// Server is one running container.
type Server struct {
	container  string
	hostPort   string
	superPass  string
	ownerPass  string
	readerPass string
	counter    atomic.Int64
}

func secret() string {
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// Start runs the container and waits until it accepts connections.
func Start() (*Server, error) {
	s := &Server{superPass: secret(), ownerPass: secret(), readerPass: secret()}
	name := "tickwriter-test-" + secret()[:8]
	out, err := exec.CommandContext(context.Background(), "docker", "run", "-d", "--rm", "--name", name, "--label", "tickwriter-test=1",
		"-e", "POSTGRES_PASSWORD="+s.superPass, "-p", "127.0.0.1::5432", Image,
		"postgres", "-c", "shared_preload_libraries=timescaledb").CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("docker run: %w: %s", err, out)
	}
	s.container = name
	var line string
	for i := 0; i < 50 && line == ""; i++ { // the port mapping shows up a moment after the start
		port, _ := exec.CommandContext(context.Background(), "docker", "port", name, "5432/tcp").Output()
		line = strings.TrimSpace(strings.SplitN(string(port), "\n", 2)[0])
		if line == "" {
			time.Sleep(200 * time.Millisecond)
		}
	}
	_, p, err := net.SplitHostPort(line)
	if err != nil {
		s.Stop()
		return nil, fmt.Errorf("docker port %q: %w", line, err)
	}
	s.hostPort = "127.0.0.1:" + p

	deadline := time.Now().Add(90 * time.Second)
	for { // only the final server listens on TCP, so a successful query means it is ready
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		conn, err := pgx.Connect(ctx, s.url("postgres", s.superPass, "postgres"))
		if err == nil {
			_, err = conn.Exec(ctx, "SELECT 1")
			_ = conn.Close(ctx)
		}
		cancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			s.Stop()
			return nil, fmt.Errorf("the database did not become ready: %w", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, s.url("postgres", s.superPass, "postgres"))
	if err != nil {
		s.Stop()
		return nil, err
	}
	defer func() { _ = conn.Close(ctx) }()
	for _, stmt := range []string{ // the roles of deploy/compose/init/timescale.sh
		fmt.Sprintf("CREATE ROLE tickwriter LOGIN PASSWORD '%s'", s.ownerPass),
		fmt.Sprintf("CREATE ROLE marketdata_reader LOGIN PASSWORD '%s'", s.readerPass),
	} {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			s.Stop()
			return nil, err
		}
	}
	return s, nil
}

// Stop removes the container.
func (s *Server) Stop() {
	_ = exec.CommandContext(context.Background(), "docker", "rm", "-f", s.container).Run()
}

func (s *Server) url(user, pass, db string) string {
	u := url.URL{Scheme: "postgres", User: url.UserPassword(user, pass), Host: s.hostPort, Path: "/" + db}
	return u.String()
}

// DB is one fresh database, set up like the dev stack's `ticks` database: owned by the tickwriter
// role, with the timescaledb extension created by a superuser.
type DB struct {
	OwnerURL  string
	ReaderURL string
}

// NewDB creates a fresh database for the test.
func (s *Server) NewDB(t testing.TB) *DB {
	t.Helper()
	ctx := context.Background()
	name := fmt.Sprintf("ticks_%d", s.counter.Add(1))
	admin, err := pgx.Connect(ctx, s.url("postgres", s.superPass, "postgres"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = admin.Close(ctx) }()
	for _, stmt := range []string{
		"CREATE DATABASE " + name + " OWNER tickwriter",
		"GRANT CONNECT ON DATABASE " + name + " TO marketdata_reader",
	} {
		if _, err := admin.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	super, err := pgx.Connect(ctx, s.url("postgres", s.superPass, name))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = super.Close(ctx) }()
	if _, err := super.Exec(ctx, "CREATE EXTENSION IF NOT EXISTS timescaledb"); err != nil {
		t.Fatal(err)
	}
	return &DB{OwnerURL: s.url("tickwriter", s.ownerPass, name), ReaderURL: s.url("marketdata_reader", s.readerPass, name)}
}
