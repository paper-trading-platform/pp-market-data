package migrate_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// The tests run against a real TimescaleDB: a throwaway container started with the Docker CLI, of
// the image the dev stack uses (deploy/compose/docker-compose.yml). One container serves the whole
// package; each test gets its own database in it. `go test -short` skips them. The credentials
// are made up at run time and never leave the container.
const image = "timescale/timescaledb:2.17.2-pg17"

var (
	server    *testServer
	dbCounter atomic.Int64
)

type testServer struct {
	container    string
	hostPort     string
	superPass    string
	ownerPass    string
	readerPass   string
	superConnURL string
}

func TestMain(m *testing.M) {
	flag.Parse() // testing.Short needs the flags parsed
	code := func() int {
		if !testing.Short() {
			s, err := startServer()
			if err != nil {
				fmt.Fprintln(os.Stderr, "FAIL: cannot start the TimescaleDB test container (is Docker running?):", err)
				return 1
			}
			server = s
			defer s.stop()
		}
		return m.Run()
	}()
	os.Exit(code)
}

func randomSecret() string {
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func startServer() (*testServer, error) {
	s := &testServer{superPass: randomSecret(), ownerPass: randomSecret(), readerPass: randomSecret()}
	name := "tickwriter-test-" + randomSecret()[:8]
	out, err := exec.CommandContext(context.Background(), "docker", "run", "-d", "--rm", "--name", name, "--label", "tickwriter-test=1",
		"-e", "POSTGRES_PASSWORD="+s.superPass,
		"-p", "127.0.0.1::5432", image,
		"postgres", "-c", "shared_preload_libraries=timescaledb").CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("docker run: %w: %s", err, out)
	}
	s.container = name
	// The port mapping shows up a moment after the container starts.
	var line string
	for i := 0; i < 50 && line == ""; i++ {
		port, _ := exec.CommandContext(context.Background(), "docker", "port", name, "5432/tcp").Output()
		line = strings.TrimSpace(strings.SplitN(string(port), "\n", 2)[0])
		if line == "" {
			time.Sleep(200 * time.Millisecond)
		}
	}
	_, p, err := net.SplitHostPort(line)
	if err != nil {
		s.stop()
		return nil, fmt.Errorf("docker port %q: %w", line, err)
	}
	s.hostPort = "127.0.0.1:" + p
	s.superConnURL = s.url("postgres", s.superPass, "postgres")

	// The image starts a private server for its init step and then restarts; only the final server
	// listens on TCP, so a successful query means it is ready.
	deadline := time.Now().Add(90 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		conn, err := pgx.Connect(ctx, s.superConnURL)
		if err == nil {
			_, err = conn.Exec(ctx, "SELECT 1")
			_ = conn.Close(ctx)
		}
		cancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			s.stop()
			return nil, fmt.Errorf("the database did not become ready: %w", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, s.superConnURL)
	if err != nil {
		s.stop()
		return nil, err
	}
	defer func() { _ = conn.Close(ctx) }()
	// The roles of deploy/compose/init/timescale.sh.
	for _, stmt := range []string{
		fmt.Sprintf("CREATE ROLE tickwriter LOGIN PASSWORD '%s'", s.ownerPass),
		fmt.Sprintf("CREATE ROLE marketdata_reader LOGIN PASSWORD '%s'", s.readerPass),
	} {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			s.stop()
			return nil, err
		}
	}
	return s, nil
}

func (s *testServer) stop() {
	_ = exec.CommandContext(context.Background(), "docker", "rm", "-f", s.container).Run()
}

func (s *testServer) url(user, pass, db string) string {
	u := url.URL{Scheme: "postgres", User: url.UserPassword(user, pass), Host: s.hostPort, Path: "/" + db}
	return u.String()
}

// testDB is one fresh database, set up like the dev stack's `ticks` database: owned by the
// tickwriter role, with the timescaledb extension created by a superuser.
type testDB struct {
	t        *testing.T
	OwnerURL string
	Reader   string
	name     string
}

func newDB(t *testing.T) *testDB {
	t.Helper()
	if server == nil {
		t.Skip("short mode: the database tests need Docker")
	}
	ctx := context.Background()
	name := fmt.Sprintf("ticks_%d", dbCounter.Add(1))
	admin, err := pgx.Connect(ctx, server.superConnURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = admin.Close(ctx) }()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name+" OWNER tickwriter"); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "GRANT CONNECT ON DATABASE "+name+" TO marketdata_reader"); err != nil {
		t.Fatal(err)
	}
	super, err := pgx.Connect(ctx, server.url("postgres", server.superPass, name))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = super.Close(ctx) }()
	if _, err := super.Exec(ctx, "CREATE EXTENSION IF NOT EXISTS timescaledb"); err != nil {
		t.Fatal(err)
	}
	return &testDB{
		t:        t,
		name:     name,
		OwnerURL: server.url("tickwriter", server.ownerPass, name),
		Reader:   server.url("marketdata_reader", server.readerPass, name),
	}
}

// Conn opens a connection with the given URL and closes it when the test ends.
func (d *testDB) Conn(connURL string) *pgx.Conn {
	d.t.Helper()
	conn, err := pgx.Connect(context.Background(), connURL)
	if err != nil {
		d.t.Fatal(err)
	}
	d.t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// Owner opens a connection as the owner role, the one tick-writer runs as.
func (d *testDB) Owner() *pgx.Conn { return d.Conn(d.OwnerURL) }
