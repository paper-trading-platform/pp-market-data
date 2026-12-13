package control

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/auth"
	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/auth/authtest"
)

// The token check in front of the handler for every test of this package: one key made when the
// tests start (never committed), a key set server, an admin token and a trader token (E2.7).
var (
	testGuard   func(http.Handler) http.Handler
	adminToken  string
	traderToken string
	testSigner  *authtest.Signer
)

func TestMain(m *testing.M) {
	signer, err := authtest.GenerateSigner("test-key", 2048)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	testSigner = signer
	keys := authtest.StartKeySetServer(signer)
	set := auth.NewKeySet(auth.KeySetConfig{URL: keys.KeysURL(), CacheTTL: time.Hour, MinRefresh: 30 * time.Second, FetchTimeout: 5 * time.Second})
	testGuard = auth.Require(auth.NewVerifier(set, nil), "replay:control", nil)
	token := func(perms ...string) string {
		c := authtest.Claims(time.Now(), perms...)
		c["exp"] = time.Now().Add(24 * time.Hour).Unix()
		return signer.Token(c)
	}
	adminToken, traderToken = token("replay:control", "orders:write"), token("orders:write")
	code := m.Run()
	keys.Close()
	os.Exit(code)
}

type route struct{ method, path, body string }

// allRoutes are the six routes of the control API, each with a body that is good in the idle state
// or harmless in any.
var allRoutes = []route{
	{"GET", "/status", ""},
	{"POST", "/start", `{"datasetId":"sample","speed":5}`},
	{"POST", "/pause", ""},
	{"POST", "/resume", ""},
	{"POST", "/stop", ""},
	{"POST", "/speed", `{"speed":5}`},
}

// Check 3: every route refuses a call without a token and does nothing for it, refuses a token
// without the permission, and works with a good one.
func TestEveryRouteNeedsAValidTokenWithThePermission(t *testing.T) {
	for _, r := range allRoutes {
		t.Run(r.method+" "+r.path, func(t *testing.T) {
			c, f := newCtl(t, "sample")
			srv := httptest.NewServer(Handler(c, nil, testGuard))
			defer srv.Close()
			for _, h := range []struct {
				name, authorization string
				want                int
			}{
				{"no token", "", 401},
				{"a malformed token", "Bearer x.y.z", 401},
				{"a trader", "Bearer " + traderToken, 403},
			} {
				res, body := sendAs(t, h.authorization, r.method, srv.URL+r.path, r.body)
				if res.StatusCode != h.want {
					t.Fatalf("%s: status %d, want %d: %s", h.name, res.StatusCode, h.want, body)
				}
			}
			if st := c.Status(); st.State != Idle || f.started() != 0 {
				t.Fatalf("a refused call changed the replay: state %s, %d sessions started", st.State, f.started())
			}
			if res, body := sendAs(t, "Bearer "+adminToken, r.method, srv.URL+r.path, r.body); res.StatusCode == 401 || res.StatusCode == 403 {
				t.Fatalf("an admin token was refused: %d %s", res.StatusCode, body)
			}
		})
	}
}

// Check 4: the key set is down. Every call is a 401 (never a 500), and the replay that is running
// goes on, and the service answers again when the key set is back.
func TestTheReplayGoesOnWhileTheKeySetIsDown(t *testing.T) {
	for _, mode := range []string{"500", "hang"} {
		t.Run(mode, func(t *testing.T) {
			clock := authtest.NewClock()
			keys := authtest.NewKeySetServer(t, testSigner)
			set := auth.NewKeySet(auth.KeySetConfig{URL: keys.KeysURL(), CacheTTL: time.Minute, MinRefresh: 30 * time.Second,
				FetchTimeout: 200 * time.Millisecond, Clock: clock.Now})
			guard := auth.Require(auth.NewVerifier(set, clock.Now), "replay:control", nil)
			claims := authtest.Claims(clock.Now(), "replay:control")
			claims["exp"] = clock.Now().Add(24 * time.Hour).Unix() // good for the whole test, so a 401 is never about the token
			token := "Bearer " + testSigner.Token(claims)

			c, _ := newCtl(t, "sample")
			srv := httptest.NewServer(Handler(c, nil, guard))
			defer srv.Close()
			if mode == "500" {
				keys.Fail(true)
			} else {
				keys.Hang(true)
			}
			clock.Advance(time.Hour) // nothing cached
			// the replay is started by someone who was let in earlier, not over HTTP here
			if _, err := c.Start(context.Background(), "sample", 5); err != nil {
				t.Fatal(err)
			}
			for _, r := range allRoutes {
				res, body := sendAs(t, token, r.method, srv.URL+r.path, r.body)
				if res.StatusCode != http.StatusUnauthorized {
					t.Fatalf("%s %s: status %d, want 401: %s", r.method, r.path, res.StatusCode, body)
				}
				clock.Advance(31 * time.Second)
			}
			if st := c.Status(); st.State != Running {
				t.Fatalf("the replay is %s, want running", st.State)
			}
			keys.Fail(false)
			keys.Hang(false)
			if res, body := sendAs(t, token, "GET", srv.URL+"/status", ""); res.StatusCode != 200 {
				t.Fatalf("after the key set came back: %d %s", res.StatusCode, body)
			}
		})
	}
}

func (f *fakeFactory) started() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sessions)
}

// A missing guard is not "no check": it closes the API (a wiring mistake must not open it).
func TestANilGuardRefusesEveryCall(t *testing.T) {
	c, _ := newCtl(t, "sample")
	srv := httptest.NewServer(Handler(c, nil, nil))
	defer srv.Close()
	for _, r := range allRoutes {
		if res, body := send(t, r.method, srv.URL+r.path, r.body); res.StatusCode != 401 { // send carries a good admin token
			t.Fatalf("%s %s: %d %s", r.method, r.path, res.StatusCode, body)
		}
	}
	if c.Status().State != Idle {
		t.Fatal("a call got through")
	}
}
