package auth_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/auth"
	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/auth/authtest"
)

const permission = "replay:control"

// rig is a protected handler in front of a key set server, with a clock the test moves.
type rig struct {
	clock   *authtest.Clock
	signer  *authtest.Signer
	keys    *authtest.KeySetServer
	handler http.Handler
	logs    *syncBuffer
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}
func (b *syncBuffer) String() string { b.mu.Lock(); defer b.mu.Unlock(); return b.buf.String() }

func newRig(t *testing.T, extra ...*authtest.Signer) *rig {
	t.Helper()
	r := &rig{clock: authtest.NewClock(), signer: authtest.NewSigner(t, "k1", 2048), logs: &syncBuffer{}}
	r.keys = authtest.NewKeySetServer(t, append([]*authtest.Signer{r.signer}, extra...)...)
	log := slog.New(slog.NewJSONHandler(r.logs, nil))
	set := auth.NewKeySet(auth.KeySetConfig{URL: r.keys.KeysURL(), CacheTTL: 300 * time.Second, MinRefresh: 30 * time.Second,
		FetchTimeout: 200 * time.Millisecond, Clock: r.clock.Now, Log: log})
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") })
	r.handler = auth.Require(auth.NewVerifier(set, r.clock.Now), permission, log)(ok)
	return r
}

func (r *rig) call(authorization string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/status", nil)
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	w := httptest.NewRecorder()
	r.handler.ServeHTTP(w, req)
	return w
}

func (r *rig) now() time.Time { return r.clock.Now() }

func bearer(token string) string { return "Bearer " + token }

type problemBody struct {
	Type   string `json:"type"`
	Title  string `json:"title"`
	Status int    `json:"status"`
	Detail string `json:"detail"`
}

func mutate(c map[string]any, f func(map[string]any)) map[string]any {
	out := map[string]any{}
	for k, v := range c {
		out[k] = v
	}
	f(out)
	return out
}

// Check 2: the token table.
func TestTheTokenTable(t *testing.T) {
	r := newRig(t)
	other := authtest.NewSigner(t, "k1", 2048) // same kid, a key the set does not hold
	now := r.now()
	good := authtest.Claims(now, permission)
	pem := r.signer.PublicPEM()

	type tc struct {
		name   string
		header string
		want   int
	}
	cases := []tc{
		{"no header", "", 401},
		{"Basic credentials", "Basic dXNlcjpwYXNz", 401},
		{"Bearer with an empty token", "Bearer ", 401},
		{"Bearer with no token at all", "Bearer", 401},
		{"a malformed token", bearer("not.a.jwt"), 401},
		{"one segment", bearer("abc"), 401},
		{"alg none", bearer(authtest.None("k1", good)), 401},
		{"HS256 signed with the public key as the secret", bearer(authtest.HS256(pem, "k1", good)), 401},
		{"RS512 with the real key (a good signature, the wrong algorithm)", bearer(r.signer.TokenAlg("RS512", good)), 401},
		{"RS384 with the real key", bearer(r.signer.TokenAlg("RS384", good)), 401},
		{"PS256 with the real key", bearer(r.signer.TokenAlg("PS256", good)), 401},
		{"a wrong signature", bearer(other.Token(good)), 401},
		{"an unknown kid", bearer(authtest.NewSigner(t, "nope", 2048).Token(good)), 401},
		{"no kid", bearer(r.signer.TokenWithHeader(map[string]any{"alg": "RS256", "typ": "JWT"}, good)), 401},
		{"expired beyond the skew", bearer(r.signer.Token(mutate(good, func(c map[string]any) { c["exp"] = now.Add(-31 * time.Second).Unix() }))), 401},
		{"nbf in the future beyond the skew", bearer(r.signer.Token(mutate(good, func(c map[string]any) { c["nbf"] = now.Add(31 * time.Second).Unix() }))), 401},
		{"iat in the future beyond the skew", bearer(r.signer.Token(mutate(good, func(c map[string]any) { c["iat"] = now.Add(31 * time.Second).Unix() }))), 401},
		{"wrong issuer", bearer(r.signer.Token(mutate(good, func(c map[string]any) { c["iss"] = "someone-else" }))), 401},
		{"wrong audience", bearer(r.signer.Token(mutate(good, func(c map[string]any) { c["aud"] = "other" }))), 401},
		{"no exp", bearer(r.signer.Token(mutate(good, func(c map[string]any) { delete(c, "exp") }))), 401},
		{"an empty sub", bearer(r.signer.Token(mutate(good, func(c map[string]any) { c["sub"] = "" }))), 401},
		{"no sub", bearer(r.signer.Token(mutate(good, func(c map[string]any) { delete(c, "sub") }))), 401},
		{"a sub that is not a UUID", bearer(r.signer.Token(mutate(good, func(c map[string]any) { c["sub"] = "admin" }))), 401},
		{"the nil UUID as sub", bearer(r.signer.Token(mutate(good, func(c map[string]any) { c["sub"] = "00000000-0000-0000-0000-000000000000" }))), 401},
		{"a token with a space in it", "Bearer a b", 401},
		{"perms as a string, not a list", bearer(r.signer.Token(mutate(good, func(c map[string]any) { c["perms"] = "replay:control" }))), 401},
		{"perms holding a non-string", bearer(r.signer.Token(mutate(good, func(c map[string]any) { c["perms"] = []any{"replay:control", 7} }))), 401},
		{"aud a list without pptrade", bearer(r.signer.Token(mutate(good, func(c map[string]any) { c["aud"] = []any{"other", "more"} }))), 401},
		{"no iss", bearer(r.signer.Token(mutate(good, func(c map[string]any) { delete(c, "iss") }))), 401},
		{"no aud", bearer(r.signer.Token(mutate(good, func(c map[string]any) { delete(c, "aud") }))), 401},

		{"perms is empty", bearer(r.signer.Token(authtest.Claims(now))), 403},
		{"perms has orders:write", bearer(r.signer.Token(authtest.Claims(now, "orders:write"))), 403},
		{"perms has replay:controls", bearer(r.signer.Token(authtest.Claims(now, "replay:controls"))), 403},
		{"perms has REPLAY:CONTROL", bearer(r.signer.Token(authtest.Claims(now, "REPLAY:CONTROL"))), 403},
		{"perms has a role name", bearer(r.signer.Token(authtest.Claims(now, "admin"))), 403},
		{"no perms claim", bearer(r.signer.Token(mutate(good, func(c map[string]any) { delete(c, "perms") }))), 403},

		{"a token with replay:control", bearer(r.signer.Token(good)), 200},
		{"the scheme in any case", "bEaReR " + r.signer.Token(good), 200},
		{"replay:control among others", bearer(r.signer.Token(authtest.Claims(now, "orders:write", permission, "orders:read"))), 200},
		{"expired but inside the skew", bearer(r.signer.Token(mutate(good, func(c map[string]any) { c["exp"] = now.Add(-29 * time.Second).Unix() }))), 200},
		{"nbf in the future but inside the skew", bearer(r.signer.Token(mutate(good, func(c map[string]any) { c["nbf"] = now.Add(29 * time.Second).Unix() }))), 200},
		{"no nbf and no iat", bearer(r.signer.Token(mutate(good, func(c map[string]any) { delete(c, "nbf"); delete(c, "iat") }))), 200},
		{"aud as a list holding pptrade", bearer(r.signer.Token(mutate(good, func(c map[string]any) { c["aud"] = []string{"pptrade"} }))), 200},
	}
	var first []byte
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w := r.call(c.header)
			if w.Code != c.want {
				t.Fatalf("status %d, want %d: %s", w.Code, c.want, w.Body)
			}
			switch c.want {
			case 401:
				if got := w.Header().Get("WWW-Authenticate"); got != "Bearer" {
					t.Errorf("WWW-Authenticate = %q", got)
				}
				assertProblem(t, w, "urn:pptrade:problem:unauthorized", 401)
				// the same body whatever was wrong: it must not say why
				if first == nil {
					first = bytes.Clone(w.Body.Bytes())
				} else if !bytes.Equal(first, w.Body.Bytes()) {
					t.Errorf("a 401 body differs from the first one:\n%s\n%s", w.Body, first)
				}
			case 403:
				if w.Header().Get("WWW-Authenticate") != "" {
					t.Errorf("a 403 must not challenge: %q", w.Header().Get("WWW-Authenticate"))
				}
				assertProblem(t, w, "urn:pptrade:problem:forbidden", 403)
			case 200:
				if w.Body.String() != "ok" {
					t.Errorf("the handler did not run: %q", w.Body)
				}
			}
		})
	}
}

func assertProblem(t *testing.T, w *httptest.ResponseRecorder, typ string, status int) {
	t.Helper()
	if ct := w.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Errorf("Content-Type = %q", ct)
	}
	var p problemBody
	if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil {
		t.Fatalf("body is not JSON: %v: %s", err, w.Body)
	}
	if p.Type != typ || p.Status != status || p.Title == "" {
		t.Errorf("problem = %+v, want type %s status %d", p, typ, status)
	}
}

// A second Authorization header is not an alternative: one header only.
func TestMoreThanOneAuthorizationHeaderIsRefused(t *testing.T) {
	r := newRig(t)
	tok := r.signer.Token(authtest.Claims(r.now(), permission))
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/status", nil)
	req.Header.Add("Authorization", bearer(tok))
	req.Header.Add("Authorization", bearer(tok))
	w := httptest.NewRecorder()
	r.handler.ServeHTTP(w, req)
	if w.Code != 401 {
		t.Fatalf("status %d", w.Code)
	}
}

// The token is never read from the query string.
func TestATokenInTheQueryStringIsNotAToken(t *testing.T) {
	r := newRig(t)
	tok := r.signer.Token(authtest.Claims(r.now(), permission))
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/status?access_token="+tok+"&token="+tok, nil)
	w := httptest.NewRecorder()
	r.handler.ServeHTTP(w, req)
	if w.Code != 401 {
		t.Fatalf("status %d", w.Code)
	}
}

// A token of a good length class only: a huge one is refused before it is parsed.
func TestAHugeTokenIsRefused(t *testing.T) {
	r := newRig(t)
	if w := r.call(bearer(strings.Repeat("a", 9000))); w.Code != 401 {
		t.Fatalf("status %d", w.Code)
	}
}

// A key under 2048 bits in the set is no key, even when it is the right kid and the signature is good.
func TestAWeakKeyInTheSetIsIgnored(t *testing.T) {
	weak := authtest.NewSigner(t, "weak", 1024)
	r := newRig(t, weak)
	now := r.now()
	if w := r.call(bearer(weak.Token(authtest.Claims(now, permission)))); w.Code != 401 {
		t.Fatalf("a token of a 1024-bit key: status %d", w.Code)
	}
	if w := r.call(bearer(r.signer.Token(authtest.Claims(now, permission)))); w.Code != 200 {
		t.Fatalf("the good key next to it must still work: status %d", w.Code)
	}
}

// Verify gives the claims of a valid token and one error for everything else.
func TestVerifyReturnsTheClaimsOfAValidToken(t *testing.T) {
	r := newRig(t)
	set := auth.NewKeySet(auth.KeySetConfig{URL: r.keys.KeysURL(), CacheTTL: time.Minute, MinRefresh: time.Second, FetchTimeout: time.Second, Clock: r.clock.Now})
	v := auth.NewVerifier(set, r.clock.Now)
	c, err := v.Verify(context.Background(), r.signer.Token(authtest.Claims(r.now(), "a:b", permission)))
	if err != nil {
		t.Fatal(err)
	}
	if c.Subject != "3f2b8c1e-5d4a-4e7b-9a10-6c2d8e4f1a77" || len(c.Permissions) != 2 || c.Permissions[1] != permission {
		t.Fatalf("claims = %+v", c)
	}
	if _, err := v.Verify(context.Background(), "junk"); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("err = %v", err)
	}
}

// Two good keys published under one kid (a rotation glitch): neither is trusted, so a token of either is refused.
func TestTwoKeysUnderOneKidAreBothDropped(t *testing.T) {
	twin := authtest.NewSigner(t, "k1", 2048) // same kid as the rig's signer, another key
	r := newRig(t, twin)
	now := r.now()
	for name, s := range map[string]*authtest.Signer{"first": r.signer, "second": twin} {
		if w := r.call(bearer(s.Token(authtest.Claims(now, permission)))); w.Code != 401 {
			t.Fatalf("a token of the %s k1 key: status %d, want 401", name, w.Code)
		}
	}
}

// The caller's X-Request-Id is echoed in a refusal only when it is short and plain.
func TestTheTraceIdOfARefusalIsBounded(t *testing.T) {
	r := newRig(t)
	for _, c := range []struct{ id, want string }{
		{"req-123_abc.9:x", "req-123_abc.9:x"},
		{strings.Repeat("a", 129), ""},
		{"<script>", ""},
		{"a b", ""},
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/status", nil)
		req.Header.Set("X-Request-Id", c.id)
		w := httptest.NewRecorder()
		r.handler.ServeHTTP(w, req)
		if w.Code != 401 {
			t.Fatalf("status %d", w.Code)
		}
		got := strings.Contains(w.Body.String(), `"traceId"`)
		if (c.want == "") == got || (c.want != "" && !strings.Contains(w.Body.String(), `"traceId":"`+c.want+`"`)) {
			t.Fatalf("X-Request-Id %.20q: body %s", c.id, w.Body.String())
		}
	}
}
