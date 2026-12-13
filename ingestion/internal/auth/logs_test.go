package auth_test

import (
	"strings"
	"testing"
	"time"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/auth/authtest"
)

// Check 6: what is logged for refused and accepted calls holds no token, no sub, no key, and the
// refused ones one line each with a reason class.
func TestNothingSecretIsLogged(t *testing.T) {
	r := newRig(t)
	now := r.now()
	tokens := map[string]string{
		"good":      r.signer.Token(authtest.Claims(now, permission)),
		"forbidden": r.signer.Token(authtest.Claims(now, "orders:write")),
		"bad":       authtest.NewSigner(t, "k1", 2048).Token(authtest.Claims(now, permission)),
	}
	r.call(bearer(tokens["good"]))
	if w := r.call(bearer(tokens["forbidden"])); w.Code != 403 {
		t.Fatal(w.Code)
	}
	if w := r.call(bearer(tokens["bad"])); w.Code != 401 {
		t.Fatal(w.Code)
	}
	r.call("")
	r.keys.Fail(true)
	r.clock.Advance(24 * time.Hour) // far past the cache: the next fetch fails and logs
	r.call(bearer(tokens["good"]))

	out := r.logs.String()
	secrets := []string{"3f2b8c1e-5d4a-4e7b-9a10-6c2d8e4f1a77", r.keys.KeysURL(), "127.0.0.1", "k1", "Bearer"}
	for _, tok := range tokens {
		secrets = append(secrets, tok, strings.Split(tok, ".")[1], strings.Split(tok, ".")[2])
	}
	secrets = append(secrets, r.signer.JWK()["n"].(string))
	for _, s := range secrets {
		if strings.Contains(out, s) {
			t.Errorf("the log holds %q:\n%s", s, out)
		}
	}
	// one line per refused call: forbidden, invalid, missing, and the invalid one made while the key set was down
	for class, n := range map[string]int{`"reason":"forbidden"`: 1, `"reason":"invalid"`: 2, `"reason":"missing"`: 1} {
		if got := strings.Count(out, class); got != n {
			t.Errorf("want %d lines with %s, got %d in:\n%s", n, class, got, out)
		}
	}
	// the reason of a failed fetch is one of the fixed sentences (no host, port or URL in it), so an operator can tell a 500 from a timeout
	if !strings.Contains(out, "could not be fetched") || !strings.Contains(out, `"error":"unexpected status"`) {
		t.Errorf("a failed fetch should log its fixed reason:\n%s", out)
	}
}
