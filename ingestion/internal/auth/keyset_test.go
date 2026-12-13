package auth_test

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/paper-trading-platform/pp-market-data/ingestion/internal/auth/authtest"
)

func good(r *rig, s *authtest.Signer) string {
	return bearer(s.Token(authtest.Claims(r.now(), permission)))
}

// Check 4: the key set is down.
func TestWithoutAKeySetEveryTokenIsA401AndNeverA500(t *testing.T) {
	for _, mode := range []string{"500", "hang"} {
		t.Run(mode, func(t *testing.T) {
			r := newRig(t)
			if mode == "500" {
				r.keys.Fail(true)
			} else {
				r.keys.Hang(true)
			}
			for i := 0; i < 3; i++ {
				w := r.call(good(r, r.signer))
				if w.Code != 401 {
					t.Fatalf("call %d: status %d, want 401: %s", i, w.Code, w.Body)
				}
				r.clock.Advance(31 * time.Second)
			}
			// and it comes back by itself when the set does
			r.keys.Hang(false)
			r.keys.Fail(false)
			if w := r.call(good(r, r.signer)); w.Code != 200 {
				t.Fatalf("after the key set came back: status %d", w.Code)
			}
		})
	}
}

// The key set is fetched once and kept for the cache lifetime, then looked at again.
func TestTheKeySetIsKeptForTheCacheLifetime(t *testing.T) {
	r := newRig(t)
	for i := 0; i < 5; i++ {
		if w := r.call(good(r, r.signer)); w.Code != 200 {
			t.Fatalf("call %d: %d", i, w.Code)
		}
	}
	if n := r.keys.Requests(); n != 1 {
		t.Fatalf("%d fetches for 5 calls, want 1", n)
	}
	r.clock.Advance(299 * time.Second)
	r.call(good(r, r.signer))
	if n := r.keys.Requests(); n != 1 {
		t.Fatalf("%d fetches inside the cache lifetime, want 1", n)
	}
	r.clock.Advance(2 * time.Second) // 301 s
	if w := r.call(good(r, r.signer)); w.Code != 200 {
		t.Fatalf("after the lifetime: %d", w.Code)
	}
	if n := r.keys.Requests(); n != 2 {
		t.Fatalf("%d fetches after the lifetime, want 2", n)
	}
}

// Check 5: a key that appears later is accepted after one refetch, and a flood of unknown kids makes at most one fetch per 30 s.
func TestKeyRotationAndTheRefetchLimit(t *testing.T) {
	r := newRig(t)
	if w := r.call(good(r, r.signer)); w.Code != 200 {
		t.Fatal(w.Code)
	}
	if r.keys.Requests() != 1 {
		t.Fatalf("fetches = %d", r.keys.Requests())
	}
	rotated := authtest.NewSigner(t, "k2", 2048)

	// k2 is not published yet: the first token with it makes one refetch (30 s have passed since the first fetch)
	r.clock.Advance(31 * time.Second)
	if w := r.call(good(r, rotated)); w.Code != 401 {
		t.Fatalf("k2 before it is published: %d", w.Code)
	}
	if r.keys.Requests() != 2 {
		t.Fatalf("fetches = %d, want 2", r.keys.Requests())
	}

	// a flood of random kids, and k2 again, inside 30 s: no fetch at all
	for i := 0; i < 50; i++ {
		kid := fmt.Sprintf("random-%d", i) // one key under many kids: a signature under an unknown kid is never reached
		r.call(bearer(rotated.TokenWithHeader(map[string]any{"alg": "RS256", "typ": "JWT", "kid": kid}, authtest.Claims(r.now(), permission))))
	}
	r.call(good(r, rotated))
	if n := r.keys.Requests(); n != 2 {
		t.Fatalf("fetches = %d after a flood of unknown kids inside 30 s, want 2", n)
	}

	// k2 is published; still inside the 30 s, so it is not seen yet
	r.keys.Set(r.signer, rotated)
	r.clock.Advance(10 * time.Second)
	if w := r.call(good(r, rotated)); w.Code != 401 {
		t.Fatalf("k2 inside the refetch limit: %d", w.Code)
	}
	if n := r.keys.Requests(); n != 2 {
		t.Fatalf("fetches = %d inside the limit, want 2", n)
	}

	// after the 30 s the next unknown kid makes a refetch and k2 is accepted
	r.clock.Advance(21 * time.Second)
	if w := r.call(good(r, rotated)); w.Code != 200 {
		t.Fatalf("k2 after the refetch: %d", w.Code)
	}
	if n := r.keys.Requests(); n != 3 {
		t.Fatalf("fetches = %d, want 3", n)
	}
	// the old key still works with no further fetch
	if w := r.call(good(r, r.signer)); w.Code != 200 || r.keys.Requests() != 3 {
		t.Fatalf("old key: %d, fetches %d", w.Code, r.keys.Requests())
	}
}

// A short outage is survived with the keys already held; a long one is not (fail closed).
func TestTheOldKeysServeThroughAShortOutageButNotALongOne(t *testing.T) {
	r := newRig(t)
	if w := r.call(good(r, r.signer)); w.Code != 200 {
		t.Fatal(w.Code)
	}
	r.keys.Fail(true)
	r.clock.Advance(400 * time.Second) // the cache has run out; the refetch fails
	if w := r.call(good(r, r.signer)); w.Code != 200 {
		t.Fatalf("a short outage must not refuse a known key: %d", w.Code)
	}
	r.clock.Advance(300 * time.Second) // 700 s since the last good fetch: more than two cache lifetimes
	if w := r.call(good(r, r.signer)); w.Code != 401 {
		t.Fatalf("a long outage must refuse: %d", w.Code)
	}
}

// Calls that arrive together, with a key that is not there, share one fetch.
func TestParallelCallsShareOneFetch(t *testing.T) {
	r := newRig(t)
	tok := good(r, r.signer)
	var wg sync.WaitGroup
	codes := make([]int, 30)
	for i := range codes {
		wg.Add(1)
		go func() { defer wg.Done(); codes[i] = r.call(tok).Code }()
	}
	wg.Wait()
	for i, c := range codes {
		if c != 200 {
			t.Fatalf("call %d: %d", i, c)
		}
	}
	if n := r.keys.Requests(); n != 1 {
		t.Fatalf("%d fetches for 30 parallel calls, want 1", n)
	}
}
