package auth

import (
	"context"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"sync"
	"time"
)

const (
	maxKeys          = 10
	maxDocumentBytes = 64 << 10
	minModulusBits   = 2048
	minExponent      = 65537
)

// KeySetConfig says where the key set is and how it is kept.
type KeySetConfig struct {
	URL          string           // AUTH_JWKS_URL
	CacheTTL     time.Duration    // AUTH_JWKS_CACHE_SECONDS: how long a fetched set is used before it is fetched again
	MinRefresh   time.Duration    // AUTH_JWKS_MIN_REFRESH_SECONDS: never fetch more often than this, whatever the reason
	FetchTimeout time.Duration    // the whole fetch, headers and body
	Clock        func() time.Time // injected; time.Now when nil
	Client       *http.Client     // optional; the fetch timeout applies to its requests
	Log          *slog.Logger     // optional
}

// KeySet is the public signing keys of auth, fetched lazily from one URL and cached.
//
// The keys are used for CacheTTL. A token whose kid is not among them makes the set look again,
// but never more often than MinRefresh, so a flood of random kids cannot make this service hammer
// auth. If auth cannot be reached the keys already held keep serving for one more CacheTTL at
// most; after that there are none and every token is refused (fail closed).
//
// Only the type of a fetch error is logged: a message could name the address.
type KeySet struct {
	cfg    KeySetConfig
	client *http.Client

	fetchMu sync.Mutex // one fetch at a time; callers that arrive meanwhile wait and then see its result

	mu          sync.Mutex // guards the fields below
	keys        map[string]*rsa.PublicKey
	fetchedAt   time.Time // the last good fetch
	attemptedAt time.Time // the last attempt, good or not
	attempted   bool
	inflight    chan struct{} // closed when the fetch that is running ends; nil when none runs
}

// NewKeySet returns a key set that has fetched nothing yet.
func NewKeySet(cfg KeySetConfig) *KeySet {
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.FetchTimeout <= 0 {
		cfg.FetchTimeout = 5 * time.Second
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	client := cfg.Client
	if client == nil {
		// only the configured URL: no redirect is followed (to another host, or from https to http) and no proxy from the environment
		client = &http.Client{
			Transport:     &http.Transport{Proxy: nil},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	return &KeySet{cfg: cfg, client: client}
}

// Key returns the key with this kid, fetching the set first when it is missing, too old or does not
// have the kid (and the refetch limit allows it). It returns nil when there is no such key,
// including when the key set cannot be had.
func (k *KeySet) Key(ctx context.Context, kid string) *rsa.PublicKey {
	key, refresh, inflight := k.lookup(kid)
	if !refresh {
		if key == nil && inflight != nil {
			// a fetch is running and may give this key: join it instead of refusing the call
			select {
			case <-inflight:
			case <-ctx.Done():
				return nil
			}
			key, _, _ = k.lookup(kid)
		}
		return key
	}
	k.fetchMu.Lock()
	// somebody may have fetched while this call waited
	if key, refresh, _ = k.lookup(kid); !refresh {
		k.fetchMu.Unlock()
		return key
	}
	done := make(chan struct{})
	k.mu.Lock()
	k.inflight = done
	k.mu.Unlock()
	k.fetch(ctx)
	k.mu.Lock()
	k.inflight = nil
	k.mu.Unlock()
	close(done)
	k.fetchMu.Unlock()
	key, _, _ = k.lookup(kid)
	return key
}

// lookup returns the key for kid from what is held now, whether a fetch is due and allowed, and
// the channel of the fetch that is running now, if any (closed when it ends).
func (k *KeySet) lookup(kid string) (key *rsa.PublicKey, refresh bool, inflight <-chan struct{}) {
	k.mu.Lock()
	defer k.mu.Unlock()
	now := k.cfg.Clock()
	held := k.heldLocked(now)
	key = held[kid]
	if k.inflight != nil {
		inflight = k.inflight
	}
	if k.attempted && now.Sub(k.attemptedAt) < k.cfg.MinRefresh {
		return key, false, inflight // never more often than this, whatever the reason
	}
	switch {
	case len(held) == 0:
		return key, true, inflight
	case now.Sub(k.fetchedAt) >= k.cfg.CacheTTL:
		return key, true, inflight
	case key == nil:
		return key, true, inflight
	}
	return key, false, inflight
}

// heldLocked is the keys that still count: none once they are older than two cache lifetimes.
func (k *KeySet) heldLocked(now time.Time) map[string]*rsa.PublicKey {
	if k.keys == nil || now.Sub(k.fetchedAt) > 2*k.cfg.CacheTTL {
		return nil
	}
	return k.keys
}

func (k *KeySet) fetch(ctx context.Context) {
	k.mu.Lock()
	k.attempted, k.attemptedAt = true, k.cfg.Clock()
	k.mu.Unlock()

	// The fetch has its own deadline and does not end when the caller leaves.
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), k.cfg.FetchTimeout)
	defer cancel()
	keys, err := k.get(fctx)
	if err != nil {
		k.cfg.Log.Warn("the key set of auth could not be fetched", "error", err.Error()) // fixed sentences, no address
		return
	}
	k.mu.Lock()
	k.keys, k.fetchedAt = keys, k.cfg.Clock()
	k.mu.Unlock()
}

type fetchError struct{ msg string }

func (e *fetchError) Error() string { return e.msg }

func (k *KeySet) get(ctx context.Context) (map[string]*rsa.PublicKey, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, k.cfg.URL, nil)
	if err != nil {
		return nil, &fetchError{"bad request"}
	}
	res, err := k.client.Do(req)
	if err != nil {
		return nil, &fetchError{"request failed"}
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return nil, &fetchError{"unexpected status"}
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, maxDocumentBytes+1))
	if err != nil {
		return nil, &fetchError{"body unreadable"}
	}
	if len(body) > maxDocumentBytes {
		return nil, &fetchError{"key set too large"}
	}
	return parseKeySet(body)
}

type jwk struct {
	Kty string `json:"kty"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	Kid string `json:"kid"`
	N   string `json:"n"`
	E   string `json:"e"`
}

// parseKeySet reads a JWKS document. A key counts only if it is an RSA signing key for RS256
// of at least 2048 bits with a kid and a public exponent of at least 65537.
func parseKeySet(doc []byte) (map[string]*rsa.PublicKey, error) {
	var set struct {
		Keys []jwk `json:"keys"`
	}
	if err := json.Unmarshal(doc, &set); err != nil {
		return nil, &fetchError{"key set is not JSON"}
	}
	keys := map[string]*rsa.PublicKey{}
	duplicate := map[string]bool{}
	for _, j := range set.Keys {
		if len(keys) >= maxKeys {
			break
		}
		if j.Kty != "RSA" || j.Kid == "" || j.N == "" || j.E == "" {
			continue
		}
		if (j.Use != "" && j.Use != "sig") || (j.Alg != "" && j.Alg != "RS256") {
			continue
		}
		n, errN := base64.RawURLEncoding.DecodeString(j.N)
		e, errE := base64.RawURLEncoding.DecodeString(j.E)
		if errN != nil || errE != nil {
			continue
		}
		modulus, exponent := new(big.Int).SetBytes(n), new(big.Int).SetBytes(e)
		if modulus.BitLen() < minModulusBits || !exponent.IsInt64() || exponent.Int64() < minExponent || exponent.Int64() > 1<<31-1 {
			continue // a weak key is no key
		}
		if _, seen := keys[j.Kid]; seen || duplicate[j.Kid] {
			duplicate[j.Kid] = true // two good keys under one kid: trust neither
			delete(keys, j.Kid)
			continue
		}
		keys[j.Kid] = &rsa.PublicKey{N: modulus, E: int(exponent.Int64())}
	}
	return keys, nil
}
