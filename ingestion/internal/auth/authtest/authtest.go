// Package authtest is test support for the token check: an independent signer (it does not use
// the library under test), key sets served over HTTP with counters and failure switches, and a
// clock a test moves by hand. Every key is generated when the test runs; nothing is committed.
package authtest

import (
	"crypto"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Issuer and Audience are what auth puts in its tokens.
const (
	Issuer   = "pptrade-auth"
	Audience = "pptrade"
)

// Signer is a signing key made for one test.
type Signer struct {
	KID string
	Key *rsa.PrivateKey
}

// NewSigner makes an RSA key of the given size. Use 2048 for a good key and 1024 for a weak one.
func NewSigner(t testing.TB, kid string, bits int) *Signer {
	t.Helper()
	s, err := GenerateSigner(kid, bits)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	return s
}

// GenerateSigner is NewSigner for code that has no *testing.T (a TestMain).
func GenerateSigner(kid string, bits int) (*Signer, error) {
	k, err := rsa.GenerateKey(rand.Reader, bits)
	if err != nil {
		return nil, err
	}
	return &Signer{KID: kid, Key: k}, nil
}

// JWK is the signer's public key as an entry of a key set.
func (s *Signer) JWK() map[string]any {
	return map[string]any{
		"kty": "RSA", "use": "sig", "alg": "RS256", "kid": s.KID,
		"n": b64(s.Key.N.Bytes()),
		"e": b64(big.NewInt(int64(s.Key.E)).Bytes()),
	}
}

// PublicPEM is the public key in PEM form: the secret of the HS256 confusion attack.
func (s *Signer) PublicPEM() []byte {
	der, err := x509.MarshalPKIXPublicKey(&s.Key.PublicKey)
	if err != nil {
		panic(err) // a key we just made
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
}

// Claims are the claims of a good token as auth issues them, valid at `now` for 15 minutes.
func Claims(now time.Time, perms ...string) map[string]any {
	if perms == nil {
		perms = []string{}
	}
	return map[string]any{
		"iss": Issuer, "aud": Audience, "sub": "3f2b8c1e-5d4a-4e7b-9a10-6c2d8e4f1a77",
		"iat": now.Unix(), "nbf": now.Unix(), "exp": now.Add(15 * time.Minute).Unix(),
		"perms": perms,
	}
}

// Token signs claims with RS256 and the signer's kid.
func (s *Signer) Token(claims map[string]any) string {
	return s.TokenWithHeader(map[string]any{"alg": "RS256", "typ": "JWT", "kid": s.KID}, claims)
}

// TokenWithHeader signs claims with RSA-SHA256 under a header of the caller's choosing.
func (s *Signer) TokenWithHeader(header, claims map[string]any) string {
	signing := encode(header) + "." + encode(claims)
	sum := sha256.Sum256([]byte(signing))
	sig, err := rsa.SignPKCS1v15(rand.Reader, s.Key, crypto.SHA256, sum[:])
	if err != nil {
		panic(err)
	}
	return signing + "." + b64(sig)
}

// TokenAlg signs claims with this signer's real key under another RSA algorithm (RS384, RS512
// or PS256): a good signature that the verifier must still refuse, because it accepts RS256 only.
func (s *Signer) TokenAlg(alg string, claims map[string]any) string {
	signing := encode(map[string]any{"alg": alg, "typ": "JWT", "kid": s.KID}) + "." + encode(claims)
	var sig []byte
	var err error
	switch alg {
	case "RS384":
		sum := sha512.Sum384([]byte(signing))
		sig, err = rsa.SignPKCS1v15(rand.Reader, s.Key, crypto.SHA384, sum[:])
	case "RS512":
		sum := sha512.Sum512([]byte(signing))
		sig, err = rsa.SignPKCS1v15(rand.Reader, s.Key, crypto.SHA512, sum[:])
	case "PS256":
		sum := sha256.Sum256([]byte(signing))
		sig, err = rsa.SignPSS(rand.Reader, s.Key, crypto.SHA256, sum[:], &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash})
	default:
		panic("unsupported alg " + alg)
	}
	if err != nil {
		panic(err)
	}
	return signing + "." + b64(sig)
}

// HS256 signs claims with HMAC-SHA256 under `secret`.
func HS256(secret []byte, kid string, claims map[string]any) string {
	signing := encode(map[string]any{"alg": "HS256", "typ": "JWT", "kid": kid}) + "." + encode(claims)
	m := hmac.New(sha256.New, secret)
	m.Write([]byte(signing))
	return signing + "." + b64(m.Sum(nil))
}

// None is a token with `alg: none` and no signature.
func None(kid string, claims map[string]any) string {
	return encode(map[string]any{"alg": "none", "typ": "JWT", "kid": kid}) + "." + encode(claims) + "."
}

func encode(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b64(b)
}

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

// Clock is a clock that moves only when the test says so.
type Clock struct {
	mu  sync.Mutex
	now time.Time
}

// NewClock starts at a fixed instant.
func NewClock() *Clock { return &Clock{now: time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)} }

// Now is the time of the clock.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

// KeySetServer serves a key set (JWKS) over HTTP and counts the requests.
type KeySetServer struct {
	*httptest.Server
	mu      sync.Mutex
	signers []*Signer
	fail    bool
	hang    bool
	hits    atomic.Int64
	release chan struct{}
	once    sync.Once
}

// NewKeySetServer serves the public keys of signers until the test ends.
func NewKeySetServer(t testing.TB, signers ...*Signer) *KeySetServer {
	t.Helper()
	s := StartKeySetServer(signers...)
	t.Cleanup(s.Close)
	return s
}

// StartKeySetServer is NewKeySetServer for code that has no *testing.T (a TestMain); call Close.
func StartKeySetServer(signers ...*Signer) *KeySetServer {
	s := &KeySetServer{signers: signers, release: make(chan struct{})}
	s.Server = httptest.NewServer(http.HandlerFunc(s.serve))
	return s
}

// Close lets a hanging request go and stops the server.
func (s *KeySetServer) Close() {
	s.once.Do(func() { close(s.release) })
	s.Server.Close()
}

func (s *KeySetServer) serve(w http.ResponseWriter, r *http.Request) {
	s.hits.Add(1)
	s.mu.Lock()
	fail, hang, signers := s.fail, s.hang, append([]*Signer(nil), s.signers...)
	s.mu.Unlock()
	if hang {
		select {
		case <-r.Context().Done():
		case <-s.release:
		}
		return
	}
	if fail {
		http.Error(w, "boom", http.StatusInternalServerError)
		return
	}
	keys := make([]map[string]any, 0, len(signers))
	for _, k := range signers {
		keys = append(keys, k.JWK())
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"keys": keys})
}

// URL of the key set document.
func (s *KeySetServer) KeysURL() string { return s.URL + "/.well-known/jwks.json" }

// Set replaces the keys the server publishes.
func (s *KeySetServer) Set(signers ...*Signer) {
	s.mu.Lock()
	s.signers = signers
	s.mu.Unlock()
}

// Fail makes the server answer 500.
func (s *KeySetServer) Fail(on bool) { s.mu.Lock(); s.fail = on; s.mu.Unlock() }

// Hang makes the server not answer at all (until the client gives up or the test ends).
func (s *KeySetServer) Hang(on bool) { s.mu.Lock(); s.hang = on; s.mu.Unlock() }

// Requests is the number of times the key set was asked for.
func (s *KeySetServer) Requests() int { return int(s.hits.Load()) }
