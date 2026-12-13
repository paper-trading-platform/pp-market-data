//go:build e2e

package replay

// The admin token that ingestion's control API asks for (E2.7). The test plays auth: it makes an RSA key at run time, publishes its
// public half as a key set (JWKS) on a local HTTP server that ingestion reads through AUTH_JWKS_URL, and signs RS256 tokens with it.
// Standard library only. The key and the tokens are never written to a file or a log.

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

const (
	jwksPath   = "/.well-known/jwks.json" // the path ingestion uses by default (AUTH_JWKS_URL)
	testKid    = "e2e-key"
	testIssuer = "pptrade-auth"
	testAud    = "pptrade"
	replayPerm = "replay:control"
)

// signer is the test's stand-in for auth: one key, one key set served over HTTP.
type signer struct {
	key  *rsa.PrivateKey
	jwks *httptest.Server
}

// newSigner makes a 2048-bit RSA key and serves its public half at jwks.URL+jwksPath until the test ends.
func newSigner(t *testing.T) *signer {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa key: %v", err)
	}
	doc, err := json.Marshal(map[string]any{"keys": []map[string]string{{
		"kty": "RSA",
		"kid": testKid,
		"use": "sig",
		"alg": "RS256",
		"n":   base64.RawURLEncoding.EncodeToString(key.PublicKey.N.Bytes()),
		"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.PublicKey.E)).Bytes()),
	}}})
	if err != nil {
		t.Fatalf("jwks: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != jwksPath {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(doc)
	}))
	t.Cleanup(srv.Close)
	return &signer{key: key, jwks: srv}
}

// jwksURL is what ingestion's AUTH_JWKS_URL is set to.
func (s *signer) jwksURL() string { return s.jwks.URL + jwksPath }

// adminToken signs an access token for a random user with the replay:control permission, valid for 15 minutes.
func (s *signer) adminToken(t *testing.T) string {
	t.Helper()
	return s.token(t, map[string]any{
		"iss":   testIssuer,
		"aud":   testAud,
		"sub":   randomUUID(t),
		"iat":   time.Now().Unix(),
		"exp":   time.Now().Add(15 * time.Minute).Unix(),
		"perms": []string{replayPerm},
	})
}

// token signs claims as an RS256 JWT with the test key id.
func (s *signer) token(t *testing.T, claims map[string]any) string {
	t.Helper()
	header, err := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT", "kid": testKid})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	input := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(payload)
	sum := sha256.Sum256([]byte(input))
	sig, err := rsa.SignPKCS1v15(rand.Reader, s.key, crypto.SHA256, sum[:])
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	return input + "." + base64.RawURLEncoding.EncodeToString(sig)
}

// randomUUID is a version 4 UUID in the canonical form (lower case, 8-4-4-4-12).
func randomUUID(t *testing.T) string {
	t.Helper()
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
