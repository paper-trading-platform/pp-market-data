package auth

import (
	"context"
	"crypto/rsa"
	"regexp"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// Keys is what the verifier needs of a key set (defined here, by its consumer).
type Keys interface {
	Key(ctx context.Context, kid string) *rsa.PublicKey
}

// Claims of a valid token.
type Claims struct {
	Subject     string   // the user id: a UUID
	Permissions []string // the `perms` claim, as issued
}

type tokenClaims struct {
	jwt.RegisteredClaims
	Perms []string `json:"perms"`
}

var uuidRe = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// Verifier checks access tokens.
type Verifier struct {
	keys   Keys
	parser *jwt.Parser
}

// NewVerifier returns a verifier that judges time by clock.
func NewVerifier(keys Keys, clock func() time.Time) *Verifier {
	if clock == nil {
		clock = time.Now
	}
	return &Verifier{
		keys: keys,
		parser: jwt.NewParser(
			jwt.WithValidMethods([]string{"RS256"}), // never the token's own choice: no `none`, no HS256 with the public key as the secret
			jwt.WithIssuer(Issuer),
			jwt.WithAudience(Audience),
			jwt.WithExpirationRequired(),
			jwt.WithIssuedAt(),
			jwt.WithLeeway(ClockSkew),
			jwt.WithTimeFunc(clock),
		),
	}
}

// Verify checks a token and returns its claims, or ErrInvalidToken for anything wrong with it,
// whatever the reason. It does not look at permissions.
func (v *Verifier) Verify(ctx context.Context, raw string) (Claims, error) {
	if raw == "" || len(raw) > MaxTokenLength {
		return Claims{}, ErrInvalidToken
	}
	var c tokenClaims
	_, err := v.parser.ParseWithClaims(raw, &c, func(t *jwt.Token) (any, error) {
		kid, _ := t.Header["kid"].(string)
		if kid == "" {
			return nil, ErrInvalidToken
		}
		key := v.keys.Key(ctx, kid)
		if key == nil {
			return nil, ErrInvalidToken
		}
		return key, nil
	})
	if err != nil {
		return Claims{}, ErrInvalidToken
	}
	if !validUserID(c.Subject) {
		return Claims{}, ErrInvalidToken
	}
	return Claims{Subject: c.Subject, Permissions: c.Perms}, nil
}

func validUserID(s string) bool {
	return uuidRe.MatchString(s) && strings.Trim(s, "0-") != ""
}
