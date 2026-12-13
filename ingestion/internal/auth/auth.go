// Package auth checks the access token of a call to the replay control API, and the permission
// it carries (E2.7, ADR-016): defence in depth behind the gateway, which checks the same thing.
//
// The rules are those of market-data-api (E4.5), written again here because services share no
// code (ADR-003). RS256 only; the key is chosen only by the token's `kid`, from the key set that
// auth publishes; issuer `pptrade-auth`, audience `pptrade`, `exp` required, `nbf` and `iat`
// respected, 30 s of clock skew, `sub` a non-empty UUID. Permissions are read from the `perms`
// claim and compared as whole strings, never by prefix and never from a role name.
//
// Any fault in a token is one plain 401 that does not say why. A valid token without the
// permission is a 403. If the key set cannot be had, every token is refused with a 401 (fail
// closed, never a 500) and nothing else in the service is affected.
package auth

import (
	"errors"
	"time"
)

// What auth puts in the tokens it issues.
const (
	Issuer   = "pptrade-auth"
	Audience = "pptrade"
)

// ClockSkew is the leeway given to `exp`, `nbf` and `iat`, in both directions.
const ClockSkew = 30 * time.Second

// MaxTokenLength is the longest token that is looked at; a longer one is refused unread.
const MaxTokenLength = 8192

// ErrInvalidToken is every reason a token is refused. The reason is never reported.
var ErrInvalidToken = errors.New("invalid token")
