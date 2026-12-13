package auth

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"slices"
	"strings"
)

// Problem types of admin-replay.yaml (RFC 9457, `application/problem+json`).
const (
	problemUnauthorized = "urn:pptrade:problem:unauthorized"
	problemForbidden    = "urn:pptrade:problem:forbidden"
)

type problem struct {
	Type     string `json:"type"`
	Title    string `json:"title"`
	Status   int    `json:"status"`
	Instance string `json:"instance,omitempty"`
	TraceID  string `json:"traceId,omitempty"`
}

// The reason classes of a refused call, the only thing logged about it.
const (
	reasonMissing   = "missing"   // no Authorization header, or no bearer token in it
	reasonInvalid   = "invalid"   // a token that is not good, whatever is wrong with it
	reasonForbidden = "forbidden" // a good token without the permission
)

// Require returns a guard that lets a request through only when it carries a valid bearer token
// whose `perms` hold permission exactly. Anything else is answered here and goes no further:
// 401 (with `WWW-Authenticate: Bearer`) for no token or a bad one, 403 for a good token without
// the permission. The token is read from the `Authorization` header only.
func Require(v *Verifier, permission string, log *slog.Logger) func(http.Handler) http.Handler {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token, ok := bearerToken(r)
			if !ok {
				refuse(w, r, log, reasonMissing)
				return
			}
			claims, err := v.Verify(r.Context(), token)
			if err != nil {
				refuse(w, r, log, reasonInvalid)
				return
			}
			if !slices.Contains(claims.Permissions, permission) {
				refuse(w, r, log, reasonForbidden)
				return
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), claimsKey{}, claims)))
		})
	}
}

type claimsKey struct{}

// FromContext returns the claims of the caller of a request that passed Require.
func FromContext(ctx context.Context) (Claims, bool) {
	c, ok := ctx.Value(claimsKey{}).(Claims)
	return c, ok
}

// bearerToken reads `Authorization: Bearer <token>`: one header, the scheme in any case, one token.
func bearerToken(r *http.Request) (string, bool) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	scheme, token, found := strings.Cut(values[0], " ")
	if !found || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	token = strings.TrimLeft(token, " ")
	return token, token != "" && !strings.ContainsAny(token, " \t")
}

func refuse(w http.ResponseWriter, r *http.Request, log *slog.Logger, reason string) {
	log.Info("replay control call refused", "reason", reason, "method", r.Method, "path", r.URL.Path)
	p := problem{Instance: r.URL.Path, TraceID: traceID(r.Header.Get("X-Request-Id"))}
	if reason == reasonForbidden {
		p.Type, p.Title, p.Status = problemForbidden, "Admins only", http.StatusForbidden
	} else {
		p.Type, p.Title, p.Status = problemUnauthorized, "Sign in to continue", http.StatusUnauthorized
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	b, err := json.Marshal(p)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(p.Status)
	_, _ = w.Write(b)
}

// traceID is the caller's X-Request-Id echoed in a refusal, only when it is short and plain (letters, digits, '-', '_', '.', ':').
func traceID(v string) string {
	if v == "" || len(v) > 128 {
		return ""
	}
	for _, c := range v {
		if !plain(c) {
			return ""
		}
	}
	return v
}

func plain(c rune) bool {
	switch {
	case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		return true
	default:
		return c == '-' || c == '_' || c == '.' || c == ':'
	}
}
