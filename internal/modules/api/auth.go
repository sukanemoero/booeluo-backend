package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
)

// maxTokenLen bounds a presented bearer token (config.MaxAPITokenLen).
const maxTokenLen = 1024

// principal is an authenticated caller.
type principal struct {
	name    string
	admin   bool
	dynamic bool
	scopes  []string // verified integrated token scopes; never accepted from headers
	// session is the cookie value when the request was authenticated by a
	// browser session (S7a), with its CSRF token and expiry.
	session string
	csrf    string
	expires time.Time
}

// canSee reports whether p may read or act on a job owned by owner.
func (p *principal) canSee(owner string) bool { return p.admin || p.name == owner }

type tokenEntry struct {
	hash [sha256.Size]byte
	p    principal
}

// authenticator keeps only SHA-256 digests of the configured tokens and
// compares a presented token's digest with every entry in constant time
// (no early exit), so neither the token nor which principal matched leaks
// through timing.
type authenticator struct {
	entries []tokenEntry
}

func newAuthenticator(ps []PrincipalConfig) *authenticator {
	a := &authenticator{entries: make([]tokenEntry, len(ps))}
	for i, p := range ps {
		a.entries[i] = tokenEntry{hash: sha256.Sum256([]byte(p.Token)), p: principal{name: p.Name, admin: p.Admin}}
	}
	return a
}

func (a *authenticator) lookup(token string) (*principal, bool) {
	h := sha256.Sum256([]byte(token))
	match := -1
	for i := range a.entries {
		if subtle.ConstantTimeCompare(h[:], a.entries[i].hash[:]) == 1 {
			match = i
		}
	}
	if match < 0 {
		return nil, false
	}
	p := a.entries[match].p
	return &p, true
}

// bearerToken extracts the token of an "Authorization: Bearer <token>"
// header (scheme case-insensitive).
func bearerToken(r *http.Request) (string, bool) {
	vals := r.Header.Values("Authorization")
	if len(vals) != 1 {
		return "", false
	}
	scheme, token, ok := strings.Cut(vals[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	token = strings.TrimSpace(token)
	if token == "" || len(token) > maxTokenLen {
		return "", false
	}
	return token, true
}

// authorize authenticates the request (401 when the token is missing or
// unknown) and checks the route's access level (403).
func (s *Server) authorize(r *http.Request, level authLevel) (*principal, *apiError) {
	if s.opts.AuthMode == federation.AuthModeIntegrated {
		return s.authorizeIntegrated(r, level)
	}
	var p *principal
	if len(r.Header.Values("Authorization")) == 0 && s.sessions != nil {
		// Browser session (S7a): cookie plus CSRF for unsafe methods.
		var e *apiError
		if p, e = s.sessionPrincipal(r); e != nil {
			return nil, e
		}
	} else {
		token, ok := bearerToken(r)
		if !ok {
			return nil, errUnauthorized
		}
		if p, ok = s.auth.lookup(token); !ok {
			return nil, errUnauthorized
		}
	}
	if level == authAdmin && !p.admin {
		return p, errForbidden
	}
	return p, nil
}
