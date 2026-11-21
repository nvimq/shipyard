// Package auth authenticates API callers.
//
// Two credential types are accepted as "Authorization: Bearer <credential>":
//
//   - static tokens, configured as SHA-256 hashes so the config file holds no
//     secret (`shipyard hash-token` prints the hash);
//   - OIDC JWTs such as GitLab CI id_tokens, verified against the issuer's
//     JWKS with signature, expiry, issuer and audience checks. Pipelines then
//     need no long-lived secret at all.
package auth

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"

	"github.com/coreos/go-oidc/v3/oidc"

	"github.com/nvimq/shipyard/internal/config"
)

// Errors.
var (
	ErrNoCredentials = errors.New("missing bearer token")
	ErrInvalid       = errors.New("invalid credentials")
)

// Principal is an authenticated caller.
type Principal struct {
	// Name identifies the caller in the audit trail, e.g. "token:ci" or
	// "oidc:project_path:group/app:ref_type:branch:ref:main".
	Name  string
	Roles []config.Role
}

// Can reports whether p holds role.
func (p *Principal) Can(role config.Role) bool {
	return p != nil && slices.Contains(p.Roles, role)
}

// Authenticator validates bearer credentials.
type Authenticator struct {
	tokens   []config.Token
	verifier *oidc.IDTokenVerifier
	oidc     *config.OIDC
}

// New builds an Authenticator. ctx bounds the lifetime of the JWKS fetcher.
func New(ctx context.Context, cfg config.Auth) *Authenticator {
	a := &Authenticator{tokens: cfg.Tokens, oidc: cfg.OIDC}
	if o := cfg.OIDC; o != nil {
		keys := oidc.NewRemoteKeySet(ctx, o.JWKSURL)
		a.verifier = oidc.NewVerifier(o.Issuer, keys, &oidc.Config{
			ClientID:             o.Audience,
			SupportedSigningAlgs: []string{oidc.RS256, oidc.ES256},
		})
	}
	return a
}

// HashToken returns the hex SHA-256 of a token as stored in config.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// Authenticate returns the principal for the request's bearer credential.
func (a *Authenticator) Authenticate(r *http.Request) (*Principal, error) {
	h := r.Header.Get("Authorization")
	if h == "" {
		return nil, ErrNoCredentials
	}
	scheme, cred, ok := strings.Cut(h, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || cred == "" {
		return nil, fmt.Errorf("%w: expected Bearer scheme", ErrInvalid)
	}
	if strings.Count(cred, ".") == 2 && a.verifier != nil {
		return a.verifyJWT(r.Context(), cred)
	}
	return a.verifyStatic(cred)
}

func (a *Authenticator) verifyStatic(token string) (*Principal, error) {
	sum := sha256.Sum256([]byte(token))
	var match *config.Token
	// Compare against every hash in constant time; do not stop early.
	for i := range a.tokens {
		want, err := hex.DecodeString(a.tokens[i].SHA256)
		if err != nil {
			continue
		}
		if subtle.ConstantTimeCompare(sum[:], want) == 1 {
			match = &a.tokens[i]
		}
	}
	if match == nil {
		return nil, ErrInvalid
	}
	return &Principal{Name: "token:" + match.Name, Roles: match.Roles}, nil
}

func (a *Authenticator) verifyJWT(ctx context.Context, raw string) (*Principal, error) {
	tok, err := a.verifier.Verify(ctx, raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	var claims map[string]any
	if err := tok.Claims(&claims); err != nil {
		return nil, fmt.Errorf("%w: decode claims: %w", ErrInvalid, err)
	}
	if len(a.oidc.AllowedProjects) > 0 {
		project, _ := claims["project_path"].(string)
		allowed := false
		for _, pattern := range a.oidc.AllowedProjects {
			if ok, _ := path.Match(pattern, project); ok {
				allowed = true
				break
			}
		}
		if !allowed {
			return nil, fmt.Errorf("%w: project %q is not allowed", ErrInvalid, project)
		}
	}
	subject, _ := claims[a.oidc.SubjectClaim].(string)
	if subject == "" {
		subject = tok.Subject
	}
	return &Principal{Name: "oidc:" + subject, Roles: a.oidc.Roles}, nil
}
