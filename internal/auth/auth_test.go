package auth

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"

	"github.com/nvimq/shipyard/internal/config"
)

func request(token string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	return r
}

func TestStaticTokens(t *testing.T) {
	a := New(context.Background(), config.Auth{Tokens: []config.Token{
		{Name: "ci", SHA256: HashToken("s3cret-ci"), Roles: []config.Role{config.RoleDeploy}},
		{Name: "lead", SHA256: HashToken("s3cret-lead"), Roles: []config.Role{config.RoleApprove}},
	}})

	p, err := a.Authenticate(request("s3cret-ci"))
	if err != nil || p.Name != "token:ci" || !p.Can(config.RoleDeploy) || p.Can(config.RoleApprove) {
		t.Fatalf("ci: %+v %v", p, err)
	}
	if p, err := a.Authenticate(request("s3cret-lead")); err != nil || !p.Can(config.RoleApprove) {
		t.Fatalf("lead: %+v %v", p, err)
	}
	if _, err := a.Authenticate(request("wrong")); !errors.Is(err, ErrInvalid) {
		t.Fatalf("wrong token: %v", err)
	}
	if _, err := a.Authenticate(request("")); !errors.Is(err, ErrNoCredentials) {
		t.Fatalf("no token: %v", err)
	}
	r := request("")
	r.Header.Set("Authorization", "Basic abc")
	if _, err := a.Authenticate(r); !errors.Is(err, ErrInvalid) {
		t.Fatalf("basic: %v", err)
	}
	var nilP *Principal
	if nilP.Can(config.RoleDeploy) {
		t.Fatal("nil principal has roles")
	}
}

// idp is a fake OIDC issuer serving a JWKS.
type idp struct {
	key    *rsa.PrivateKey
	server *httptest.Server
}

func newIDP(t *testing.T) *idp {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	i := &idp{key: key}
	i.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{
			{Key: &key.PublicKey, KeyID: "k1", Algorithm: "RS256", Use: "sig"},
		}})
	}))
	t.Cleanup(i.server.Close)
	return i
}

func (i *idp) sign(t *testing.T, key *rsa.PrivateKey, claims map[string]any) string {
	t.Helper()
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key},
		(&jose.SignerOptions{}).WithType("JWT").WithHeader("kid", "k1"))
	if err != nil {
		t.Fatal(err)
	}
	tok, err := jwt.Signed(signer).Claims(claims).Serialize()
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func TestOIDC(t *testing.T) {
	const issuer = "https://gitlab.example.com"
	p := newIDP(t)
	a := New(context.Background(), config.Auth{OIDC: &config.OIDC{
		Issuer: issuer, JWKSURL: p.server.URL, Audience: "shipyard",
		Roles: []config.Role{config.RoleDeploy}, AllowedProjects: []string{"platform/*"}, SubjectClaim: "sub",
	}})

	now := time.Now()
	claims := func(mod func(map[string]any)) map[string]any {
		c := map[string]any{
			"iss": issuer, "aud": "shipyard", "sub": "project_path:platform/api:ref_type:branch:ref:main",
			"project_path": "platform/api", "iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix(),
		}
		if mod != nil {
			mod(c)
		}
		return c
	}

	got, err := a.Authenticate(request(p.sign(t, p.key, claims(nil))))
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "oidc:project_path:platform/api:ref_type:branch:ref:main" || !got.Can(config.RoleDeploy) {
		t.Fatalf("principal %+v", got)
	}

	otherKey, _ := rsa.GenerateKey(rand.Reader, 2048)
	bad := map[string]string{
		"wrong audience":   p.sign(t, p.key, claims(func(c map[string]any) { c["aud"] = "vault" })),
		"wrong issuer":     p.sign(t, p.key, claims(func(c map[string]any) { c["iss"] = "https://evil" })),
		"expired":          p.sign(t, p.key, claims(func(c map[string]any) { c["exp"] = now.Add(-time.Minute).Unix() })),
		"foreign key":      p.sign(t, otherKey, claims(nil)),
		"project denied":   p.sign(t, p.key, claims(func(c map[string]any) { c["project_path"] = "sandbox/x" })),
		"tampered payload": tamper(p.sign(t, p.key, claims(nil))),
	}
	for name, tok := range bad {
		if _, err := a.Authenticate(request(tok)); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", name, err)
		}
	}
}

// tamper swaps the payload for one with a different subject, keeping the signature.
func tamper(tok string) string {
	parts := strings.Split(tok, ".")
	forged := jwtSegment(map[string]any{"iss": "x", "sub": "admin"})
	return parts[0] + "." + forged + "." + parts[2]
}

func jwtSegment(v any) string {
	b, _ := json.Marshal(v)
	return base64.RawURLEncoding.EncodeToString(b)
}
