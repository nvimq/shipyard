package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/nvimq/shipyard/internal/api"
	"github.com/nvimq/shipyard/internal/auth"
	"github.com/nvimq/shipyard/internal/config"
	"github.com/nvimq/shipyard/internal/metrics"
	"github.com/nvimq/shipyard/internal/store"
	"github.com/nvimq/shipyard/internal/testutil"
)

const (
	ciToken   = "ci-token"
	leadToken = "lead-token"
)

func newServer(t *testing.T) (*httptest.Server, *store.Store) {
	t.Helper()
	pool, _ := testutil.NewDB(t)
	doc := fmt.Sprintf(`
database: {url: unused}
auth:
  anonymousRead: true
  tokens:
    - {name: ci, sha256: %s, roles: [deploy]}
    - {name: lead, sha256: %s, roles: [approve, deploy]}
targets: {demo: {type: noop}}
environments: {stage: {}, prod: {protected: true}}
services:
  api: {environments: {stage: {target: demo}, prod: {target: demo}}}
`, auth.HashToken(ciToken), auth.HashToken(leadToken))
	cfg, err := config.Parse([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	st := store.New(pool)
	if err := st.SyncCatalog(context.Background(), cfg.ServiceNames(), map[string]bool{"stage": false, "prod": true}); err != nil {
		t.Fatal(err)
	}
	m := metrics.New()
	m.RegisterQueueDepth(st.QueueDepth, testutil.Discard())
	srv := httptest.NewServer(api.New(cfg, st, auth.New(context.Background(), cfg.Auth), m, testutil.Discard()).Handler())
	t.Cleanup(srv.Close)
	return srv, st
}

func call(t *testing.T, srv *httptest.Server, method, path, token string, body any, headers ...string) (int, map[string]any, string) {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, srv.URL+path, r)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	return resp.StatusCode, m, string(raw)
}

func TestDeploymentLifecycleOverHTTP(t *testing.T) {
	srv, _ := newServer(t)
	body := map[string]string{"service": "api", "environment": "stage", "version": "1.0.0"}

	if code, _, _ := call(t, srv, "POST", "/api/v1/deployments", "", body); code != http.StatusUnauthorized {
		t.Fatalf("anonymous create: %d", code)
	}
	if code, _, _ := call(t, srv, "POST", "/api/v1/deployments", "nope", body); code != http.StatusUnauthorized {
		t.Fatalf("bad token: %d", code)
	}

	code, d, raw := call(t, srv, "POST", "/api/v1/deployments", ciToken, body, "Idempotency-Key", "job-1")
	if code != http.StatusCreated || d["status"] != "pending" || d["requestedBy"] != "token:ci" {
		t.Fatalf("create: %d %s", code, raw)
	}
	id := d["id"].(string)

	if code, again, _ := call(t, srv, "POST", "/api/v1/deployments", ciToken, body, "Idempotency-Key", "job-1"); code != http.StatusOK || again["id"] != id {
		t.Fatalf("replay: %d %v", code, again)
	}
	body2 := map[string]string{"service": "api", "environment": "stage", "version": "2.0.0"}
	if code, _, _ := call(t, srv, "POST", "/api/v1/deployments", ciToken, body2, "Idempotency-Key", "job-1"); code != http.StatusUnprocessableEntity {
		t.Fatalf("key reuse: %d", code)
	}
	code, conflict, _ := call(t, srv, "POST", "/api/v1/deployments", ciToken, body2)
	if code != http.StatusConflict || conflict["activeId"] != id {
		t.Fatalf("lock: %d %v", code, conflict)
	}

	bad := map[string]string{"service": "api", "environment": "stage", "version": "1.0; rm -rf /"}
	if code, _, _ := call(t, srv, "POST", "/api/v1/deployments", ciToken, bad); code != http.StatusBadRequest {
		t.Fatalf("bad version: %d", code)
	}
	unknown := map[string]string{"service": "nope", "environment": "stage", "version": "1"}
	if code, _, _ := call(t, srv, "POST", "/api/v1/deployments", ciToken, unknown); code != http.StatusNotFound {
		t.Fatalf("unknown service: %d", code)
	}

	// Anonymous read is enabled.
	if code, got, _ := call(t, srv, "GET", "/api/v1/deployments/"+id, "", nil); code != 200 || got["id"] != id {
		t.Fatalf("get: %d", code)
	}
	if code, _, _ := call(t, srv, "GET", "/api/v1/deployments/not-a-uuid", "", nil); code != http.StatusNotFound {
		t.Fatalf("bad id: %d", code)
	}
	if code, _, raw := call(t, srv, "GET", "/api/v1/deployments/"+id+"/events", "", nil); code != 200 || !strings.Contains(raw, `"type":"created"`) {
		t.Fatalf("events: %d %s", code, raw)
	}

	// Cancel releases the lock.
	if code, got, _ := call(t, srv, "POST", "/api/v1/deployments/"+id+"/cancel", ciToken, nil); code != 200 || got["status"] != "cancelled" {
		t.Fatalf("cancel: %d %v", code, got)
	}
	if code, _, _ := call(t, srv, "POST", "/api/v1/deployments/"+id+"/cancel", ciToken, nil); code != http.StatusConflict {
		t.Fatalf("cancel twice: %d", code)
	}
	if code, _, _ := call(t, srv, "POST", "/api/v1/deployments", ciToken, body2); code != http.StatusCreated {
		t.Fatalf("after cancel: %d", code)
	}

	// Rollback without history is refused.
	if code, _, _ := call(t, srv, "POST", "/api/v1/rollbacks", ciToken, map[string]string{"service": "api", "environment": "prod"}); code != http.StatusConflict {
		t.Fatalf("rollback without history: %d", code)
	}

	// The status page and metrics render.
	if code, _, raw := call(t, srv, "GET", "/", "", nil); code != 200 || !strings.Contains(raw, "2.0.0") {
		t.Fatalf("index: %d", code)
	}
	if code, _, raw := call(t, srv, "GET", "/ui/deployments/"+id, "", nil); code != 200 || !strings.Contains(raw, "cancelled by token:ci") {
		t.Fatalf("deployment page: %d %s", code, raw)
	}
	_, _, metricsText := call(t, srv, "GET", "/metrics", "", nil)
	for _, want := range []string{`shipyard_queue_depth{status="pending"} 1`, `shipyard_http_requests_total{code="201",route="POST /api/v1/deployments"}`} {
		if !strings.Contains(metricsText, want) {
			t.Errorf("metrics missing %q", want)
		}
	}
	if code, _, _ := call(t, srv, "GET", "/readyz", "", nil); code != 200 {
		t.Fatalf("readyz: %d", code)
	}
}

func TestProtectedEnvironmentNeedsApprovalRole(t *testing.T) {
	srv, _ := newServer(t)
	code, d, raw := call(t, srv, "POST", "/api/v1/deployments", ciToken, map[string]string{"service": "api", "environment": "prod", "version": "1.0"})
	if code != http.StatusCreated || d["approvalRequired"] != true {
		t.Fatalf("create: %d %s", code, raw)
	}
	id := d["id"].(string)
	if code, _, _ := call(t, srv, "POST", "/api/v1/deployments/"+id+"/approve", ciToken, nil); code != http.StatusForbidden {
		t.Fatalf("ci approving: %d", code)
	}
	code, got, raw := call(t, srv, "POST", "/api/v1/deployments/"+id+"/approve", leadToken, nil)
	if code != 200 || got["approvedBy"] != "token:lead" {
		t.Fatalf("approve: %d %s", code, raw)
	}
	if code, _, _ := call(t, srv, "POST", "/api/v1/deployments/"+id+"/approve", leadToken, nil); code != http.StatusConflict {
		t.Fatalf("approve twice: %d", code)
	}
}
