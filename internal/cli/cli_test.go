package cli_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nvimq/shipyard/internal/api"
	"github.com/nvimq/shipyard/internal/auth"
	"github.com/nvimq/shipyard/internal/cli"
	"github.com/nvimq/shipyard/internal/config"
	"github.com/nvimq/shipyard/internal/gate"
	"github.com/nvimq/shipyard/internal/metrics"
	"github.com/nvimq/shipyard/internal/store"
	"github.com/nvimq/shipyard/internal/target"
	"github.com/nvimq/shipyard/internal/testutil"
	"github.com/nvimq/shipyard/internal/worker"
)

// TestCLIAgainstRunningSystem runs the real API, a worker and the CLI
// in-process: the same path a GitLab job takes.
func TestCLIAgainstRunningSystem(t *testing.T) {
	pool, _ := testutil.NewDB(t)
	prom := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v := "0"
		if strings.Contains(r.URL.Query().Get("query"), "broken") {
			v = "0.4"
		}
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[0,%q]}]}}`, v)
	}))
	defer prom.Close()

	cfg, err := config.Parse(fmt.Appendf(nil, `
database: {url: unused}
prometheus: {url: %q}
auth:
  anonymousRead: true
  tokens: [{name: ci, sha256: %s, roles: [deploy]}]
worker: {pollInterval: 50ms, heartbeatInterval: 200ms, leaseDuration: 5s}
targets: {demo: {type: noop}}
environments: {stage: {}}
services:
  hello:
    environments:
      stage:
        target: demo
        params: {delay: 100ms}
        gates:
          - {name: errors, query: 'err{version="{{ .Version }}"}', op: "<", threshold: 0.05, for: 100ms, interval: 50ms}
`, prom.URL, auth.HashToken("t0ken")))
	if err != nil {
		t.Fatal(err)
	}
	st := store.New(pool)
	ctx := context.Background()
	if err := st.SyncCatalog(ctx, cfg.ServiceNames(), map[string]bool{"stage": false}); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(api.New(cfg, st, auth.New(ctx, cfg.Auth), metrics.New(), testutil.Discard()).Handler())
	defer srv.Close()

	targets, _ := target.Build(cfg.Targets)
	w := worker.New("cli-test", cfg, st, targets, gate.New(prom.URL, time.Second), metrics.New(), testutil.Discard())
	wctx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { _ = w.Run(wctx); close(done) }()
	defer func() { stop(); <-done }()

	t.Setenv("SHIPYARD_URL", srv.URL)
	t.Setenv("SHIPYARD_TOKEN", "t0ken")
	t.Setenv("CI_JOB_ID", "")
	t.Setenv("GITHUB_RUN_ID", "")
	run := func(args ...string) (int, string) {
		var out bytes.Buffer
		code := cli.Execute(ctx, "test", args, &out, &out)
		return code, out.String()
	}

	code, out := run("deploy", "--service", "hello", "--env", "stage", "--version", "1.0.0", "--wait", "--poll", "50ms")
	if code != cli.ExitOK || !strings.Contains(out, "succeeded") || !strings.Contains(out, "gate errors: passed") {
		t.Fatalf("deploy 1.0.0: exit %d\n%s", code, out)
	}

	code, out = run("deploy", "--service", "hello", "--env", "stage", "--version", "1.1.0-broken", "--wait", "--poll", "50ms")
	if code != cli.ExitFailed || !strings.Contains(out, "rolled_back") || !strings.Contains(out, "restored 1.0.0") {
		t.Fatalf("deploy broken: exit %d\n%s", code, out)
	}

	code, out = run("deploy", "--service", "hello", "--env", "stage", "--version", "1.2.0", "--wait", "--poll", "50ms")
	if code != cli.ExitOK {
		t.Fatalf("deploy 1.2.0: exit %d\n%s", code, out)
	}
	code, out = run("rollback", "--service", "hello", "--env", "stage", "--wait", "--poll", "50ms")
	if code != cli.ExitOK || !strings.Contains(out, "hello 1.0.0 → stage") {
		t.Fatalf("rollback: exit %d\n%s", code, out)
	}

	code, out = run("status")
	if code != cli.ExitOK || !strings.Contains(out, "hello    stage  demo    1.0.0") || !strings.Contains(out, "rolled_back") {
		t.Fatalf("status: exit %d\n%s", code, out)
	}

	t.Setenv("SHIPYARD_TOKEN", "wrong")
	if code, out := run("deploy", "--service", "hello", "--env", "stage", "--version", "9"); code != cli.ExitError || !strings.Contains(out, "401") {
		t.Fatalf("bad token: exit %d\n%s", code, out)
	}
	if code, _ := run("deploy", "--service", "hello"); code != cli.ExitError {
		t.Fatalf("missing flags: exit %d", code)
	}
}

func TestHashToken(t *testing.T) {
	var out bytes.Buffer
	if code := cli.Execute(context.Background(), "test", []string{"hash-token", "abc"}, &out, &out); code != 0 {
		t.Fatal(out.String())
	}
	if got := strings.TrimSpace(out.String()); got != auth.HashToken("abc") {
		t.Fatalf("got %q", got)
	}
}
