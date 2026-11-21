package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/nvimq/shipyard/internal/config"
	"github.com/nvimq/shipyard/internal/gate"
	"github.com/nvimq/shipyard/internal/metrics"
	"github.com/nvimq/shipyard/internal/state"
	"github.com/nvimq/shipyard/internal/store"
	"github.com/nvimq/shipyard/internal/target"
	tu "github.com/nvimq/shipyard/internal/testutil"
	"github.com/nvimq/shipyard/internal/worker"
)

// fakeProm reports a 50% error ratio for versions containing "bad" and 0.1%
// otherwise.
func fakeProm(t *testing.T) string {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v := "0.001"
		if strings.Contains(r.URL.Query().Get("query"), "bad") {
			v = "0.5"
		}
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[0,%q]}]}}`, v)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

const cfgTemplate = `
database: {url: "unused"}
prometheus: {url: %q}
worker:
  pollInterval: 50ms
  leaseDuration: 2s
  heartbeatInterval: 200ms
  shutdownTimeout: 5s
  retry: {attempts: 3, initial: 10ms, max: 20ms}
targets:
  demo: {type: noop}
  flaky: {type: noop}
environments:
  stage: {}
services:
  api:
    environments:
      stage:
        target: demo
        params:
          failApplyVersions: ["*-crash"]
          failVerifyVersions: ["*-unready"]
        gates:
          - name: error-ratio
            query: 'errors{version="{{ .Version }}"}'
            op: "<"
            threshold: 0.01
            for: 100ms
            interval: 20ms
  web:
    environments:
      stage:
        target: flaky
`

type env struct {
	t       *testing.T
	store   *store.Store
	worker  *worker.Worker
	metrics *metrics.Metrics
	flaky   *flakyTarget
}

func setup(t *testing.T) *env {
	t.Helper()
	pool, _ := tu.NewDB(t)
	cfg, err := config.Parse(fmt.Appendf(nil, cfgTemplate, fakeProm(t)))
	if err != nil {
		t.Fatal(err)
	}
	st := store.New(pool)
	if err := st.SyncCatalog(context.Background(), cfg.ServiceNames(), map[string]bool{"stage": false}); err != nil {
		t.Fatal(err)
	}
	targets, err := target.Build(cfg.Targets)
	if err != nil {
		t.Fatal(err)
	}
	flaky := &flakyTarget{Noop: target.NewNoop()}
	targets["flaky"] = flaky
	m := metrics.New()
	w := worker.New("w-test", cfg, st, targets, gate.New(cfg.Prometheus.URL, time.Second), m, tu.Discard())
	return &env{t: t, store: st, worker: w, metrics: m, flaky: flaky}
}

// deploy creates a deployment, claims it and processes it synchronously.
func (e *env) deploy(service, version string) store.Deployment {
	e.t.Helper()
	ctx := context.Background()
	d, _, err := e.store.CreateDeployment(ctx, store.NewDeployment{Service: service, Environment: "stage", Version: version, RequestedBy: "test"})
	if err != nil {
		e.t.Fatal(err)
	}
	claimed, err := e.store.Claim(ctx, e.worker.ID, 2*time.Second)
	if err != nil || claimed == nil || claimed.ID != d.ID {
		e.t.Fatalf("claim: %+v %v", claimed, err)
	}
	e.worker.Process(ctx, *claimed)
	got, err := e.store.GetDeployment(ctx, d.ID)
	if err != nil {
		e.t.Fatal(err)
	}
	return got
}

func (e *env) events(id string) string {
	e.t.Helper()
	evs, err := e.store.Events(context.Background(), id, 0, 0)
	if err != nil {
		e.t.Fatal(err)
	}
	var b strings.Builder
	for _, ev := range evs {
		fmt.Fprintf(&b, "[%s] %s\n", ev.Type, ev.Message)
	}
	return b.String()
}

func TestHappyPathThenGateBreachRollsBack(t *testing.T) {
	e := setup(t)

	good := e.deploy("api", "1.0.0")
	if good.Status != state.Succeeded {
		t.Fatalf("1.0.0: %s %s\n%s", good.Status, good.Reason, e.events(good.ID))
	}
	if !strings.Contains(e.events(good.ID), "[gate] gate error-ratio: passed") {
		t.Errorf("gate pass not audited:\n%s", e.events(good.ID))
	}

	bad := e.deploy("api", "1.1.0-bad")
	if bad.Status != state.RolledBack || !strings.Contains(bad.Reason, "gate error-ratio failed") {
		t.Fatalf("1.1.0-bad: %s %q\n%s", bad.Status, bad.Reason, e.events(bad.ID))
	}
	if bad.PreviousVersion != "1.0.0" {
		t.Errorf("previous version = %q", bad.PreviousVersion)
	}
	evs := e.events(bad.ID)
	for _, want := range []string{"running → verifying", "verifying → rolling_back", "noop: restored 1.0.0", "rolling_back → rolled_back"} {
		if !strings.Contains(evs, want) {
			t.Errorf("events missing %q:\n%s", want, evs)
		}
	}

	if cur, _ := e.store.CurrentVersion(context.Background(), "api", "stage"); cur != "1.0.0" {
		t.Errorf("current version after rollback = %s", cur)
	}
	if n := testutil.ToFloat64(e.metrics.DeploymentsTotal.WithLabelValues("api", "stage", "rolled_back")); n != 1 {
		t.Errorf("rolled_back counter = %v", n)
	}
	if n := testutil.ToFloat64(e.metrics.GateEvaluations.WithLabelValues("api", "stage", "fail")); n != 1 {
		t.Errorf("gate fail counter = %v", n)
	}
}

func TestFailuresWithoutAndWithRollbackTarget(t *testing.T) {
	e := setup(t)

	// First deployment fails: nothing to roll back to.
	first := e.deploy("api", "0.1-crash")
	if first.Status != state.Failed || !strings.Contains(first.Reason, "no previous version") {
		t.Fatalf("first: %s %q", first.Status, first.Reason)
	}

	if d := e.deploy("api", "1.0"); d.Status != state.Succeeded {
		t.Fatalf("1.0: %s %s", d.Status, d.Reason)
	}
	// Target verification failure rolls back.
	unready := e.deploy("api", "1.1-unready")
	if unready.Status != state.RolledBack || !strings.Contains(unready.Reason, "verify") {
		t.Fatalf("unready: %s %q", unready.Status, unready.Reason)
	}
}

// flakyTarget fails Apply transiently a configurable number of times.
type flakyTarget struct {
	*target.Noop
	transientFailures atomic.Int32
	rollbackErr       error
	applyErr          error
}

func (f *flakyTarget) Apply(ctx context.Context, req target.Request) error {
	if f.transientFailures.Add(-1) >= 0 {
		return target.Transient(errors.New("connection refused"))
	}
	if f.applyErr != nil {
		return f.applyErr
	}
	return f.Noop.Apply(ctx, req)
}

func (f *flakyTarget) Rollback(ctx context.Context, req target.Request, rb json.RawMessage) error {
	if f.rollbackErr != nil {
		return f.rollbackErr
	}
	return f.Noop.Rollback(ctx, req, rb)
}

func TestTransientErrorsAreRetried(t *testing.T) {
	e := setup(t)
	e.flaky.transientFailures.Store(2)
	d := e.deploy("web", "1.0")
	if d.Status != state.Succeeded {
		t.Fatalf("status %s %s\n%s", d.Status, d.Reason, e.events(d.ID))
	}
	if n := testutil.ToFloat64(e.metrics.TargetRetries.WithLabelValues("flaky", "apply")); n != 2 {
		t.Errorf("retries = %v", n)
	}

	// More transient failures than attempts: the step fails and rolls back.
	e.flaky.transientFailures.Store(10)
	d = e.deploy("web", "2.0")
	if d.Status != state.RolledBack {
		t.Fatalf("status %s %s", d.Status, d.Reason)
	}
}

func TestRollbackFailureEndsFailed(t *testing.T) {
	e := setup(t)
	if d := e.deploy("web", "1.0"); d.Status != state.Succeeded {
		t.Fatal(d.Status)
	}
	e.flaky.applyErr = errors.New("chart render error")
	e.flaky.rollbackErr = errors.New("cluster on fire")
	d := e.deploy("web", "2.0")
	if d.Status != state.Failed || !strings.Contains(d.Reason, "rollback failed: cluster on fire") {
		t.Fatalf("status %s %q", d.Status, d.Reason)
	}
}

func TestRunResumesDeploymentOfCrashedWorker(t *testing.T) {
	e := setup(t)
	ctx := context.Background()

	if d := e.deploy("api", "1.0"); d.Status != state.Succeeded {
		t.Fatal(d.Status)
	}
	d, _, err := e.store.CreateDeployment(ctx, store.NewDeployment{Service: "api", Environment: "stage", Version: "2.0", RequestedBy: "test"})
	if err != nil {
		t.Fatal(err)
	}
	// A worker claims it, records its plan, applies, and dies in verifying.
	if c, err := e.store.Claim(ctx, "dead-worker", 300*time.Millisecond); err != nil || c == nil {
		t.Fatalf("claim: %v %v", c, err)
	}
	if err := e.store.SaveTargetState(ctx, d.ID, "dead-worker", json.RawMessage(`{"version":"1.0"}`), "1.0"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.store.Transition(ctx, d.ID, store.Change{Event: state.EventApplied, Owner: "dead-worker"}); err != nil {
		t.Fatal(err)
	}

	// A healthy worker loop picks it up after the lease expires and finishes it.
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error)
	go func() { done <- e.worker.Run(runCtx) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()

	deadline := time.Now().Add(10 * time.Second)
	for {
		got, err := e.store.GetDeployment(ctx, d.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status.Terminal() {
			if got.Status != state.Succeeded || got.Attempts != 2 {
				t.Fatalf("status %s attempts %d\n%s", got.Status, got.Attempts, e.events(d.ID))
			}
			if evs := e.events(d.ID); !strings.Contains(evs, "claimed by w-test (attempt 2, status verifying)") {
				t.Fatalf("resume not audited:\n%s", evs)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("not finished: %s\n%s", got.Status, e.events(d.ID))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestShutdownReleasesInterruptedDeployment(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	// Exceed the worker's shutdown timeout so the deployment is interrupted.
	slowCfg := `
database: {url: "unused"}
worker: {pollInterval: 20ms, leaseDuration: 10s, heartbeatInterval: 1s, shutdownTimeout: 100ms}
targets: {demo: {type: noop}}
environments: {stage: {}}
services: {api: {environments: {stage: {target: demo, params: {delay: 1h}}}}}
`
	cfg, err := config.Parse([]byte(slowCfg))
	if err != nil {
		t.Fatal(err)
	}
	targets, _ := target.Build(cfg.Targets)
	w := worker.New("w-slow", cfg, e.store, targets, gate.New("http://unused", time.Second), metrics.New(), tu.Discard())

	d, _, err := e.store.CreateDeployment(ctx, store.NewDeployment{Service: "api", Environment: "stage", Version: "1", RequestedBy: "test"})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error)
	go func() { done <- w.Run(runCtx) }()

	for {
		got, _ := e.store.GetDeployment(ctx, d.ID)
		if got.LeaseOwner == "w-slow" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not stop")
	}
	got, _ := e.store.GetDeployment(ctx, d.ID)
	if got.Status != state.Running || got.LeaseExpiresAt == nil || got.LeaseExpiresAt.After(time.Now()) {
		t.Fatalf("interrupted deployment not released: %s lease=%v", got.Status, got.LeaseExpiresAt)
	}
	// Another worker can claim it immediately.
	if c, err := e.store.Claim(ctx, "w-next", time.Minute); err != nil || c == nil || c.ID != d.ID {
		t.Fatalf("reclaim: %v %v", c, err)
	}
}
