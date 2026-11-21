package target

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nvimq/shipyard/internal/config"
)

type logBuf struct {
	mu    sync.Mutex
	lines []string
}

func (l *logBuf) log(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, s)
}

func (l *logBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n")
}

func TestNoop(t *testing.T) {
	ctx := context.Background()
	n := NewNoop()
	req := Request{Version: "2.0-bad", CurrentVersion: "1.0", Params: map[string]any{
		"failVerifyVersions": []any{"*-bad"},
	}}
	plan, err := n.Plan(ctx, req)
	if err != nil || plan.Rollback == nil {
		t.Fatalf("plan: %+v %v", plan, err)
	}
	if err := n.Apply(ctx, req); err != nil {
		t.Fatal(err)
	}
	if err := n.Verify(ctx, req); err == nil {
		t.Fatal("verify should fail for *-bad")
	}
	if err := n.Rollback(ctx, req, plan.Rollback); err != nil {
		t.Fatal(err)
	}
	req.CurrentVersion = ""
	if plan, _ := n.Plan(ctx, req); plan.Rollback != nil {
		t.Fatal("first deployment must have nothing to roll back to")
	}
}

func TestTransient(t *testing.T) {
	base := errors.New("boom")
	if IsTransient(base) {
		t.Fatal("plain error reported transient")
	}
	wrapped := errors.Join(errors.New("ctx"), Transient(base))
	if !IsTransient(wrapped) || !errors.Is(wrapped, base) {
		t.Fatal("wrapped transient not detected")
	}
	if Transient(nil) != nil {
		t.Fatal("Transient(nil) != nil")
	}
	if IsTransient(classifyKube(context.DeadlineExceeded)) {
		t.Fatal("helm wait timeout must not be transient")
	}
	if !IsTransient(classifyKube(errors.New("dial tcp 10.0.0.1:6443: connect: connection refused"))) {
		t.Fatal("connection refused must be transient")
	}
}

func TestWithVersion(t *testing.T) {
	in := map[string]any{"image": map[string]any{"repository": "nginx"}, "replicas": 2}
	out, err := withVersion(in, "image.tag", "1.2.3")
	if err != nil {
		t.Fatal(err)
	}
	if lookup(out, "image.tag") != "1.2.3" || lookup(out, "image.repository") != "nginx" {
		t.Fatalf("out = %v", out)
	}
	if _, ok := in["image"].(map[string]any)["tag"]; ok {
		t.Fatal("input values mutated")
	}
	if _, err := withVersion(in, "replicas.tag", "1"); err == nil {
		t.Fatal("expected error when path crosses a scalar")
	}
	if out, _ := withVersion(nil, "version", "9"); out["version"] != "9" {
		t.Fatalf("top-level key: %v", out)
	}
}

// fakeAnsible writes a script standing in for ansible-playbook: it prints its
// arguments and extra vars and exits with $FAKE_EXIT.
func fakeAnsible(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ansible-playbook")
	script := `#!/bin/sh
echo "args: $*"
for a in "$@"; do case "$a" in @*) echo "vars: $(cat "${a#@}")";; esac; done
[ -n "$FAKE_SLEEP" ] && sleep "$FAKE_SLEEP"
exit "${FAKE_EXIT:-0}"
`
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestAnsible(t *testing.T) {
	bin := fakeAnsible(t)
	ctx := context.Background()
	newTarget := func(env map[string]string, timeout time.Duration) *Ansible {
		return NewAnsible(config.AnsibleTarget{Binary: bin, Inventory: "hosts.ini", Timeout: timeout, Env: env})
	}
	var log logBuf
	req := Request{
		DeploymentID: "d1", Service: "shop", Environment: "prod", Version: "2.0", CurrentVersion: "1.0",
		Params: map[string]any{"playbook": "iis.yml", "limit": "web*", "tags": []any{"deploy"}, "extraVars": map[string]any{"app_pool": "Shop"}},
		Log:    log.log,
	}

	a := newTarget(nil, time.Minute)
	plan, err := a.Plan(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Apply(ctx, req); err != nil {
		t.Fatalf("apply: %v\n%s", err, log.String())
	}
	out := log.String()
	for _, want := range []string{"-i hosts.ini", "--limit web*", "--tags deploy", "iis.yml", `"shipyard_version":"2.0"`, `"app_pool":"Shop"`, `"shipyard_action":"deploy"`} {
		if !strings.Contains(out, want) {
			t.Errorf("log missing %q:\n%s", want, out)
		}
	}

	log = logBuf{}
	req.Log = log.log
	if err := a.Rollback(ctx, req, plan.Rollback); err != nil {
		t.Fatal(err)
	}
	if out := log.String(); !strings.Contains(out, `"shipyard_version":"1.0"`) || !strings.Contains(out, `"shipyard_action":"rollback"`) {
		t.Errorf("rollback did not use previous version:\n%s", out)
	}

	// No verify playbook: Verify is a no-op.
	if err := a.Verify(ctx, req); err != nil {
		t.Fatal(err)
	}

	unreachable := newTarget(map[string]string{"FAKE_EXIT": "3"}, time.Minute)
	if err := unreachable.Apply(ctx, req); !IsTransient(err) {
		t.Fatalf("exit 3 should be transient, got %v", err)
	}
	failed := newTarget(map[string]string{"FAKE_EXIT": "2"}, time.Minute)
	if err := failed.Apply(ctx, req); err == nil || IsTransient(err) {
		t.Fatalf("exit 2 should be permanent, got %v", err)
	}
	slow := newTarget(map[string]string{"FAKE_SLEEP": "5"}, 300*time.Millisecond)
	start := time.Now()
	if err := slow.Apply(ctx, req); err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected timeout, got %v", err)
	}
	if time.Since(start) > 4*time.Second {
		t.Fatal("timeout did not kill the playbook")
	}

	if _, err := a.Plan(ctx, Request{Params: map[string]any{}}); err == nil {
		t.Fatal("missing playbook accepted")
	}
	var rb ansibleRollback
	if err := json.Unmarshal(plan.Rollback, &rb); err != nil || rb.Version != "1.0" {
		t.Fatalf("rollback state %s", plan.Rollback)
	}
}

func TestBuild(t *testing.T) {
	targets, err := Build(map[string]config.Target{
		"a": {Type: config.TargetNoop},
		"b": {Type: config.TargetHelm, Helm: &config.HelmTarget{}},
		"c": {Type: config.TargetAnsible, Ansible: &config.AnsibleTarget{Inventory: "x"}},
	})
	if err != nil || len(targets) != 3 {
		t.Fatalf("%v %v", targets, err)
	}
	if _, err := Build(map[string]config.Target{"x": {Type: "ftp"}}); err == nil {
		t.Fatal("unknown type accepted")
	}
}
