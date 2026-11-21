package config

import (
	"strings"
	"testing"
	"time"
)

const valid = `
database:
  url: postgres://localhost/shipyard
auth:
  tokens:
    - name: ci
      sha256: 2a97516c354b68848cdbd8f54a226a0a55b21ed138e207ad6c5cbb9c00aa5aea
      roles: [deploy]
prometheus:
  url: http://prometheus:9090
targets:
  stage-cluster:
    type: helm
    helm:
      context: kind-stage
  iis:
    type: ansible
    ansible:
      inventory: inventory.ini
  demo:
    type: noop
environments:
  stage: {}
  prod:
    protected: true
services:
  hello:
    environments:
      stage:
        target: stage-cluster
        params:
          chart: ./charts/hello
        gates:
          - name: error-ratio
            query: 'sum(rate(errors_total{job="{{ .Service }}"}[1m]))'
            op: "<"
            threshold: 0.01
            for: 2m
      prod:
        target: demo
`

func TestParseValidAppliesDefaults(t *testing.T) {
	cfg, err := Parse([]byte(valid))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.Listen != ":8080" || cfg.Worker.LeaseDuration != time.Minute {
		t.Errorf("defaults not applied: %+v %+v", cfg.Server, cfg.Worker)
	}
	if got := cfg.Targets["stage-cluster"].Helm.Timeout; got != 5*time.Minute {
		t.Errorf("helm timeout default = %s", got)
	}
	if got := cfg.Targets["iis"].Ansible.Binary; got != "ansible-playbook" {
		t.Errorf("ansible binary default = %q", got)
	}
	b, ok := cfg.Binding("hello", "stage")
	if !ok {
		t.Fatal("binding hello/stage missing")
	}
	if g := b.Gates[0]; g.Interval != 15*time.Second || g.OnNoData != "fail" || g.For != 2*time.Minute {
		t.Errorf("gate defaults wrong: %+v", g)
	}
	if !cfg.Environments["prod"].Protected {
		t.Error("prod should be protected")
	}
	if got := strings.Join(cfg.ServiceNames(), ","); got != "hello" {
		t.Errorf("ServiceNames = %s", got)
	}
}

func TestEnvOverrides(t *testing.T) {
	t.Setenv("SHIPYARD_DATABASE_URL", "postgres://override/db")
	t.Setenv("SHIPYARD_WORKER_CONCURRENCY", "7")
	cfg, err := Parse([]byte(valid))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Database.URL != "postgres://override/db" || cfg.Worker.Concurrency != 7 {
		t.Errorf("overrides not applied: %q %d", cfg.Database.URL, cfg.Worker.Concurrency)
	}
}

func TestValidationErrors(t *testing.T) {
	tests := []struct {
		name    string
		replace [2]string
		want    string
	}{
		{"unknown field", [2]string{"protected: true", "protectd: true"}, "field protectd not found"},
		{"unknown target ref", [2]string{"target: demo", "target: nope"}, `unknown target "nope"`},
		{"bad op", [2]string{`op: "<"`, `op: "=~"`}, "op \"=~\" must be one of"},
		{"bad token hash", [2]string{"sha256: 2a97", "sha256: zz97"}, "sha256 must be 64 hex"},
		{"unknown role", [2]string{"roles: [deploy]", "roles: [root]"}, `unknown role "root"`},
		{"unknown type", [2]string{"type: noop", "type: ftp"}, `unknown type "ftp"`},
		{"ansible without inventory", [2]string{"inventory: inventory.ini", "binary: x"}, "ansible.inventory is required"},
		{"unknown env", [2]string{"      prod:\n        target: demo", "      qa:\n        target: demo"}, "environments.qa: unknown environment"},
		{"no database", [2]string{"url: postgres://localhost/shipyard", "url: \"\""}, "database.url is required"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			doc := strings.Replace(valid, tt.replace[0], tt.replace[1], 1)
			if doc == valid {
				t.Fatalf("replacement %q not found", tt.replace[0])
			}
			_, err := Parse([]byte(doc))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want containing %q", err, tt.want)
			}
		})
	}
}

func TestHeartbeatMustBeShorterThanLease(t *testing.T) {
	doc := valid + "worker:\n  leaseDuration: 10s\n  heartbeatInterval: 10s\n"
	if _, err := Parse([]byte(doc)); err == nil || !strings.Contains(err.Error(), "heartbeatInterval") {
		t.Fatalf("err = %v", err)
	}
}

// The configs shipped in the repository must stay valid.
func TestShippedConfigsLoad(t *testing.T) {
	for _, path := range []string{"../../examples/shipyard.yaml", "../../deploy/compose/shipyard.yaml"} {
		cfg, err := Load(path)
		if err != nil {
			t.Errorf("%s: %v", path, err)
			continue
		}
		if len(cfg.Services) == 0 {
			t.Errorf("%s: no services", path)
		}
	}
}
