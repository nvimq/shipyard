// Package config loads and validates the shipyard YAML configuration.
//
// One file describes everything the control plane needs: where the database
// is, who may call the API, which targets (clusters, inventories) exist, and
// how each service is deployed to each environment, including health gates.
// Server and worker read the same file.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// Config is the root of shipyard.yaml.
type Config struct {
	Server       Server                 `yaml:"server"`
	Database     Database               `yaml:"database"`
	Auth         Auth                   `yaml:"auth"`
	Worker       Worker                 `yaml:"worker"`
	Prometheus   Prometheus             `yaml:"prometheus"`
	Targets      map[string]Target      `yaml:"targets"`
	Environments map[string]Environment `yaml:"environments"`
	Services     map[string]Service     `yaml:"services"`
}

// Server configures the API process.
type Server struct {
	Listen          string        `yaml:"listen"`
	ShutdownTimeout time.Duration `yaml:"shutdownTimeout"`
}

// Database configures the PostgreSQL connection.
type Database struct {
	URL string `yaml:"url"`
}

// Auth configures API authentication.
type Auth struct {
	// AnonymousRead allows unauthenticated GET requests (status page, read API).
	AnonymousRead bool `yaml:"anonymousRead"`
	// Tokens are static bearer tokens, stored as hex SHA-256 hashes.
	Tokens []Token `yaml:"tokens"`
	// OIDC enables JWT bearer tokens, e.g. GitLab CI id_tokens.
	OIDC *OIDC `yaml:"oidc"`
}

// Role is a permission granted to a principal.
type Role string

// Roles.
const (
	RoleDeploy  Role = "deploy"
	RoleApprove Role = "approve"
)

// Token is a static API token.
type Token struct {
	Name   string `yaml:"name"`
	SHA256 string `yaml:"sha256"`
	Roles  []Role `yaml:"roles"`
}

// OIDC configures JWT verification against a JWKS endpoint.
type OIDC struct {
	Issuer   string `yaml:"issuer"`
	JWKSURL  string `yaml:"jwksURL"`
	Audience string `yaml:"audience"`
	// Roles granted to every valid token.
	Roles []Role `yaml:"roles"`
	// AllowedProjects restricts GitLab project_path claims (path.Match globs).
	// Empty allows every project of the issuer.
	AllowedProjects []string `yaml:"allowedProjects"`
	// SubjectClaim names the claim used as principal name (default "sub").
	SubjectClaim string `yaml:"subjectClaim"`
}

// Worker configures the deployment worker.
type Worker struct {
	Concurrency       int           `yaml:"concurrency"`
	PollInterval      time.Duration `yaml:"pollInterval"`
	LeaseDuration     time.Duration `yaml:"leaseDuration"`
	HeartbeatInterval time.Duration `yaml:"heartbeatInterval"`
	// MaxAttempts bounds how often a deployment is re-claimed after its
	// worker lost the lease (crash, network partition).
	MaxAttempts int `yaml:"maxAttempts"`
	// MetricsListen is the address of the worker's /metrics and /healthz.
	MetricsListen   string        `yaml:"metricsListen"`
	ShutdownTimeout time.Duration `yaml:"shutdownTimeout"`
	Retry           Retry         `yaml:"retry"`
}

// Retry configures exponential backoff for transient target errors.
type Retry struct {
	Attempts int           `yaml:"attempts"`
	Initial  time.Duration `yaml:"initial"`
	Max      time.Duration `yaml:"max"`
}

// Prometheus configures the health-gate data source.
type Prometheus struct {
	URL     string        `yaml:"url"`
	Timeout time.Duration `yaml:"timeout"`
}

// Target types.
const (
	TargetHelm    = "helm"
	TargetAnsible = "ansible"
	TargetNoop    = "noop"
)

// Target is a place deployments go to: a cluster, an inventory.
type Target struct {
	Type    string         `yaml:"type"`
	Helm    *HelmTarget    `yaml:"helm"`
	Ansible *AnsibleTarget `yaml:"ansible"`
}

// HelmTarget is a Kubernetes cluster reached through Helm.
type HelmTarget struct {
	// Kubeconfig path; empty uses in-cluster config or $KUBECONFIG.
	Kubeconfig string `yaml:"kubeconfig"`
	Context    string `yaml:"context"`
	// Timeout for helm --wait (default 5m).
	Timeout time.Duration `yaml:"timeout"`
}

// AnsibleTarget is a set of hosts reached through ansible-playbook.
type AnsibleTarget struct {
	// Binary is the ansible-playbook executable (default "ansible-playbook").
	Binary    string `yaml:"binary"`
	Inventory string `yaml:"inventory"`
	// Timeout per playbook run (default 30m).
	Timeout time.Duration `yaml:"timeout"`
	// Env adds environment variables to the playbook process.
	Env map[string]string `yaml:"env"`
}

// Environment is a stage like review, stage or prod.
type Environment struct {
	// Protected environments need an approval before a deployment starts.
	Protected bool `yaml:"protected"`
}

// Service is a deployable unit.
type Service struct {
	// Environments maps environment name to how the service deploys there.
	Environments map[string]Binding `yaml:"environments"`
}

// Binding says how a service is deployed into one environment.
type Binding struct {
	Target string `yaml:"target"`
	// Params are target specific (chart, release, playbook, ...).
	Params map[string]any `yaml:"params"`
	Gates  []Gate         `yaml:"gates"`
}

// Gate is a Prometheus health check evaluated after Apply.
type Gate struct {
	Name string `yaml:"name"`
	// Query is a PromQL expression; it may use {{ .Service }}, {{ .Environment }}
	// and {{ .Version }}. Every returned sample must satisfy Op Threshold.
	Query     string  `yaml:"query"`
	Op        string  `yaml:"op"`
	Threshold float64 `yaml:"threshold"`
	// InitialDelay waits before the first evaluation (metrics warm-up).
	InitialDelay time.Duration `yaml:"initialDelay"`
	// For is how long the condition must hold; Interval is the sampling period.
	For      time.Duration `yaml:"for"`
	Interval time.Duration `yaml:"interval"`
	// OnNoData is "fail" (default) or "pass".
	OnNoData string `yaml:"onNoData"`
}

// Gate operators.
var gateOps = []string{"<", "<=", ">", ">=", "==", "!="}

var nameRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// Load reads, parses, applies environment overrides and defaults to, and
// validates the file at path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path) //nolint:gosec // the operator chooses the config path
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	cfg, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	return cfg, nil
}

// Parse is Load without the file read; os environment overrides still apply.
func Parse(data []byte) (*Config, error) {
	var cfg Config
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("parse: %w", err)
	}
	if err := cfg.applyEnv(os.LookupEnv); err != nil {
		return nil, err
	}
	cfg.setDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// applyEnv lets deployment-specific values (secrets, addresses) come from the
// environment so the same file works in compose, CI and Kubernetes.
func (c *Config) applyEnv(lookup func(string) (string, bool)) error {
	if v, ok := lookup("SHIPYARD_DATABASE_URL"); ok {
		c.Database.URL = v
	}
	if v, ok := lookup("SHIPYARD_LISTEN"); ok {
		c.Server.Listen = v
	}
	if v, ok := lookup("SHIPYARD_PROMETHEUS_URL"); ok {
		c.Prometheus.URL = v
	}
	if v, ok := lookup("SHIPYARD_WORKER_METRICS_LISTEN"); ok {
		c.Worker.MetricsListen = v
	}
	if v, ok := lookup("SHIPYARD_WORKER_CONCURRENCY"); ok {
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("SHIPYARD_WORKER_CONCURRENCY: %w", err)
		}
		c.Worker.Concurrency = n
	}
	return nil
}

func (c *Config) setDefaults() {
	setDefault(&c.Server.Listen, ":8080")
	setDefault(&c.Server.ShutdownTimeout, 15*time.Second)
	setDefault(&c.Worker.Concurrency, 2)
	setDefault(&c.Worker.PollInterval, 2*time.Second)
	setDefault(&c.Worker.LeaseDuration, 60*time.Second)
	setDefault(&c.Worker.HeartbeatInterval, 15*time.Second)
	setDefault(&c.Worker.MaxAttempts, 3)
	setDefault(&c.Worker.MetricsListen, ":9091")
	setDefault(&c.Worker.ShutdownTimeout, 5*time.Minute)
	setDefault(&c.Worker.Retry.Attempts, 4)
	setDefault(&c.Worker.Retry.Initial, 2*time.Second)
	setDefault(&c.Worker.Retry.Max, 30*time.Second)
	setDefault(&c.Prometheus.Timeout, 10*time.Second)
	if c.Auth.OIDC != nil {
		setDefault(&c.Auth.OIDC.SubjectClaim, "sub")
	}
	for name, t := range c.Targets {
		switch {
		case t.Helm != nil:
			setDefault(&t.Helm.Timeout, 5*time.Minute)
		case t.Ansible != nil:
			setDefault(&t.Ansible.Binary, "ansible-playbook")
			setDefault(&t.Ansible.Timeout, 30*time.Minute)
		}
		c.Targets[name] = t
	}
	for sname, svc := range c.Services {
		for ename, b := range svc.Environments {
			for i := range b.Gates {
				g := &b.Gates[i]
				setDefault(&g.Interval, 15*time.Second)
				setDefault(&g.OnNoData, "fail")
			}
			svc.Environments[ename] = b
		}
		c.Services[sname] = svc
	}
}

func setDefault[T comparable](p *T, v T) {
	var zero T
	if *p == zero {
		*p = v
	}
}

// Validate reports every problem in the configuration at once.
func (c *Config) Validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if c.Database.URL == "" {
		add("database.url is required (or set SHIPYARD_DATABASE_URL)")
	}
	if c.Worker.HeartbeatInterval >= c.Worker.LeaseDuration {
		add("worker.heartbeatInterval (%s) must be shorter than worker.leaseDuration (%s)", c.Worker.HeartbeatInterval, c.Worker.LeaseDuration)
	}
	if c.Worker.Concurrency < 1 {
		add("worker.concurrency must be >= 1")
	}
	for i, t := range c.Auth.Tokens {
		if t.Name == "" {
			add("auth.tokens[%d]: name is required", i)
		}
		if len(t.SHA256) != 64 || strings.Trim(strings.ToLower(t.SHA256), "0123456789abcdef") != "" {
			add("auth.tokens[%d] (%s): sha256 must be 64 hex characters", i, t.Name)
		}
		errs = append(errs, validateRoles(fmt.Sprintf("auth.tokens[%d]", i), t.Roles)...)
	}
	if o := c.Auth.OIDC; o != nil {
		if o.Issuer == "" || o.JWKSURL == "" || o.Audience == "" {
			add("auth.oidc: issuer, jwksURL and audience are required")
		}
		errs = append(errs, validateRoles("auth.oidc", o.Roles)...)
	}

	for name, t := range c.Targets {
		if !nameRE.MatchString(name) {
			add("targets.%s: invalid name", name)
		}
		set := 0
		if t.Helm != nil {
			set++
		}
		if t.Ansible != nil {
			set++
		}
		switch t.Type {
		case TargetHelm:
			if t.Helm == nil || set != 1 {
				add("targets.%s: type helm requires exactly the helm block", name)
			}
		case TargetAnsible:
			if t.Ansible == nil || set != 1 {
				add("targets.%s: type ansible requires exactly the ansible block", name)
			} else if t.Ansible.Inventory == "" {
				add("targets.%s: ansible.inventory is required", name)
			}
		case TargetNoop:
			if set != 0 {
				add("targets.%s: type noop takes no settings block", name)
			}
		default:
			add("targets.%s: unknown type %q (want helm, ansible or noop)", name, t.Type)
		}
	}

	for name := range c.Environments {
		if !nameRE.MatchString(name) {
			add("environments.%s: invalid name", name)
		}
	}

	for sname, svc := range c.Services {
		if !nameRE.MatchString(sname) {
			add("services.%s: invalid name", sname)
		}
		if len(svc.Environments) == 0 {
			add("services.%s: at least one environment is required", sname)
		}
		for ename, b := range svc.Environments {
			p := fmt.Sprintf("services.%s.environments.%s", sname, ename)
			if _, ok := c.Environments[ename]; !ok {
				add("%s: unknown environment", p)
			}
			if _, ok := c.Targets[b.Target]; !ok {
				add("%s: unknown target %q", p, b.Target)
			}
			if len(b.Gates) > 0 && c.Prometheus.URL == "" {
				add("%s: gates need prometheus.url", p)
			}
			for i, g := range b.Gates {
				gp := fmt.Sprintf("%s.gates[%d]", p, i)
				if g.Name == "" || g.Query == "" {
					add("%s: name and query are required", gp)
				}
				if !slices.Contains(gateOps, g.Op) {
					add("%s: op %q must be one of %v", gp, g.Op, gateOps)
				}
				if g.Interval <= 0 || g.For < 0 || g.InitialDelay < 0 {
					add("%s: interval must be > 0, for and initialDelay >= 0", gp)
				}
				if g.OnNoData != "fail" && g.OnNoData != "pass" {
					add("%s: onNoData must be fail or pass", gp)
				}
			}
		}
	}
	return errors.Join(errs...)
}

func validateRoles(prefix string, roles []Role) []error {
	var errs []error
	for _, r := range roles {
		if r != RoleDeploy && r != RoleApprove {
			errs = append(errs, fmt.Errorf("%s: unknown role %q", prefix, r))
		}
	}
	return errs
}

// Binding returns how service deploys to env.
func (c *Config) Binding(service, env string) (Binding, bool) {
	svc, ok := c.Services[service]
	if !ok {
		return Binding{}, false
	}
	b, ok := svc.Environments[env]
	return b, ok
}

// ServiceNames returns service names sorted.
func (c *Config) ServiceNames() []string { return sortedKeys(c.Services) }

// EnvironmentNames returns environment names sorted.
func (c *Config) EnvironmentNames() []string { return sortedKeys(c.Environments) }

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
