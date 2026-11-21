package target

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"strings"
	"sync"

	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/cli"
	"helm.sh/helm/v3/pkg/registry"
	"helm.sh/helm/v3/pkg/release"
	"helm.sh/helm/v3/pkg/storage/driver"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/nvimq/shipyard/internal/config"
)

// Helm deploys a chart with the Helm v3 SDK: upgrade --install --wait, and
// rollback to the revision that was deployed before.
//
// Params:
//
//	chart: ./charts/hello | oci://registry/charts/hello | repo/name   (required)
//	chartVersion: 1.2.3          # for repository and OCI charts
//	release: hello               # default: service name
//	namespace: hello-stage       # default: "<service>-<environment>"
//	createNamespace: false
//	versionKey: image.tag        # values path that receives the version
//	values: {replicaCount: 2}    # extra values
type Helm struct {
	cfg config.HelmTarget
}

// NewHelm returns a Helm target for one cluster.
func NewHelm(cfg config.HelmTarget) *Helm { return &Helm{cfg: cfg} }

type helmParams struct {
	chart, chartVersion, release, namespace, versionKey string
	createNamespace                                     bool
	values                                              map[string]any
}

func parseHelmParams(req Request) (helmParams, error) {
	var (
		p   helmParams
		err error
	)
	errs := []error{}
	collect := func(e error) {
		if e != nil {
			errs = append(errs, e)
		}
	}
	p.chart, err = paramString(req.Params, "chart", "")
	collect(err)
	p.chartVersion, err = paramString(req.Params, "chartVersion", "")
	collect(err)
	p.release, err = paramString(req.Params, "release", req.Service)
	collect(err)
	p.namespace, err = paramString(req.Params, "namespace", req.Service+"-"+req.Environment)
	collect(err)
	p.versionKey, err = paramString(req.Params, "versionKey", "image.tag")
	collect(err)
	p.createNamespace, err = paramBool(req.Params, "createNamespace")
	collect(err)
	p.values, err = paramMap(req.Params, "values")
	collect(err)
	if p.chart == "" {
		collect(errors.New("param chart is required"))
	}
	return p, errors.Join(errs...)
}

// helmRollback is the target state saved before Apply.
type helmRollback struct {
	Release   string `json:"release"`
	Namespace string `json:"namespace"`
	Revision  int    `json:"revision"`
}

func (h *Helm) actionConfig(namespace string, log func(string)) (*action.Configuration, *cli.EnvSettings, error) {
	settings := cli.New()
	if h.cfg.Kubeconfig != "" {
		settings.KubeConfig = h.cfg.Kubeconfig
	}
	if h.cfg.Context != "" {
		settings.KubeContext = h.cfg.Context
	}
	settings.SetNamespace(namespace)

	var (
		mu   sync.Mutex
		last string
	)
	debug := func(format string, v ...any) {
		msg := fmt.Sprintf(format, v...)
		mu.Lock()
		defer mu.Unlock()
		// Helm's wait loop repeats itself every few seconds; keep the audit trail readable.
		if msg == last || log == nil {
			return
		}
		last = msg
		log("helm: " + msg)
	}
	cfg := new(action.Configuration)
	if err := cfg.Init(settings.RESTClientGetter(), namespace, "secret", debug); err != nil {
		return nil, nil, Transient(fmt.Errorf("init helm: %w", err))
	}
	rc, err := registry.NewClient(registry.ClientOptEnableCache(true))
	if err != nil {
		return nil, nil, fmt.Errorf("helm registry client: %w", err)
	}
	cfg.RegistryClient = rc
	return cfg, settings, nil
}

// Plan records the currently deployed revision.
func (h *Helm) Plan(_ context.Context, req Request) (Plan, error) {
	p, err := parseHelmParams(req)
	if err != nil {
		return Plan{}, err
	}
	cfg, _, err := h.actionConfig(p.namespace, nil)
	if err != nil {
		return Plan{}, err
	}
	deployed, err := cfg.Releases.Deployed(p.release)
	if errors.Is(err, driver.ErrReleaseNotFound) || errors.Is(err, driver.ErrNoDeployedReleases) {
		return Plan{Summary: fmt.Sprintf("helm install %s into namespace %s with %s=%s (no previous release)",
			p.release, p.namespace, p.versionKey, req.Version)}, nil
	}
	if err != nil {
		return Plan{}, classifyKube(fmt.Errorf("read release %s: %w", p.release, err))
	}
	data, err := json.Marshal(helmRollback{Release: p.release, Namespace: p.namespace, Revision: deployed.Version})
	if err != nil {
		return Plan{}, err
	}
	return Plan{
		Summary: fmt.Sprintf("helm upgrade %s in namespace %s from revision %d (chart %s) with %s=%s",
			p.release, p.namespace, deployed.Version, deployed.Chart.Metadata.Name+"-"+deployed.Chart.Metadata.Version, p.versionKey, req.Version),
		Rollback: data,
	}, nil
}

// Apply runs helm upgrade --install --wait.
func (h *Helm) Apply(ctx context.Context, req Request) error {
	p, err := parseHelmParams(req)
	if err != nil {
		return err
	}
	cfg, settings, err := h.actionConfig(p.namespace, req.Log)
	if err != nil {
		return err
	}
	if err := unstickPending(cfg, p.release, req); err != nil {
		return err
	}

	values, err := withVersion(p.values, p.versionKey, req.Version)
	if err != nil {
		return err
	}

	install := action.NewInstall(cfg)
	install.Version = p.chartVersion
	chartPath, err := install.LocateChart(p.chart, settings)
	if err != nil {
		return Transient(fmt.Errorf("locate chart %s: %w", p.chart, err))
	}
	chrt, err := loader.Load(chartPath)
	if err != nil {
		return fmt.Errorf("load chart %s: %w", chartPath, err)
	}

	_, err = cfg.Releases.Last(p.release)
	switch {
	case errors.Is(err, driver.ErrReleaseNotFound):
		req.Logf("helm install %s (chart %s-%s) into %s", p.release, chrt.Metadata.Name, chrt.Metadata.Version, p.namespace)
		install.ReleaseName = p.release
		install.Namespace = p.namespace
		install.CreateNamespace = p.createNamespace
		install.Wait = true
		install.WaitForJobs = true
		install.Timeout = h.cfg.Timeout
		rel, err := install.RunWithContext(ctx, chrt, values)
		if err != nil {
			return classifyKube(fmt.Errorf("helm install %s: %w", p.release, err))
		}
		req.Logf("helm install %s: revision %d %s", p.release, rel.Version, rel.Info.Status)
	case err != nil:
		return classifyKube(fmt.Errorf("read release %s: %w", p.release, err))
	default:
		req.Logf("helm upgrade %s (chart %s-%s) in %s", p.release, chrt.Metadata.Name, chrt.Metadata.Version, p.namespace)
		up := action.NewUpgrade(cfg)
		up.Namespace = p.namespace
		up.Wait = true
		up.WaitForJobs = true
		up.Timeout = h.cfg.Timeout
		up.MaxHistory = 20
		rel, err := up.RunWithContext(ctx, p.release, chrt, values)
		if err != nil {
			return classifyKube(fmt.Errorf("helm upgrade %s: %w", p.release, err))
		}
		req.Logf("helm upgrade %s: revision %d %s", p.release, rel.Version, rel.Info.Status)
	}
	return nil
}

// Verify checks that the latest revision is deployed and carries our version,
// i.e. nobody changed the release behind shipyard's back.
func (h *Helm) Verify(_ context.Context, req Request) error {
	p, err := parseHelmParams(req)
	if err != nil {
		return err
	}
	cfg, _, err := h.actionConfig(p.namespace, nil)
	if err != nil {
		return err
	}
	rel, err := cfg.Releases.Last(p.release)
	if err != nil {
		return classifyKube(fmt.Errorf("read release %s: %w", p.release, err))
	}
	if rel.Info.Status != release.StatusDeployed {
		return fmt.Errorf("release %s revision %d is %s, want deployed", p.release, rel.Version, rel.Info.Status)
	}
	if got := lookup(rel.Config, p.versionKey); got != req.Version {
		return fmt.Errorf("release %s revision %d has %s=%v, want %s", p.release, rel.Version, p.versionKey, got, req.Version)
	}
	req.Logf("helm: release %s revision %d deployed with %s=%s", p.release, rel.Version, p.versionKey, req.Version)
	return nil
}

// Rollback runs helm rollback to the revision recorded by Plan.
func (h *Helm) Rollback(ctx context.Context, req Request, data json.RawMessage) error {
	var rb helmRollback
	if err := json.Unmarshal(data, &rb); err != nil {
		return fmt.Errorf("decode rollback state: %w", err)
	}
	cfg, _, err := h.actionConfig(rb.Namespace, req.Log)
	if err != nil {
		return err
	}
	if err := unstickPending(cfg, rb.Release, req); err != nil {
		return err
	}
	rollback := action.NewRollback(cfg)
	rollback.Version = rb.Revision
	rollback.Wait = true
	rollback.WaitForJobs = true
	rollback.Timeout = h.cfg.Timeout
	rollback.MaxHistory = 20
	req.Logf("helm rollback %s to revision %d", rb.Release, rb.Revision)
	// The Rollback action has no context variant; Timeout bounds it.
	if err := rollback.Run(rb.Release); err != nil {
		return classifyKube(fmt.Errorf("helm rollback %s to %d: %w", rb.Release, rb.Revision, err))
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return nil
}

// unstickPending marks a release left in pending-* by a crashed worker as
// failed so that upgrade/rollback can proceed. Only shipyard deploys this
// release and the database guarantees one active deployment per service and
// environment, so on a retried attempt a pending release can only be ours.
func unstickPending(cfg *action.Configuration, name string, req Request) error {
	if req.Attempt <= 1 {
		return nil
	}
	rel, err := cfg.Releases.Last(name)
	if errors.Is(err, driver.ErrReleaseNotFound) {
		return nil
	}
	if err != nil {
		return classifyKube(fmt.Errorf("read release %s: %w", name, err))
	}
	if !rel.Info.Status.IsPending() {
		return nil
	}
	req.Logf("helm: release %s revision %d stuck in %s after worker crash; marking failed", name, rel.Version, rel.Info.Status)
	rel.SetStatus(release.StatusFailed, "interrupted: marked failed by shipyard on retry")
	if err := cfg.Releases.Update(rel); err != nil {
		return classifyKube(fmt.Errorf("unstick release %s: %w", name, err))
	}
	return nil
}

// withVersion returns a deep copy of values with key (a dotted path) set.
func withVersion(values map[string]any, key, version string) (map[string]any, error) {
	out := deepCopy(values)
	parts := strings.Split(key, ".")
	m := out
	for _, part := range parts[:len(parts)-1] {
		next, ok := m[part]
		if !ok {
			child := map[string]any{}
			m[part] = child
			m = child
			continue
		}
		child, ok := next.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("versionKey %s: %s is %T, not a map", key, part, next)
		}
		m = child
	}
	m[parts[len(parts)-1]] = version
	return out, nil
}

func deepCopy(m map[string]any) map[string]any {
	out := maps.Clone(m)
	if out == nil {
		out = map[string]any{}
	}
	for k, v := range out {
		if child, ok := v.(map[string]any); ok {
			out[k] = deepCopy(child)
		}
	}
	return out
}

func lookup(m map[string]any, key string) any {
	var cur any = m
	for _, part := range strings.Split(key, ".") {
		mm, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = mm[part]
	}
	return cur
}

// classifyKube marks API-server availability problems as transient. Helm wait
// timeouts are not transient: the rollout itself is unhealthy.
func classifyKube(err error) error {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		strings.Contains(err.Error(), "timed out waiting") {
		return err
	}
	var netErr net.Error
	switch {
	case apierrors.IsServerTimeout(err), apierrors.IsTimeout(err), apierrors.IsTooManyRequests(err),
		apierrors.IsServiceUnavailable(err), apierrors.IsInternalError(err), errors.As(err, &netErr),
		strings.Contains(err.Error(), "connection refused"):
		return Transient(err)
	}
	return err
}
