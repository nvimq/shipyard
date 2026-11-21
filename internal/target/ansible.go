package target

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"

	"github.com/nvimq/shipyard/internal/config"
)

// Ansible deploys by running ansible-playbook. It covers Linux VMs over SSH
// and Windows hosts over WinRM alike; the playbook decides what "deploy"
// means (copy an artifact, switch an IIS app pool, restart a service).
//
// Params:
//
//	playbook: deploy.yml             # required
//	rollbackPlaybook: deploy.yml     # default: playbook, run with the previous version
//	verifyPlaybook: smoke.yml        # optional
//	inventory: hosts.ini             # default: the target's inventory
//	limit: web*                      # --limit
//	tags: [deploy]                   # --tags
//	extraVars: {app_pool: Shop}      # merged into --extra-vars
//
// The playbook always receives shipyard_service, shipyard_environment,
// shipyard_version, shipyard_deployment_id and shipyard_action
// (deploy|verify|rollback) as extra vars.
type Ansible struct {
	cfg config.AnsibleTarget
}

// NewAnsible returns an Ansible target for one inventory.
func NewAnsible(cfg config.AnsibleTarget) *Ansible { return &Ansible{cfg: cfg} }

// ansible-playbook exit code for unreachable hosts: worth retrying.
const ansibleExitUnreachable = 3

type ansibleRollback struct {
	Version string `json:"version"`
}

// Plan records the currently deployed version as the rollback point.
func (a *Ansible) Plan(_ context.Context, req Request) (Plan, error) {
	playbook, err := paramString(req.Params, "playbook", "")
	if err != nil {
		return Plan{}, err
	}
	if playbook == "" {
		return Plan{}, errors.New("param playbook is required")
	}
	inv, err := paramString(req.Params, "inventory", a.cfg.Inventory)
	if err != nil {
		return Plan{}, err
	}
	summary := fmt.Sprintf("ansible-playbook %s -i %s with shipyard_version=%s", playbook, inv, req.Version)
	if req.CurrentVersion == "" {
		return Plan{Summary: summary + " (no previous version)"}, nil
	}
	data, err := json.Marshal(ansibleRollback{Version: req.CurrentVersion})
	if err != nil {
		return Plan{}, err
	}
	return Plan{Summary: summary + " (previous version " + req.CurrentVersion + ")", Rollback: data}, nil
}

// Apply runs the deploy playbook.
func (a *Ansible) Apply(ctx context.Context, req Request) error {
	playbook, err := paramString(req.Params, "playbook", "")
	if err != nil {
		return err
	}
	return a.run(ctx, req, playbook, "deploy", req.Version)
}

// Verify runs the optional verify playbook.
func (a *Ansible) Verify(ctx context.Context, req Request) error {
	playbook, err := paramString(req.Params, "verifyPlaybook", "")
	if err != nil || playbook == "" {
		return err
	}
	return a.run(ctx, req, playbook, "verify", req.Version)
}

// Rollback runs the rollback playbook with the previous version.
func (a *Ansible) Rollback(ctx context.Context, req Request, data json.RawMessage) error {
	var rb ansibleRollback
	if err := json.Unmarshal(data, &rb); err != nil {
		return fmt.Errorf("decode rollback state: %w", err)
	}
	deploy, err := paramString(req.Params, "playbook", "")
	if err != nil {
		return err
	}
	playbook, err := paramString(req.Params, "rollbackPlaybook", deploy)
	if err != nil {
		return err
	}
	return a.run(ctx, req, playbook, "rollback", rb.Version)
}

func (a *Ansible) args(req Request, playbook, varsFile string) ([]string, error) {
	inv, err := paramString(req.Params, "inventory", a.cfg.Inventory)
	if err != nil {
		return nil, err
	}
	limit, err := paramString(req.Params, "limit", "")
	if err != nil {
		return nil, err
	}
	tags, err := paramStrings(req.Params, "tags")
	if err != nil {
		return nil, err
	}
	args := []string{"-i", inv, "--extra-vars", "@" + varsFile}
	if limit != "" {
		args = append(args, "--limit", limit)
	}
	for _, t := range tags {
		args = append(args, "--tags", t)
	}
	return append(args, playbook), nil
}

func (a *Ansible) run(ctx context.Context, req Request, playbook, act, version string) error {
	extra, err := paramMap(req.Params, "extraVars")
	if err != nil {
		return err
	}
	vars := maps.Clone(extra)
	maps.Copy(vars, map[string]any{
		"shipyard_service":       req.Service,
		"shipyard_environment":   req.Environment,
		"shipyard_version":       version,
		"shipyard_deployment_id": req.DeploymentID,
		"shipyard_action":        act,
	})
	varsFile, err := writeTemp(vars)
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(varsFile) }()

	args, err := a.args(req, playbook, varsFile)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, a.cfg.Timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, a.cfg.Binary, args...)
	cmd.Env = os.Environ()
	for k, v := range a.cfg.Env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	cmd.Env = append(cmd.Env, "ANSIBLE_FORCE_COLOR=0", "ANSIBLE_NOCOLOR=1", "PYTHONUNBUFFERED=1")
	// ansible-playbook forks workers; kill the whole process group on timeout.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 10 * time.Second

	pr, pw := io.Pipe()
	cmd.Stdout, cmd.Stderr = pw, pw
	var wg sync.WaitGroup
	wg.Go(func() {
		sc := bufio.NewScanner(pr)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		for sc.Scan() {
			if line := sc.Text(); line != "" {
				req.Logf("ansible: %s", line)
			}
		}
		_, _ = io.Copy(io.Discard, pr)
	})

	req.Logf("running %s %v", a.cfg.Binary, args)
	start := time.Now()
	err = cmd.Run()
	_ = pw.Close()
	wg.Wait()

	if ctx.Err() == context.DeadlineExceeded {
		return fmt.Errorf("ansible-playbook %s (%s) timed out after %s", playbook, act, a.cfg.Timeout)
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		err = fmt.Errorf("ansible-playbook %s (%s) exited with code %d", playbook, act, exitErr.ExitCode())
		if exitErr.ExitCode() == ansibleExitUnreachable {
			return Transient(err)
		}
		return err
	}
	if err != nil {
		return fmt.Errorf("run ansible-playbook: %w", err)
	}
	req.Logf("ansible-playbook %s (%s) finished in %s", playbook, act, time.Since(start).Round(time.Second))
	return nil
}

func writeTemp(vars map[string]any) (string, error) {
	f, err := os.CreateTemp("", "shipyard-vars-*.json")
	if err != nil {
		return "", fmt.Errorf("create extra vars file: %w", err)
	}
	if err := json.NewEncoder(f).Encode(vars); err != nil {
		_ = f.Close()
		_ = os.Remove(f.Name())
		return "", fmt.Errorf("write extra vars: %w", err)
	}
	if err := f.Close(); err != nil {
		return "", fmt.Errorf("close extra vars: %w", err)
	}
	return f.Name(), nil
}
