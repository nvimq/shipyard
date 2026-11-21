package target

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"time"
)

// Noop pretends to deploy. It exists for tests and the docker compose demo.
//
// Params:
//
//	delay: "2s"                 # how long Apply takes
//	failApplyVersions: ["*-bad"] # versions (path.Match globs) whose Apply fails
//	failVerifyVersions: [...]    # versions whose Verify fails
type Noop struct{}

// NewNoop returns the noop target.
func NewNoop() *Noop { return &Noop{} }

type noopRollback struct {
	Version string `json:"version"`
}

// Plan records the current version as rollback point.
func (n *Noop) Plan(_ context.Context, req Request) (Plan, error) {
	if req.CurrentVersion == "" {
		return Plan{Summary: fmt.Sprintf("install %s (no previous version)", req.Version)}, nil
	}
	data, err := json.Marshal(noopRollback{Version: req.CurrentVersion})
	if err != nil {
		return Plan{}, err
	}
	return Plan{Summary: fmt.Sprintf("upgrade %s → %s", req.CurrentVersion, req.Version), Rollback: data}, nil
}

// Apply sleeps for params.delay and fails for matching versions.
func (n *Noop) Apply(ctx context.Context, req Request) error {
	delay, err := paramDuration(req.Params, "delay")
	if err != nil {
		return err
	}
	req.Logf("noop: applying %s (delay %s)", req.Version, delay)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(delay):
	}
	return failIfMatches(req, "failApplyVersions", "apply")
}

// Verify fails for versions matching params.failVerifyVersions.
func (n *Noop) Verify(_ context.Context, req Request) error {
	return failIfMatches(req, "failVerifyVersions", "verify")
}

// Rollback logs the version it would restore.
func (n *Noop) Rollback(_ context.Context, req Request, rollback json.RawMessage) error {
	var rb noopRollback
	if err := json.Unmarshal(rollback, &rb); err != nil {
		return fmt.Errorf("decode rollback state: %w", err)
	}
	req.Logf("noop: restored %s", rb.Version)
	return nil
}

func failIfMatches(req Request, key, step string) error {
	patterns, err := paramStrings(req.Params, key)
	if err != nil {
		return err
	}
	for _, p := range patterns {
		if ok, _ := path.Match(p, req.Version); ok {
			return fmt.Errorf("noop: %s of %s fails by configuration (%s matches %q)", step, req.Version, key, p)
		}
	}
	return nil
}
