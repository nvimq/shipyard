// Package target abstracts the systems shipyard deploys to.
//
// A Target knows how to put one version of one service into one environment
// and how to undo that. The worker drives every target through the same four
// steps, so adding a new kind of infrastructure (Nomad, ECS, a Hyper-V VM
// pool) means implementing this interface and nothing else.
package target

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/nvimq/shipyard/internal/config"
)

// Request identifies what to deploy where.
type Request struct {
	DeploymentID string
	Service      string
	Environment  string
	Version      string
	// CurrentVersion is the last version shipyard successfully deployed to
	// this service and environment ("" if none).
	CurrentVersion string
	// Attempt is 1 for the first claim and grows when a worker takes over a
	// deployment whose previous worker crashed.
	Attempt int
	// Params are the binding's target-specific parameters from config.
	Params map[string]any
	// Log streams progress into the deployment's audit trail.
	Log func(msg string)
}

// Logf formats a progress message.
func (r Request) Logf(format string, args ...any) {
	if r.Log != nil {
		r.Log(fmt.Sprintf(format, args...))
	}
}

// Plan is what a target intends to do, captured before Apply.
type Plan struct {
	// Summary is a human readable description for the audit trail.
	Summary string
	// Rollback is opaque data Rollback needs to restore the current state,
	// e.g. the Helm revision currently deployed. Nil means there is nothing
	// to roll back to (first deployment).
	Rollback json.RawMessage
}

// Target deploys services to one kind of infrastructure.
//
// Apply and Rollback must be idempotent: after a worker crash the same
// deployment is applied again by another worker.
type Target interface {
	// Plan inspects the current state and records how to restore it.
	Plan(ctx context.Context, req Request) (Plan, error)
	// Apply rolls out req.Version.
	Apply(ctx context.Context, req Request) error
	// Verify checks that the rollout is healthy from the target's point of
	// view (pods ready, smoke playbook passed). Health gates run afterwards.
	Verify(ctx context.Context, req Request) error
	// Rollback restores the state described by plan.Rollback.
	Rollback(ctx context.Context, req Request, rollback json.RawMessage) error
}

// TransientError marks an error worth retrying (API server unavailable, host
// unreachable). Everything else fails the step immediately.
type TransientError struct{ Err error }

func (e *TransientError) Error() string { return "transient: " + e.Err.Error() }
func (e *TransientError) Unwrap() error { return e.Err }

// Transient wraps err as retryable.
func Transient(err error) error {
	if err == nil {
		return nil
	}
	return &TransientError{Err: err}
}

// IsTransient reports whether err (or anything it wraps) is retryable.
func IsTransient(err error) bool {
	var t *TransientError
	return errors.As(err, &t)
}

// Build creates targets from configuration.
func Build(cfg map[string]config.Target) (map[string]Target, error) {
	out := make(map[string]Target, len(cfg))
	for name, t := range cfg {
		switch t.Type {
		case config.TargetHelm:
			out[name] = NewHelm(*t.Helm)
		case config.TargetAnsible:
			out[name] = NewAnsible(*t.Ansible)
		case config.TargetNoop:
			out[name] = NewNoop()
		default:
			return nil, fmt.Errorf("target %s: unknown type %q", name, t.Type)
		}
	}
	return out, nil
}

// Typed parameter accessors. Params come from YAML so values are any.

func paramString(p map[string]any, key, def string) (string, error) {
	v, ok := p[key]
	if !ok || v == nil {
		return def, nil
	}
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("param %s: want string, got %T", key, v)
	}
	return s, nil
}

func paramBool(p map[string]any, key string) (bool, error) {
	v, ok := p[key]
	if !ok || v == nil {
		return false, nil
	}
	b, ok := v.(bool)
	if !ok {
		return false, fmt.Errorf("param %s: want bool, got %T", key, v)
	}
	return b, nil
}

func paramMap(p map[string]any, key string) (map[string]any, error) {
	v, ok := p[key]
	if !ok || v == nil {
		return map[string]any{}, nil
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("param %s: want map, got %T", key, v)
	}
	return m, nil
}

func paramStrings(p map[string]any, key string) ([]string, error) {
	v, ok := p[key]
	if !ok || v == nil {
		return nil, nil
	}
	list, ok := v.([]any)
	if !ok {
		return nil, fmt.Errorf("param %s: want list, got %T", key, v)
	}
	out := make([]string, 0, len(list))
	for _, item := range list {
		s, ok := item.(string)
		if !ok {
			return nil, fmt.Errorf("param %s: want list of strings, got %T", key, item)
		}
		out = append(out, s)
	}
	return out, nil
}

func paramDuration(p map[string]any, key string) (time.Duration, error) {
	s, err := paramString(p, key, "")
	if err != nil || s == "" {
		return 0, err
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("param %s: %w", key, err)
	}
	return d, nil
}
