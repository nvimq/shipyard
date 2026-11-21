// Package worker executes deployments.
//
// A worker polls the deployments table for runnable work, leases one row at a
// time per slot, and drives it through the state machine by calling the
// target and the health gates. While it works it extends the lease
// (heartbeat); if it crashes the lease expires and another worker resumes the
// deployment at the step that was interrupted.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nvimq/shipyard/internal/config"
	"github.com/nvimq/shipyard/internal/gate"
	"github.com/nvimq/shipyard/internal/metrics"
	"github.com/nvimq/shipyard/internal/retry"
	"github.com/nvimq/shipyard/internal/state"
	"github.com/nvimq/shipyard/internal/store"
	"github.com/nvimq/shipyard/internal/target"
)

// Gates evaluates health gates; *gate.Evaluator implements it.
type Gates interface {
	EvaluateAll(ctx context.Context, gates []config.Gate, vars gate.Vars, log func(string)) error
}

// Worker processes deployments.
type Worker struct {
	ID      string
	cfg     *config.Config
	store   *store.Store
	targets map[string]target.Target
	gates   Gates
	metrics *metrics.Metrics
	log     *slog.Logger
}

// New creates a worker. id must be unique per process; DefaultID is a good choice.
func New(id string, cfg *config.Config, st *store.Store, targets map[string]target.Target, gates Gates, m *metrics.Metrics, log *slog.Logger) *Worker {
	return &Worker{ID: id, cfg: cfg, store: st, targets: targets, gates: gates, metrics: m, log: log.With("worker", id)}
}

// DefaultID is hostname-pid, unique enough for leases and readable in the audit trail.
func DefaultID() string {
	host, err := os.Hostname()
	if err != nil {
		host = "worker"
	}
	return fmt.Sprintf("%s-%d", host, os.Getpid())
}

// errInterrupted means processing stopped because of shutdown or a lost
// lease. The deployment is left active for another worker to resume.
var errInterrupted = errors.New("interrupted")

// Run polls for work until ctx is cancelled, then stops claiming and waits up
// to worker.shutdownTimeout for in-flight deployments before abandoning them
// to other workers.
func (w *Worker) Run(ctx context.Context) error {
	wc := w.cfg.Worker
	jobCtx, cancelJobs := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelJobs()

	slots := make(chan struct{}, wc.Concurrency)
	var wg sync.WaitGroup
	ticker := time.NewTicker(wc.PollInterval)
	defer ticker.Stop()

	w.log.Info("worker started", "concurrency", wc.Concurrency, "lease", wc.LeaseDuration)
	for ctx.Err() == nil {
		w.fill(ctx, jobCtx, slots, &wg)
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}

	w.log.Info("worker stopping; waiting for in-flight deployments", "timeout", wc.ShutdownTimeout)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(wc.ShutdownTimeout):
		w.log.Warn("shutdown timeout; interrupting in-flight deployments")
		cancelJobs()
		<-done
	}
	w.log.Info("worker stopped")
	return nil
}

// fill claims deployments while free slots and runnable work exist.
func (w *Worker) fill(ctx, jobCtx context.Context, slots chan struct{}, wg *sync.WaitGroup) {
	for ctx.Err() == nil {
		select {
		case slots <- struct{}{}:
		default:
			return // all slots busy
		}
		d, err := w.store.Claim(ctx, w.ID, w.cfg.Worker.LeaseDuration)
		if err != nil || d == nil {
			<-slots
			if err != nil && ctx.Err() == nil {
				w.log.Error("claim failed", "error", err)
			} else {
				w.metrics.WorkerLastBeat.WithLabelValues(w.ID).SetToCurrentTime()
			}
			return
		}
		wg.Go(func() {
			defer func() { <-slots }()
			w.Process(jobCtx, *d)
		})
	}
}

// Process drives one claimed deployment to a terminal state, or until it is
// interrupted. Exported so tests can run a single deployment synchronously.
func (w *Worker) Process(ctx context.Context, d store.Deployment) {
	log := w.log.With("deployment_id", d.ID, "service", d.Service, "env", d.Environment, "version", d.Version, "attempt", d.Attempts)
	log.Info("processing deployment", "status", d.Status, "kind", d.Kind)
	w.metrics.WorkerActive.Inc()
	defer w.metrics.WorkerActive.Dec()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var leaseLost atomic.Bool
	stopBeat := w.heartbeat(ctx, d.ID, log, func() { leaseLost.Store(true); cancel() })

	final, err := w.drive(ctx, d, log)
	stopBeat()

	switch {
	case errors.Is(err, errInterrupted) || errors.Is(err, store.ErrLeaseLost):
		if leaseLost.Load() || errors.Is(err, store.ErrLeaseLost) {
			log.Warn("lease lost; another worker owns the deployment now")
			return
		}
		rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer rcancel()
		if err := w.store.ReleaseLease(rctx, d.ID, w.ID); err != nil {
			log.Error("release lease", "error", err)
		}
		log.Warn("deployment interrupted; released for another worker")
	case err != nil:
		// Bookkeeping failed (database down). The lease expires and another
		// worker retries from the persisted state.
		log.Error("deployment processing failed", "error", err)
	default:
		log.Info("deployment finished", "status", final.Status, "reason", final.Reason)
		started := d.CreatedAt
		if final.StartedAt != nil {
			started = *final.StartedAt
		}
		w.metrics.DeploymentsTotal.WithLabelValues(d.Service, d.Environment, string(final.Status)).Inc()
		w.metrics.DeploymentDuration.WithLabelValues(d.Service, d.Environment, string(final.Status)).Observe(time.Since(started).Seconds())
	}
}

// heartbeat extends the lease every HeartbeatInterval until stopped. onLost
// is called when the lease turns out to belong to someone else.
func (w *Worker) heartbeat(ctx context.Context, id string, log *slog.Logger, onLost func()) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(w.cfg.Worker.HeartbeatInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			err := w.store.ExtendLease(ctx, id, w.ID, w.cfg.Worker.LeaseDuration)
			switch {
			case err == nil:
				w.metrics.WorkerHeartbeats.WithLabelValues(w.ID, "ok").Inc()
				w.metrics.WorkerLastBeat.WithLabelValues(w.ID).SetToCurrentTime()
			case errors.Is(err, store.ErrLeaseLost):
				w.metrics.WorkerHeartbeats.WithLabelValues(w.ID, "lost").Inc()
				onLost()
				return
			case ctx.Err() == nil:
				// Keep trying; the lease is still valid until it expires.
				w.metrics.WorkerHeartbeats.WithLabelValues(w.ID, "error").Inc()
				log.Warn("heartbeat failed", "error", err)
			}
		}
	}()
	return func() { cancel(); <-done }
}

// run is the per-deployment execution context.
type run struct {
	w     *Worker
	d     store.Deployment
	log   *slog.Logger
	tgt   target.Target
	tgtNm string
	bind  config.Binding
	req   target.Request
}

func (w *Worker) drive(ctx context.Context, d store.Deployment, log *slog.Logger) (store.Deployment, error) {
	r := &run{w: w, d: d, log: log}

	bind, ok := w.cfg.Binding(d.Service, d.Environment)
	if !ok {
		return r.abort(ctx, fmt.Sprintf("%s has no configuration for environment %s", d.Service, d.Environment))
	}
	r.bind, r.tgtNm, r.tgt = bind, bind.Target, w.targets[bind.Target]
	current, err := w.store.CurrentVersion(ctx, d.Service, d.Environment)
	if err != nil {
		return d, err
	}
	r.req = target.Request{
		DeploymentID: d.ID, Service: d.Service, Environment: d.Environment, Version: d.Version,
		CurrentVersion: current, Attempt: d.Attempts, Params: bind.Params, Log: r.event(store.EventLog),
	}

	if d.Attempts > w.cfg.Worker.MaxAttempts {
		reason := fmt.Sprintf("gave up after %d attempts (worker crashes or lost leases)", d.Attempts-1)
		if d.Status == state.RollingBack {
			return r.abort(ctx, reason)
		}
		return r.fail(ctx, errors.New(reason))
	}

	for !r.d.Status.Terminal() {
		var err error
		switch r.d.Status {
		case state.Running:
			err = r.apply(ctx)
		case state.Verifying:
			err = r.verify(ctx)
		case state.RollingBack:
			err = r.rollback(ctx)
		default:
			err = fmt.Errorf("unexpected status %s for a claimed deployment", r.d.Status)
		}
		if err != nil {
			return r.d, err
		}
	}
	return r.d, nil
}

func (r *run) apply(ctx context.Context) error {
	if r.d.TargetState == nil {
		var plan target.Plan
		if err := r.step(ctx, "plan", func(ctx context.Context) error {
			var err error
			plan, err = r.tgt.Plan(ctx, r.req)
			return err
		}); err != nil {
			if ctx.Err() != nil {
				return errInterrupted
			}
			// Nothing was changed yet: fail without rollback.
			_, err = r.abort(ctx, "plan failed: "+err.Error())
			return err
		}
		rb := plan.Rollback
		if rb == nil {
			rb = json.RawMessage("null")
		}
		if err := r.w.store.SaveTargetState(ctx, r.d.ID, r.w.ID, rb, r.req.CurrentVersion); err != nil {
			return err
		}
		r.event(store.EventPlan)(plan.Summary)
		d, err := r.w.store.GetDeployment(ctx, r.d.ID)
		if err != nil {
			return err
		}
		r.d = d
	}

	if err := r.step(ctx, "apply", func(ctx context.Context) error { return r.tgt.Apply(ctx, r.req) }); err != nil {
		_, err = r.fail(ctx, fmt.Errorf("apply: %w", err))
		return err
	}
	return r.transition(ctx, state.EventApplied, "")
}

func (r *run) verify(ctx context.Context) error {
	if err := r.step(ctx, "verify", func(ctx context.Context) error { return r.tgt.Verify(ctx, r.req) }); err != nil {
		_, err = r.fail(ctx, fmt.Errorf("verify: %w", err))
		return err
	}
	if len(r.bind.Gates) > 0 {
		vars := gate.Vars{Service: r.d.Service, Environment: r.d.Environment, Version: r.d.Version, DeploymentID: r.d.ID}
		err := r.w.gates.EvaluateAll(ctx, r.bind.Gates, vars, r.event(store.EventGate))
		if ctx.Err() != nil {
			return errInterrupted
		}
		if err != nil {
			r.w.metrics.GateEvaluations.WithLabelValues(r.d.Service, r.d.Environment, "fail").Inc()
			_, err = r.fail(ctx, err)
			return err
		}
		r.w.metrics.GateEvaluations.WithLabelValues(r.d.Service, r.d.Environment, "pass").Inc()
	}
	return r.transition(ctx, state.EventVerified, "")
}

func (r *run) rollback(ctx context.Context) error {
	err := r.step(ctx, "rollback", func(ctx context.Context) error { return r.tgt.Rollback(ctx, r.req, r.d.TargetState) })
	if ctx.Err() != nil {
		return errInterrupted
	}
	if err != nil {
		r.event(store.EventError)("rollback failed: " + err.Error())
		return r.transition(ctx, state.EventAbort, r.d.Reason+"; rollback failed: "+err.Error())
	}
	return r.transition(ctx, state.EventRolledBack, "")
}

// fail handles a failed apply or verification: roll back if there is
// something to roll back to, otherwise give up.
func (r *run) fail(ctx context.Context, cause error) (store.Deployment, error) {
	if ctx.Err() != nil {
		return r.d, errInterrupted
	}
	r.log.Warn("deployment failed", "error", cause)
	r.event(store.EventError)(cause.Error())
	if !canRollback(r.d.TargetState) {
		return r.abort(ctx, cause.Error()+" (no previous version to roll back to)")
	}
	return r.d, r.transition(ctx, state.EventFail, cause.Error())
}

func (r *run) abort(ctx context.Context, reason string) (store.Deployment, error) {
	return r.d, r.transition(ctx, state.EventAbort, reason)
}

func (r *run) transition(ctx context.Context, ev state.Event, reason string) error {
	d, err := r.w.store.Transition(ctx, r.d.ID, store.Change{Event: ev, Owner: r.w.ID, Reason: reason})
	if err != nil {
		if ctx.Err() != nil {
			return errInterrupted
		}
		return fmt.Errorf("transition %s on %s: %w", r.d.Status, ev, err)
	}
	r.log.Info("state changed", "from", r.d.Status, "to", d.Status, "reason", reason)
	r.d = d
	return nil
}

// step runs a target call with retries for transient errors.
func (r *run) step(ctx context.Context, name string, fn func(context.Context) error) error {
	wc := r.w.cfg.Worker.Retry
	policy := retry.Policy{Attempts: wc.Attempts, Initial: wc.Initial, Max: wc.Max}
	return retry.Do(ctx, policy, target.IsTransient, func(attempt int, delay time.Duration, err error) {
		r.w.metrics.TargetRetries.WithLabelValues(r.tgtNm, name).Inc()
		r.event(store.EventLog)(fmt.Sprintf("%s: transient error (try %d/%d), retrying in %s: %v", name, attempt, policy.Attempts, delay.Round(time.Millisecond), err))
	}, fn)
}

// event returns a function that appends audit events of type typ. Event
// writes must not fail a deployment, so errors are only logged.
func (r *run) event(typ string) func(string) {
	return func(msg string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := r.w.store.AddEvent(ctx, r.d.ID, typ, r.w.ID, msg); err != nil {
			r.log.Error("write audit event", "error", err)
		}
	}
}

func canRollback(ts json.RawMessage) bool {
	return len(ts) > 0 && string(ts) != "null"
}
