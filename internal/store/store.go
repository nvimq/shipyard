// Package store persists deployments in PostgreSQL and implements the work
// queue on top of the deployments table.
//
// Three database features carry the correctness of the system:
//
//   - a partial unique index allows at most one active deployment per
//     (service, environment), so two pipelines cannot deploy concurrently;
//   - SELECT ... FOR UPDATE SKIP LOCKED lets many workers pull from the same
//     table without double-claiming a row;
//   - a lease (lease_owner, lease_expires_at) fences every state change, so a
//     worker that lost its lease cannot overwrite the work of its successor.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nvimq/shipyard/internal/state"
)

// Errors returned by the store.
var (
	ErrNotFound            = errors.New("deployment not found")
	ErrLeaseLost           = errors.New("lease lost: deployment is owned by another worker")
	ErrIdempotencyMismatch = errors.New("idempotency key reused with different parameters")
	ErrApproval            = errors.New("approval not possible")
)

// ActiveConflictError means another deployment for the same service and
// environment is still active.
type ActiveConflictError struct {
	ActiveID string
}

func (e *ActiveConflictError) Error() string {
	return "another deployment is active for this service and environment: " + e.ActiveID
}

// Deployment kinds.
const (
	KindDeploy   = "deploy"
	KindRollback = "rollback"
)

// Deployment is one row of the deployments table.
type Deployment struct {
	ID               string          `json:"id"`
	Service          string          `json:"service"`
	Environment      string          `json:"environment"`
	Version          string          `json:"version"`
	Kind             string          `json:"kind"`
	Status           state.State     `json:"status"`
	Reason           string          `json:"reason,omitempty"`
	IdempotencyKey   string          `json:"idempotencyKey,omitempty"`
	RequestedBy      string          `json:"requestedBy"`
	ApprovalRequired bool            `json:"approvalRequired"`
	ApprovedBy       string          `json:"approvedBy,omitempty"`
	ApprovedAt       *time.Time      `json:"approvedAt,omitempty"`
	TargetState      json.RawMessage `json:"-"`
	PreviousVersion  string          `json:"previousVersion,omitempty"`
	Attempts         int             `json:"attempts"`
	LeaseOwner       string          `json:"leaseOwner,omitempty"`
	LeaseExpiresAt   *time.Time      `json:"leaseExpiresAt,omitempty"`
	CreatedAt        time.Time       `json:"createdAt"`
	UpdatedAt        time.Time       `json:"updatedAt"`
	StartedAt        *time.Time      `json:"startedAt,omitempty"`
	FinishedAt       *time.Time      `json:"finishedAt,omitempty"`
}

// AwaitingApproval reports whether the deployment cannot start until approved.
func (d Deployment) AwaitingApproval() bool {
	return d.Status == state.Pending && d.ApprovalRequired && d.ApprovedAt == nil
}

// Event is one entry of the audit trail.
type Event struct {
	ID           int64     `json:"id"`
	DeploymentID string    `json:"deploymentId"`
	CreatedAt    time.Time `json:"createdAt"`
	Type         string    `json:"type"`
	Actor        string    `json:"actor,omitempty"`
	Message      string    `json:"message"`
}

// Event types.
const (
	EventCreated  = "created"
	EventApproved = "approved"
	EventClaimed  = "claimed"
	EventState    = "state"
	EventPlan     = "plan"
	EventLog      = "log"
	EventGate     = "gate"
	EventError    = "error"
)

// Store is the PostgreSQL-backed deployment store.
type Store struct {
	pool *pgxpool.Pool
}

// Open connects to PostgreSQL.
func Open(ctx context.Context, url string) (*Store, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("connect to postgres: %w", err)
	}
	return &Store{pool: pool}, nil
}

// New wraps an existing pool.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Pool exposes the connection pool (migrations, metrics).
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Close closes the pool.
func (s *Store) Close() { s.pool.Close() }

// Ping checks database connectivity.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// SyncCatalog upserts services and environments from configuration.
// Rows that disappeared from config are kept for history.
func (s *Store) SyncCatalog(ctx context.Context, services []string, envs map[string]bool) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		for _, name := range services {
			if _, err := tx.Exec(ctx, `INSERT INTO services (name) VALUES ($1) ON CONFLICT DO NOTHING`, name); err != nil {
				return fmt.Errorf("upsert service %s: %w", name, err)
			}
		}
		for name, protected := range envs {
			if _, err := tx.Exec(ctx, `INSERT INTO environments (name, protected) VALUES ($1, $2)
				ON CONFLICT (name) DO UPDATE SET protected = EXCLUDED.protected`, name, protected); err != nil {
				return fmt.Errorf("upsert environment %s: %w", name, err)
			}
		}
		return nil
	})
}

const deploymentCols = `id, service, environment, version, kind, status, reason, idempotency_key,
	requested_by, approval_required, approved_by, approved_at, target_state, previous_version,
	attempts, lease_owner, lease_expires_at, created_at, updated_at, started_at, finished_at`

func scanDeployment(row pgx.Row) (Deployment, error) {
	var (
		d                                    Deployment
		key, approvedBy, prevVer, leaseOwner *string
	)
	err := row.Scan(&d.ID, &d.Service, &d.Environment, &d.Version, &d.Kind, &d.Status, &d.Reason, &key,
		&d.RequestedBy, &d.ApprovalRequired, &approvedBy, &d.ApprovedAt, &d.TargetState, &prevVer,
		&d.Attempts, &leaseOwner, &d.LeaseExpiresAt, &d.CreatedAt, &d.UpdatedAt, &d.StartedAt, &d.FinishedAt)
	var pgErr *pgconn.PgError
	// 22P02: a malformed UUID cannot match any row.
	if errors.Is(err, pgx.ErrNoRows) || (errors.As(err, &pgErr) && pgErr.Code == "22P02") {
		return d, ErrNotFound
	}
	if err != nil {
		return d, fmt.Errorf("scan deployment: %w", err)
	}
	d.IdempotencyKey, d.ApprovedBy, d.PreviousVersion, d.LeaseOwner = deref(key), deref(approvedBy), deref(prevVer), deref(leaseOwner)
	return d, nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func nullable(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// NewDeployment is a request to create a deployment.
type NewDeployment struct {
	Service          string
	Environment      string
	Version          string
	Kind             string
	IdempotencyKey   string
	RequestedBy      string
	ApprovalRequired bool
}

// CreateDeployment inserts a pending deployment. If the idempotency key was
// seen before it returns the existing deployment with created=false (or
// ErrIdempotencyMismatch if the parameters differ). If another deployment is
// active for the same service and environment it returns *ActiveConflictError.
func (s *Store) CreateDeployment(ctx context.Context, nd NewDeployment) (d Deployment, created bool, err error) {
	if nd.Kind == "" {
		nd.Kind = KindDeploy
	}
	if nd.IdempotencyKey != "" {
		existing, err := scanDeployment(s.pool.QueryRow(ctx,
			`SELECT `+deploymentCols+` FROM deployments WHERE idempotency_key = $1`, nd.IdempotencyKey))
		switch {
		case err == nil:
			return matchIdempotent(existing, nd)
		case !errors.Is(err, ErrNotFound):
			return d, false, err
		}
	}

	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		d, err = scanDeployment(tx.QueryRow(ctx, `INSERT INTO deployments
			(service, environment, version, kind, idempotency_key, requested_by, approval_required)
			VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING `+deploymentCols,
			nd.Service, nd.Environment, nd.Version, nd.Kind, nullable(nd.IdempotencyKey), nd.RequestedBy, nd.ApprovalRequired))
		if err != nil {
			return err
		}
		msg := fmt.Sprintf("%s %s of %s to %s", nd.Kind, nd.Version, nd.Service, nd.Environment)
		if nd.ApprovalRequired {
			msg += " (awaiting approval)"
		}
		return addEvent(ctx, tx, d.ID, EventCreated, nd.RequestedBy, msg)
	})
	if err == nil {
		return d, true, nil
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" { // unique_violation
		switch pgErr.ConstraintName {
		case "deployments_one_active":
			var activeID string
			if qerr := s.pool.QueryRow(ctx, `SELECT id FROM deployments WHERE service = $1 AND environment = $2
				AND status = ANY($3) LIMIT 1`, nd.Service, nd.Environment, activeStatuses()).Scan(&activeID); qerr != nil && !errors.Is(qerr, pgx.ErrNoRows) {
				return d, false, fmt.Errorf("find active deployment: %w", qerr)
			}
			return d, false, &ActiveConflictError{ActiveID: activeID}
		case "deployments_idempotency_key_key":
			// Lost a race with a concurrent request using the same key.
			existing, qerr := scanDeployment(s.pool.QueryRow(ctx,
				`SELECT `+deploymentCols+` FROM deployments WHERE idempotency_key = $1`, nd.IdempotencyKey))
			if qerr != nil {
				return d, false, qerr
			}
			return matchIdempotent(existing, nd)
		}
	}
	var fkErr *pgconn.PgError
	if errors.As(err, &fkErr) && fkErr.Code == "23503" {
		return d, false, fmt.Errorf("unknown service or environment (catalog not synced?): %w", err)
	}
	return d, false, fmt.Errorf("insert deployment: %w", err)
}

func matchIdempotent(existing Deployment, nd NewDeployment) (Deployment, bool, error) {
	if existing.Service != nd.Service || existing.Environment != nd.Environment ||
		existing.Version != nd.Version || existing.Kind != nd.Kind {
		return existing, false, ErrIdempotencyMismatch
	}
	return existing, false, nil
}

func activeStatuses() []string {
	out := make([]string, len(state.Active))
	for i, s := range state.Active {
		out[i] = string(s)
	}
	return out
}

// GetDeployment returns one deployment.
func (s *Store) GetDeployment(ctx context.Context, id string) (Deployment, error) {
	return scanDeployment(s.pool.QueryRow(ctx, `SELECT `+deploymentCols+` FROM deployments WHERE id = $1`, id))
}

// Filter narrows ListDeployments.
type Filter struct {
	Service     string
	Environment string
	Limit       int
}

// ListDeployments returns deployments, newest first.
func (s *Store) ListDeployments(ctx context.Context, f Filter) ([]Deployment, error) {
	if f.Limit <= 0 || f.Limit > 500 {
		f.Limit = 50
	}
	rows, err := s.pool.Query(ctx, `SELECT `+deploymentCols+` FROM deployments
		WHERE ($1 = '' OR service = $1) AND ($2 = '' OR environment = $2)
		ORDER BY created_at DESC LIMIT $3`, f.Service, f.Environment, f.Limit)
	if err != nil {
		return nil, fmt.Errorf("list deployments: %w", err)
	}
	defer rows.Close()
	var out []Deployment
	for rows.Next() {
		d, err := scanDeployment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// Events returns audit events with id > afterID in order.
func (s *Store) Events(ctx context.Context, deploymentID string, afterID int64, limit int) ([]Event, error) {
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}
	rows, err := s.pool.Query(ctx, `SELECT id, deployment_id, created_at, type, actor, message
		FROM deployment_events WHERE deployment_id = $1 AND id > $2 ORDER BY id LIMIT $3`, deploymentID, afterID, limit)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Event, error) {
		var e Event
		err := r.Scan(&e.ID, &e.DeploymentID, &e.CreatedAt, &e.Type, &e.Actor, &e.Message)
		return e, err
	})
}

// AddEvent appends an audit event.
func (s *Store) AddEvent(ctx context.Context, deploymentID, typ, actor, message string) error {
	return addEvent(ctx, s.pool, deploymentID, typ, actor, message)
}

type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func addEvent(ctx context.Context, db execer, deploymentID, typ, actor, message string) error {
	if _, err := db.Exec(ctx, `INSERT INTO deployment_events (deployment_id, type, actor, message)
		VALUES ($1, $2, $3, $4)`, deploymentID, typ, actor, message); err != nil {
		return fmt.Errorf("add event: %w", err)
	}
	return nil
}

// Approve records an approval for a pending deployment in a protected
// environment. The approver must differ from the requester (four eyes).
func (s *Store) Approve(ctx context.Context, id, approver string) (Deployment, error) {
	var d Deployment
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		cur, err := scanDeployment(tx.QueryRow(ctx, `SELECT `+deploymentCols+` FROM deployments WHERE id = $1 FOR UPDATE`, id))
		if err != nil {
			return err
		}
		switch {
		case !cur.AwaitingApproval():
			return fmt.Errorf("%w: deployment is %s and not awaiting approval", ErrApproval, cur.Status)
		case cur.RequestedBy == approver:
			return fmt.Errorf("%w: requester %q cannot approve their own deployment", ErrApproval, approver)
		}
		d, err = scanDeployment(tx.QueryRow(ctx, `UPDATE deployments SET approved_by = $2, approved_at = now(), updated_at = now()
			WHERE id = $1 RETURNING `+deploymentCols, id, approver))
		if err != nil {
			return err
		}
		return addEvent(ctx, tx, id, EventApproved, approver, "approved by "+approver)
	})
	return d, err
}

// Claim leases the next runnable deployment to owner, or returns nil if the
// queue is empty. Runnable means pending (and approved if required), or active
// with an expired lease, i.e. abandoned by a crashed worker. A pending row is
// moved to running; a re-claimed row keeps its status so the worker resumes
// at the step that was interrupted.
func (s *Store) Claim(ctx context.Context, owner string, lease time.Duration) (*Deployment, error) {
	running, err := state.Next(state.Pending, state.EventClaim)
	if err != nil {
		return nil, err
	}
	var d Deployment
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		d, err = scanDeployment(tx.QueryRow(ctx, `WITH next AS (
				SELECT id FROM deployments
				WHERE (status = 'pending' AND (NOT approval_required OR approved_at IS NOT NULL))
				   OR (status = ANY($4) AND status <> 'pending' AND lease_expires_at < now())
				ORDER BY created_at
				LIMIT 1
				FOR UPDATE SKIP LOCKED)
			UPDATE deployments d SET
				status = CASE WHEN d.status = 'pending' THEN $3 ELSE d.status END,
				attempts = d.attempts + 1,
				lease_owner = $1,
				lease_expires_at = now() + make_interval(secs => $2),
				started_at = coalesce(d.started_at, now()),
				updated_at = now()
			FROM next WHERE d.id = next.id
			RETURNING `+prefixCols("d."), owner, lease.Seconds(), string(running), activeStatuses()))
		if err != nil {
			return err
		}
		return addEvent(ctx, tx, d.ID, EventClaimed, owner, fmt.Sprintf("claimed by %s (attempt %d, status %s)", owner, d.Attempts, d.Status))
	})
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim: %w", err)
	}
	return &d, nil
}

func prefixCols(p string) string {
	cols := strings.Split(deploymentCols, ",")
	for i, c := range cols {
		cols[i] = p + strings.TrimSpace(c)
	}
	return strings.Join(cols, ", ")
}

// ExtendLease is the worker heartbeat. It fails with ErrLeaseLost if another
// worker took over the deployment or it already finished.
func (s *Store) ExtendLease(ctx context.Context, id, owner string, lease time.Duration) error {
	tag, err := s.pool.Exec(ctx, `UPDATE deployments SET lease_expires_at = now() + make_interval(secs => $3)
		WHERE id = $1 AND lease_owner = $2 AND status = ANY($4)`, id, owner, lease.Seconds(), activeStatuses())
	if err != nil {
		return fmt.Errorf("extend lease: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

// Change describes a state transition.
type Change struct {
	Event state.Event
	// Owner fences worker transitions: the row must be leased by Owner.
	// Empty for user actions such as cancel.
	Owner  string
	Actor  string
	Reason string
}

// Transition applies a state machine event and records it in the audit
// trail atomically. Terminal states release the lease and set finished_at.
func (s *Store) Transition(ctx context.Context, id string, c Change) (Deployment, error) {
	var d Deployment
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		cur, err := scanDeployment(tx.QueryRow(ctx, `SELECT `+deploymentCols+` FROM deployments WHERE id = $1 FOR UPDATE`, id))
		if err != nil {
			return err
		}
		if c.Owner != "" && cur.LeaseOwner != c.Owner {
			return ErrLeaseLost
		}
		to, err := state.Next(cur.Status, c.Event)
		if err != nil {
			return err
		}
		reason := c.Reason
		if reason == "" {
			reason = cur.Reason
		}
		d, err = scanDeployment(tx.QueryRow(ctx, `UPDATE deployments SET
				status = $2, reason = $3, updated_at = now(),
				finished_at = CASE WHEN $4 THEN now() END,
				lease_owner = CASE WHEN $4 THEN NULL ELSE lease_owner END,
				lease_expires_at = CASE WHEN $4 THEN NULL ELSE lease_expires_at END
			WHERE id = $1 RETURNING `+deploymentCols, id, string(to), reason, to.Terminal()))
		if err != nil {
			return err
		}
		msg := fmt.Sprintf("%s → %s", cur.Status, to)
		if c.Reason != "" {
			msg += ": " + c.Reason
		}
		actor := c.Actor
		if actor == "" {
			actor = c.Owner
		}
		return addEvent(ctx, tx, id, EventState, actor, msg)
	})
	return d, err
}

// SaveTargetState stores the target's rollback data and the version being
// replaced, once. A second call (after a retried attempt) is a no-op so the
// original pre-deployment state is never overwritten.
func (s *Store) SaveTargetState(ctx context.Context, id, owner string, targetState json.RawMessage, previousVersion string) error {
	tag, err := s.pool.Exec(ctx, `UPDATE deployments SET target_state = $3, previous_version = $4, updated_at = now()
		WHERE id = $1 AND lease_owner = $2 AND target_state IS NULL`, id, owner, targetState, nullable(previousVersion))
	if err != nil {
		return fmt.Errorf("save target state: %w", err)
	}
	if tag.RowsAffected() == 0 {
		var owned bool
		if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM deployments WHERE id = $1 AND lease_owner = $2)`, id, owner).Scan(&owned); err != nil {
			return fmt.Errorf("save target state: %w", err)
		}
		if !owned {
			return ErrLeaseLost
		}
	}
	return nil
}

// CurrentVersion returns the version of the latest succeeded deployment, or
// "" if the service was never deployed to env.
func (s *Store) CurrentVersion(ctx context.Context, service, env string) (string, error) {
	var v string
	err := s.pool.QueryRow(ctx, `SELECT version FROM deployments
		WHERE service = $1 AND environment = $2 AND status = 'succeeded'
		ORDER BY finished_at DESC LIMIT 1`, service, env).Scan(&v)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("current version: %w", err)
	}
	return v, nil
}

// RollbackVersion returns the last succeeded version that differs from the
// current one: the version `shipyard rollback` goes back to.
func (s *Store) RollbackVersion(ctx context.Context, service, env string) (string, error) {
	cur, err := s.CurrentVersion(ctx, service, env)
	if err != nil || cur == "" {
		return "", err
	}
	var v string
	err = s.pool.QueryRow(ctx, `SELECT version FROM deployments
		WHERE service = $1 AND environment = $2 AND status = 'succeeded' AND version <> $3
		ORDER BY finished_at DESC LIMIT 1`, service, env, cur).Scan(&v)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("rollback version: %w", err)
	}
	return v, nil
}

// QueueDepth counts active deployments by status; pending rows awaiting
// approval are reported as "awaiting_approval".
func (s *Store) QueueDepth(ctx context.Context) (map[string]int, error) {
	rows, err := s.pool.Query(ctx, `SELECT
			CASE WHEN status = 'pending' AND approval_required AND approved_at IS NULL
				THEN 'awaiting_approval' ELSE status END AS s,
			count(*)
		FROM deployments WHERE status = ANY($1) GROUP BY 1`, activeStatuses())
	if err != nil {
		return nil, fmt.Errorf("queue depth: %w", err)
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var s string
		var n int
		if err := rows.Scan(&s, &n); err != nil {
			return nil, err
		}
		out[s] = n
	}
	return out, rows.Err()
}

// ReleaseLease expires the lease of an interrupted deployment (worker
// shutdown) so another worker resumes it at the next poll instead of after
// the full lease duration.
func (s *Store) ReleaseLease(ctx context.Context, id, owner string) error {
	if _, err := s.pool.Exec(ctx, `UPDATE deployments SET lease_expires_at = now() - interval '1 second'
		WHERE id = $1 AND lease_owner = $2 AND status = ANY($3)`, id, owner, activeStatuses()); err != nil {
		return fmt.Errorf("release lease: %w", err)
	}
	return nil
}

// CurrentVersions returns the latest succeeded version per (service, environment).
func (s *Store) CurrentVersions(ctx context.Context) (map[[2]string]Deployment, error) {
	rows, err := s.pool.Query(ctx, `SELECT DISTINCT ON (service, environment) `+deploymentCols+`
		FROM deployments WHERE status = 'succeeded'
		ORDER BY service, environment, finished_at DESC`)
	if err != nil {
		return nil, fmt.Errorf("current versions: %w", err)
	}
	defer rows.Close()
	out := map[[2]string]Deployment{}
	for rows.Next() {
		d, err := scanDeployment(rows)
		if err != nil {
			return nil, err
		}
		out[[2]string{d.Service, d.Environment}] = d
	}
	return out, rows.Err()
}
