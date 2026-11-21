-- Services and environments mirror the config file; they exist so deployments
-- have referential integrity and the audit trail survives config edits.
CREATE TABLE services (
    name       text PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE environments (
    name       text PRIMARY KEY,
    protected  boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- deployments is both the record of every deployment and the work queue.
CREATE TABLE deployments (
    id                uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    service           text NOT NULL REFERENCES services (name),
    environment       text NOT NULL REFERENCES environments (name),
    version           text NOT NULL CHECK (version <> ''),
    kind              text NOT NULL DEFAULT 'deploy' CHECK (kind IN ('deploy', 'rollback')),
    status            text NOT NULL DEFAULT 'pending' CHECK (status IN (
                          'pending', 'running', 'verifying', 'rolling_back',
                          'succeeded', 'failed', 'rolled_back', 'cancelled')),
    reason            text NOT NULL DEFAULT '',
    idempotency_key   text UNIQUE,
    requested_by      text NOT NULL,
    approval_required boolean NOT NULL DEFAULT false,
    approved_by       text,
    approved_at       timestamptz,
    -- Opaque target data captured by Plan before Apply, e.g. the Helm
    -- revision to roll back to. Written once so a retried attempt cannot
    -- overwrite it with the half-applied new revision.
    target_state      jsonb,
    previous_version  text,
    attempts          integer NOT NULL DEFAULT 0,
    lease_owner       text,
    lease_expires_at  timestamptz,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now(),
    started_at        timestamptz,
    finished_at       timestamptz
);

-- At most one active deployment per (service, environment). The predicate must
-- match state.Active in Go.
CREATE UNIQUE INDEX deployments_one_active
    ON deployments (service, environment)
    WHERE status IN ('pending', 'running', 'verifying', 'rolling_back');

-- Queue scan: only active rows, oldest first.
CREATE INDEX deployments_queue
    ON deployments (created_at)
    WHERE status IN ('pending', 'running', 'verifying', 'rolling_back');

CREATE INDEX deployments_history
    ON deployments (service, environment, created_at DESC);

-- Append-only audit trail and progress log.
CREATE TABLE deployment_events (
    id            bigserial PRIMARY KEY,
    deployment_id uuid NOT NULL REFERENCES deployments (id) ON DELETE CASCADE,
    created_at    timestamptz NOT NULL DEFAULT now(),
    type          text NOT NULL,
    actor         text NOT NULL DEFAULT '',
    message       text NOT NULL
);

CREATE INDEX deployment_events_by_deployment ON deployment_events (deployment_id, id);
