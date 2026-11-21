# Architecture

## Components

```mermaid
flowchart TB
  subgraph clients
    CI[GitLab CI job<br/>shipyard deploy --wait]
    Human[Engineer<br/>shipyard approve / status · browser]
  end
  subgraph shipyard
    S[server ×N<br/>internal/api]
    W[worker ×N<br/>internal/worker]
  end
  PG[(PostgreSQL)]
  T1[Helm target<br/>internal/target/helm.go]
  T2[Ansible target<br/>internal/target/ansible.go]
  G[Health gates<br/>internal/gate]
  CI --> S
  Human --> S
  S --> PG
  W --> PG
  W --> T1 --> K8s[(Kubernetes)]
  W --> T2 --> Hosts[(VMs · Windows/IIS)]
  W --> G --> Prom[(Prometheus)]
```

| Package | Responsibility |
|---|---|
| `internal/state` | Pure state machine: states, events, `Next(from, event)` |
| `internal/config` | YAML config, env overrides, defaults, validation |
| `internal/store` | PostgreSQL: migrations, deployment CRUD, queue (`Claim`, leases), audit events |
| `internal/target` | `Target` interface and the `helm`, `ansible`, `noop` implementations; transient error classification |
| `internal/gate` | PromQL health gates against the Prometheus HTTP API |
| `internal/retry` | Exponential backoff with full jitter |
| `internal/worker` | Poll loop, heartbeats, driving a deployment through the state machine |
| `internal/auth` | Static hashed tokens and OIDC JWT (JWKS) verification |
| `internal/api` | REST API, status page, health endpoints, HTTP metrics |
| `internal/client`, `internal/cli` | API client and cobra commands |
| `internal/metrics` | Prometheus collectors |

Dependencies point inwards: `state` and `config` import nothing of ours; `store` imports `state`; `worker` imports `store`, `target`, `gate`; `api` imports `store` and `auth`. Targets know nothing about the database.

## Life of a deployment

```mermaid
sequenceDiagram
  participant CI as shipyard deploy (CI)
  participant API as server
  participant DB as PostgreSQL
  participant W as worker
  participant T as Target (Helm)
  participant P as Prometheus
  CI->>API: POST /api/v1/deployments (Idempotency-Key)
  API->>DB: INSERT … status=pending (unique index = lock)
  API-->>CI: 201 {id}
  loop every pollInterval
    W->>DB: UPDATE … WHERE id = (SELECT … FOR UPDATE SKIP LOCKED) → running, lease
  end
  W->>T: Plan → rollback point (current Helm revision)
  W->>DB: save target_state (once)
  W->>T: Apply (helm upgrade --install --wait)
  W->>DB: running → verifying
  W->>T: Verify (release deployed with our version)
  loop for `for`, every `interval`
    W->>P: GET /api/v1/query
  end
  alt gates hold
    W->>DB: verifying → succeeded
  else breach
    W->>DB: verifying → rolling_back
    W->>T: Rollback(target_state) (helm rollback N --wait)
    W->>DB: rolling_back → rolled_back
  end
  par heartbeat
    W->>DB: lease_expires_at = now() + leaseDuration
  end
  CI->>API: GET …/events?after=N (poll), GET …/{id}
  API-->>CI: terminal status → exit code
```

## Correctness mechanisms

### Lock: partial unique index

```sql
CREATE UNIQUE INDEX deployments_one_active ON deployments (service, environment)
  WHERE status IN ('pending', 'running', 'verifying', 'rolling_back');
```

The database rejects a second active deployment no matter how many API replicas race. The API maps the violation to HTTP 409 with the active deployment's ID. Terminal rows drop out of the index, which releases the lock in the same transaction that finishes the deployment.

### Idempotency

`idempotency_key` is `UNIQUE`. A repeated request with the same key and the same parameters returns the existing deployment (HTTP 200 instead of 201); the same key with different parameters is HTTP 422. The CLI derives the key from `CI_JOB_ID`, so a network failure after the server committed does not create a second deployment when the CLI retries, while re-running the job in GitLab (new job ID) intentionally deploys again.

### Queue, leases and fencing

`Claim` is one statement:

```sql
WITH next AS (
  SELECT id FROM deployments
  WHERE (status = 'pending' AND (NOT approval_required OR approved_at IS NOT NULL))
     OR (status IN (active) AND status <> 'pending' AND lease_expires_at < now())
  ORDER BY created_at LIMIT 1
  FOR UPDATE SKIP LOCKED)
UPDATE deployments SET status = CASE WHEN status = 'pending' THEN 'running' ELSE status END,
  attempts = attempts + 1, lease_owner = $worker, lease_expires_at = now() + $lease …
```

* `SKIP LOCKED` lets concurrent workers skip rows another worker is claiming instead of waiting.
* A row whose lease expired is re-claimed **with its status preserved**: the new worker resumes at `running`, `verifying` or `rolling_back`.
* Every worker write checks `lease_owner = me`; heartbeats fail with `ErrLeaseLost` once another worker took over, and the old worker stops (fencing).
* `attempts` bounds crash loops (`worker.maxAttempts`).
* `target_state` (the rollback point) is written only if still `NULL`, so a resumed attempt cannot replace "revision 3 was live before" with the half-applied new revision.
* On graceful shutdown a worker that could not finish in `shutdownTimeout` expires its own lease so another worker continues immediately.

### Targets must be idempotent

A resumed deployment calls `Apply` again. `helm upgrade --install` with the same values is idempotent; a release left `pending-upgrade` by a crashed worker is marked failed first (safe because the database guarantees nobody else is deploying this release). Ansible playbooks are expected to be idempotent, which is the Ansible norm.

### Retries vs. failures

Targets classify errors: API server unreachable, throttling, `ansible-playbook` exit code 3 (unreachable hosts) are `Transient` and retried with exponential backoff and full jitter. A Helm `--wait` timeout or a failed task is a real failure and leads to rollback. Retrying real failures would only delay the rollback.

### Health gates

Readiness probes answer "is the process up"; gates answer "is the release healthy for users". Each gate is a PromQL instant query evaluated every `interval` for `for`; the first breach fails immediately (no need to wait the full window to roll back). Missing data fails by default (`onNoData: fail`), and three consecutive Prometheus errors fail the gate closed — an outage of the monitoring system must not silently pass a release.

### Approval

Protected environments create the deployment with `approval_required = true`; `Claim` skips it until `approved_at` is set. Approval requires the `approve` role and a different principal than the requester.

## Security model

* Static tokens are stored as SHA-256 hashes and compared in constant time.
* OIDC tokens are verified with `github.com/coreos/go-oidc`: signature against the JWKS (keys cached and refreshed on unknown `kid`), `iss`, `aud`, `exp`; optional `project_path` allow-list. With GitLab `id_tokens` a pipeline holds no long-lived secret.
* Roles: `deploy` (create, rollback, cancel), `approve`. Reads are authenticated unless `auth.anonymousRead`.
* Versions are validated (`^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}$`) before they reach Helm values or Ansible extra vars; Ansible receives variables through a JSON file, never through a shell.
* Only the worker needs infrastructure credentials. In Kubernetes the server pod runs without a service account token; the worker's RBAC is a Role per target namespace.

## Failure modes

| Failure | Effect |
|---|---|
| Worker crash mid-deploy | Lease expires (≤ `leaseDuration`), another worker resumes at the persisted step |
| All workers down | Deployments queue up as `pending`; `shipyard_queue_depth` grows; CI jobs wait or time out with exit 3 |
| PostgreSQL down | API returns 5xx, `/readyz` fails, workers stop claiming; heartbeats fail but in-flight target calls continue until the lease expires; after recovery the deployment is resumed |
| Prometheus down | Gates fail closed after 3 consecutive errors → rollback |
| Rollback fails | Deployment ends `failed` with both reasons; needs a human (runbook) |
