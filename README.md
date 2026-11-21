# shipyard

**One API and CLI to deploy services to Kubernetes (Helm) and to VMs / Windows hosts (Ansible)** — with a durable state machine, per-(service, environment) locking, idempotent requests, Prometheus health gates, automatic rollback, an audit trail and metrics. Built to sit behind GitLab CI: a job runs `shipyard deploy --wait` and needs no cluster credentials.

> Personal project, started November 2026, to explore what a next-generation internal deployment system looks like when it is kept boring: one Go binary, PostgreSQL, no message broker. It has no production users. Design notes: [docs/architecture.md](docs/architecture.md).

Excerpt from the kind e2e test (`make e2e`), Helm debug lines trimmed:

```text
$ shipyard deploy --service hello --env stage --version 1.1.0-faulty --wait
deployment 78519903-c62f-4778-ba73-0ab41a54b624 created: hello 1.1.0-faulty → stage [pending]
  21:43:49  created  deploy 1.1.0-faulty of hello to stage
  21:43:50  claimed  claimed by shipyard-worker-d9c558b6-nhprr (attempt 1, status running)
  21:43:50  plan     helm upgrade hello in namespace hello-stage from revision 1 (chart hello-0.1.0) with version=1.1.0-faulty
  21:43:52  log      helm upgrade hello: revision 2 deployed
  21:43:52  state    running → verifying
  21:43:52  gate     gate error-ratio: watching sum(rate(hello_http_requests_total{…,version="1.1.0-faulty",code="500"}[30s])) / sum(…) < 0.05 for 30s (initial delay 30s)
  21:44:22  gate     gate error-ratio: value 0.495 < 0.05 does not hold
  21:44:22  state    verifying → rolling_back: gate error-ratio failed: value 0.495 < 0.05 does not hold
  21:44:22  log      helm rollback hello to revision 1
  21:44:24  state    rolling_back → rolled_back
deployment 78519903-c62f-4778-ba73-0ab41a54b624 rolled_back in 34s
error: deployment 78519903-… ended rolled_back: gate error-ratio failed: value 0.495 < 0.05 does not hold
$ echo $?
1
$ helm history hello -n hello-stage
REVISION  STATUS      CHART        DESCRIPTION
1         superseded  hello-0.1.0  Install complete
2         superseded  hello-0.1.0  Upgrade complete
3         deployed    hello-0.1.0  Rollback to 1
```

## Why

Deploying from CI scripts (`helm upgrade` in a job, `ansible-playbook` in another) spreads credentials into every pipeline, has no lock (two pipelines deploy the same environment at once), no single history, and "did it work?" means "did the command exit 0". shipyard moves that into one service:

| Problem | shipyard |
|---|---|
| Two pipelines deploy the same env concurrently | At most one active deployment per (service, env), enforced by a **partial unique index** in PostgreSQL |
| CI retries create duplicate deployments | **Idempotency key** (derived from `CI_JOB_ID` automatically) |
| Worker dies mid-deploy | **Lease + heartbeat**: another worker resumes at the interrupted step |
| Pods Ready but the release returns 500s | **Health gates**: PromQL thresholds that must hold for N minutes, else **automatic rollback** |
| Credentials for clusters/hosts in every pipeline | Only shipyard holds them; CI authenticates with a **GitLab OIDC id_token** |
| "Who deployed what, when, why did it fail?" | **Audit trail** per deployment, status page, `/metrics` |
| Kubernetes *and* Windows/Hyper-V/VM products | One `Target` interface: `helm`, `ansible` (SSH or WinRM), `noop` |

## 60-second quickstart (docker compose)

Requires Docker. Starts PostgreSQL, Prometheus, `shipyard server` and `shipyard worker` with a `noop` target and a real Prometheus gate.

```bash
docker compose up -d --build
go build -o bin/shipyard ./cmd/shipyard            # or: docker compose exec server shipyard …
export SHIPYARD_URL=http://localhost:8080 SHIPYARD_TOKEN=demo-token

bin/shipyard deploy --service hello --env stage --version 1.0.0 --wait   # succeeds
bin/shipyard deploy --service hello --env stage --version 1.1.0-bad --wait  # verify fails → rolled back, exit 1
bin/shipyard rollback --service hello --env stage --wait                 # previous good version again
bin/shipyard status

# protected environment: needs a second person with the approve role
bin/shipyard deploy --service hello --env prod --version 1.0.0          # waits for approval
SHIPYARD_TOKEN=demo-approver bin/shipyard approve <id>

open http://localhost:8080             # status page (server-rendered, no JS)
curl -s localhost:9091/metrics | grep shipyard_deployments_total
```

`docker compose down -v` removes everything. The demo tokens are in [deploy/compose/shipyard.yaml](deploy/compose/shipyard.yaml) and are for local use only.

## Architecture

```mermaid
flowchart LR
  subgraph CI["GitLab CI job"]
    CLI["shipyard deploy --wait"]
  end
  CLI -- "REST + bearer token / OIDC JWT" --> API
  subgraph shipyard
    API["server<br/>REST API · status page · /metrics"]
    W1["worker 1"]
    W2["worker N"]
  end
  API -- "INSERT deployment<br/>(unique index = lock)" --> PG[("PostgreSQL<br/>deployments = queue<br/>deployment_events = audit")]
  W1 & W2 -- "SELECT … FOR UPDATE SKIP LOCKED<br/>lease + heartbeat" --> PG
  W1 -- "Helm SDK" --> K8S["Kubernetes clusters"]
  W1 -- "ansible-playbook (SSH/WinRM)" --> VMS["Linux VMs · Windows/IIS · Hyper-V hosts"]
  W1 -- "PromQL health gates" --> PROM["Prometheus / VictoriaMetrics"]
```

* **server** — stateless; validates requests, creates deployments, serves reads, status page and metrics. Scale horizontally.
* **worker** — claims deployments from the table, drives the state machine, calls targets and gates. Scale horizontally; concurrency per worker is configurable.
* **PostgreSQL** — the only stateful component: source of truth, work queue and lock manager. Why not RabbitMQ/Kafka: [ADR 0001](docs/adr/0001-postgres-queue.md).

### Deployment state machine

```mermaid
stateDiagram-v2
  [*] --> pending
  pending --> running: claim (approved if protected)
  pending --> cancelled: cancel
  running --> verifying: applied
  running --> rolling_back: apply failed
  running --> failed: abort (nothing to roll back to)
  verifying --> succeeded: target verify + gates passed
  verifying --> rolling_back: verify or gate failed
  verifying --> failed: abort
  rolling_back --> rolled_back: rollback done
  rolling_back --> failed: rollback failed
  succeeded --> [*]
  failed --> [*]
  rolled_back --> [*]
  cancelled --> [*]
```

The transition function is pure (`internal/state`) and exhaustively table-tested; the store refuses any transition it does not allow.

## CLI

One binary for both sides:

| Command | Purpose |
|---|---|
| `shipyard migrate` | Apply embedded SQL migrations (advisory-locked, safe to run concurrently) |
| `shipyard server` | REST API, status page, `/metrics`, `/healthz`, `/readyz` |
| `shipyard worker` | Deployment worker with its own `/metrics`, `/healthz`, `/readyz` on `:9091` |
| `shipyard deploy --service S --env E --version V [--wait] [--timeout 30m]` | Request a deployment; with `--wait` stream the audit trail |
| `shipyard rollback --service S --env E [--version V] [--wait]` | Deploy the previous successful version again |
| `shipyard status [ID] [--service S] [--env E] [--json]` | Service matrix + recent deployments, or one deployment with events |
| `shipyard approve ID` / `shipyard cancel ID` | Approve a protected deployment / cancel a pending one |
| `shipyard hash-token [--generate]` | Print the SHA-256 for `auth.tokens[].sha256` |

Client commands read `SHIPYARD_URL` and `SHIPYARD_TOKEN`. Exit codes: `0` succeeded, `1` failed/rolled back/cancelled, `2` usage or API error, `3` `--wait` timed out (the deployment continues).

### REST API

| Method & path | Role | Notes |
|---|---|---|
| `POST /api/v1/deployments` | deploy | `{"service","environment","version","idempotencyKey"}` or `Idempotency-Key` header. `201` created, `200` replay, `409` another deployment active (`activeId`), `422` key reused with other params |
| `POST /api/v1/rollbacks` | deploy | same body, `version` optional |
| `GET /api/v1/deployments[?service=&environment=&limit=]` | read | newest first |
| `GET /api/v1/deployments/{id}` · `…/{id}/events?after=N` | read | events are the audit trail |
| `POST /api/v1/deployments/{id}/approve` | approve | requester cannot approve their own deployment |
| `POST /api/v1/deployments/{id}/cancel` | deploy | pending only |
| `GET /api/v1/services` | read | service × environment matrix with current versions |

## Configuration reference

One YAML file (`--config`, env `SHIPYARD_CONFIG`) for server and worker. Unknown keys are errors; all problems are reported at once. Full example: [examples/shipyard.yaml](examples/shipyard.yaml).

| Key | Default | Description |
|---|---|---|
| `database.url` | — | PostgreSQL URL. Env `SHIPYARD_DATABASE_URL` overrides |
| `server.listen` / `server.shutdownTimeout` | `:8080` / `15s` | Env `SHIPYARD_LISTEN` |
| `auth.anonymousRead` | `false` | Allow unauthenticated GETs (status page) |
| `auth.tokens[]` | — | `{name, sha256, roles: [deploy, approve]}` static tokens, stored hashed |
| `auth.oidc` | — | `{issuer, jwksURL, audience, roles, allowedProjects, subjectClaim}`: JWT bearer tokens (GitLab `id_tokens`), signature checked against the JWKS (RS256/ES256), plus `iss`, `aud`, `exp`; `allowedProjects` globs match GitLab's `project_path` claim |
| `worker.concurrency` | `2` | Deployments processed in parallel per worker. Env `SHIPYARD_WORKER_CONCURRENCY` |
| `worker.pollInterval` | `2s` | Queue poll period |
| `worker.leaseDuration` / `worker.heartbeatInterval` | `60s` / `15s` | Lease length and renewal period (heartbeat must be shorter) |
| `worker.maxAttempts` | `3` | Claims per deployment before giving up (crash loops) |
| `worker.shutdownTimeout` | `5m` | Drain time for in-flight deployments on SIGTERM |
| `worker.retry` | `{attempts: 4, initial: 2s, max: 30s}` | Exponential backoff with full jitter for *transient* target errors |
| `worker.metricsListen` | `:9091` | Worker metrics/health address |
| `prometheus.url` / `.timeout` | — / `10s` | Health gate data source (any Prometheus-compatible API, e.g. VictoriaMetrics) |
| `targets.<name>.type` | — | `helm`, `ansible` or `noop` |
| `targets.<name>.helm` | | `{kubeconfig, context, timeout: 5m}`; empty kubeconfig = in-cluster |
| `targets.<name>.ansible` | | `{inventory, binary: ansible-playbook, timeout: 30m, env}` |
| `environments.<name>.protected` | `false` | Require an approval before the deployment starts |
| `services.<svc>.environments.<env>.target` | — | Target name |
| `….params` | | Target parameters, below |
| `….gates[]` | | `{name, query, op, threshold, initialDelay, for, interval: 15s, onNoData: fail}` |

**Helm params:** `chart` (path, `oci://…` or `repo/name`), `chartVersion`, `release` (default service), `namespace` (default `<service>-<env>`), `createNamespace`, `versionKey` (values path receiving the version, default `image.tag`), `values`.
**Ansible params:** `playbook`, `rollbackPlaybook` (default: playbook with the previous version), `verifyPlaybook`, `inventory`, `limit`, `tags`, `extraVars`. Playbooks receive `shipyard_service`, `shipyard_environment`, `shipyard_version`, `shipyard_deployment_id`, `shipyard_action` (`deploy`/`verify`/`rollback`). Exit code 3 (unreachable hosts) is retried. Example for IIS over WinRM: [examples/ansible/deploy-iis.yml](examples/ansible/deploy-iis.yml) (illustrative, syntax-checked in CI). Use the `shipyard:ansible` image (`docker build --target ansible`) which contains ansible-core, pywinrm and the Windows collections.
**Noop params:** `delay`, `failApplyVersions`, `failVerifyVersions` (globs) — for demos and tests.
**Gate queries** are Go templates with `{{ .Service }}`, `{{ .Environment }}`, `{{ .Version }}`, `{{ .DeploymentID }}`. Every returned sample must satisfy `op threshold` at each `interval` for `for`; the first breach fails the gate. `NaN` (0/0 ratios) counts as no data.

### Metrics

| Metric | Process |
|---|---|
| `shipyard_deployments_total{service,env,status}` | worker |
| `shipyard_deployment_duration_seconds{service,env,status}` (histogram) | worker |
| `shipyard_gate_results_total{service,env,result}` | worker |
| `shipyard_target_retries_total{target,step}` | worker |
| `shipyard_worker_heartbeats_total{worker,result}`, `shipyard_worker_last_heartbeat_timestamp_seconds{worker}`, `shipyard_worker_active_deployments` | worker |
| `shipyard_queue_depth{status}` (read from PostgreSQL at scrape time, incl. `awaiting_approval`) | server |
| `shipyard_http_requests_total{route,code}`, `shipyard_http_request_duration_seconds{route}` | server |

Logs are JSON (`log/slog`) with `deployment_id`, `service`, `env`, `version` on every worker line. `SHIPYARD_LOG_LEVEL=debug|info|warn|error`.

## Running on Kubernetes

```bash
kubectl create secret generic shipyard-db --from-literal=url='postgres://…'
helm upgrade --install shipyard deploy/helm/shipyard -f my-values.yaml
```

The chart runs server and worker as separate Deployments (non-root, read-only root filesystem, all capabilities dropped, seccomp `RuntimeDefault`), migrations as a `pre-install,pre-upgrade` hook Job, PodDisruptionBudgets, optional ServiceMonitor, and a Role per target namespace for the worker (`rbac.namespaces`). Values for a full example: [test/e2e/values.yaml](test/e2e/values.yaml).

## Development

```bash
make test        # starts postgres:17 in Docker, runs go test -race ./... incl. integration tests
make lint        # go vet + golangci-lint
make helm-lint   # helm lint + kubeconform for both charts
make e2e         # kind: install shipyard via its chart, deploy good + faulty versions, assert rollback
```

PostgreSQL integration tests use `SHIPYARD_TEST_DATABASE_URL` and create a throwaway database per test; without it they are skipped. CI runs on GitHub Actions ([.github/workflows/ci.yml](.github/workflows/ci.yml)) and has a GitLab equivalent ([.gitlab-ci.yml](.gitlab-ci.yml)). How a product team calls shipyard from GitLab: [examples/gitlab-ci.yml](examples/gitlab-ci.yml).

Docs: [architecture](docs/architecture.md) · [ADR 0001: PostgreSQL as the queue](docs/adr/0001-postgres-queue.md) · [runbook](docs/runbook.md) · [walkthrough (RU)](docs/learn.md)

## Roadmap

- Ephemeral environments: `shipyard env create --ttl 4h` for review apps, with a reaper that tears them down (Helm uninstall / namespace delete).
- Progressive delivery: canary steps (weight 10 → 50 → 100) with gates between steps.
- More targets: Terraform (plan/apply with saved plans), Hyper-V/SCVMM via PowerShell, Argo CD (sync + health).
- Deployment windows and freeze periods per environment; Slack/Mattermost notifications.
- `LISTEN/NOTIFY` to wake workers instead of polling; partitioning `deployment_events` by month.
- OpenAPI spec and a generated Go client; Grafana dashboard JSON.

## Known limitations

- Helm's `Rollback` action has no context parameter, so a rollback is bounded by the Helm timeout rather than by cancellation.
- Helm charts must be reachable from the worker (local path, OCI or HTTP repository); there is no chart upload API.
- One Prometheus endpoint for all gates; multi-cluster setups need a global view (Thanos, VictoriaMetrics cluster).
- No UI actions: the status page is read-only by design; actions go through the authenticated API/CLI.

## License

[MIT](LICENSE)
