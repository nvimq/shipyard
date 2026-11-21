# Runbook

Commands assume `psql "$SHIPYARD_DATABASE_URL"` and `SHIPYARD_URL`/`SHIPYARD_TOKEN` for the CLI.

## Quick health check

```bash
curl -fsS $SHIPYARD_URL/readyz                # server + database
shipyard status                               # matrix + recent deployments
curl -s <worker>:9091/metrics | grep -E 'shipyard_(worker_last_heartbeat|worker_active|queue_depth)'
```

Useful alerts:

```promql
# Queue is not draining
shipyard_queue_depth{status="pending"} > 0 and on() (time() - max(shipyard_worker_last_heartbeat_timestamp_seconds)) > 120
# Deployments ending in failure (rollback failed)
increase(shipyard_deployments_total{status="failed"}[1h]) > 0
# Heartbeats are failing (database trouble)
increase(shipyard_worker_heartbeats_total{result!="ok"}[5m]) > 0
```

## A deployment is stuck

1. Look at it: `shipyard status <id>` — the last events show the step and the worker (`claimed by …`).
2. Which state?
   * **pending, `awaiting approval`** — needs `shipyard approve <id>` by someone with the approve role, or `shipyard cancel <id>`.
   * **pending, approved or not protected** — no worker is claiming. Check worker pods/logs and `shipyard_worker_last_heartbeat_timestamp_seconds`. Workers log `claim failed` if they cannot reach the database.
   * **running / verifying / rolling_back** — check the lease:

     ```sql
     SELECT id, status, lease_owner, lease_expires_at, attempts, now() FROM deployments WHERE id = '<id>';
     ```

     If `lease_expires_at` keeps moving forward, the worker is alive and working: Helm may be waiting for pods (`kubectl get pods -n <ns>`, `helm status`), or a gate is inside its `for` window (`gate …: ok […]` events every interval). If the lease is in the past, any worker will resume it within `pollInterval`.
3. A target is genuinely hung (e.g. playbook waiting on a host): restart the worker pod. On SIGTERM it waits `shutdownTimeout`, then releases the lease; another worker resumes. A Helm release left in `pending-*` is marked failed automatically on the resumed attempt.
4. Last resort, give up on a deployment manually (records the operator in the audit trail):

   ```sql
   BEGIN;
   UPDATE deployments SET status = 'failed', reason = 'aborted manually by <you>: <why>',
          finished_at = now(), lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
    WHERE id = '<id>' AND status IN ('running', 'verifying', 'rolling_back');
   INSERT INTO deployment_events (deployment_id, type, actor, message)
   VALUES ('<id>', 'state', '<you>', 'aborted manually: <why>');
   COMMIT;
   ```

   Then verify the target state yourself (`helm history <release> -n <ns>`, the hosts) — shipyard no longer guarantees it.

## A worker crashed

Nothing to do in the common case: its leases expire after `worker.leaseDuration` and other workers resume the deployments (`claimed by <other> (attempt 2, status …)` in the events). Check:

```sql
SELECT id, service, environment, status, lease_owner, lease_expires_at, attempts
  FROM deployments WHERE status IN ('running', 'verifying', 'rolling_back');
```

If a deployment hits `worker.maxAttempts` (crash loop, e.g. the worker OOMs on a huge chart), it is failed — rolled back if a rollback point exists. Fix the cause (memory limit, chart) and deploy again.

## Rollback failed (`failed` with "rollback failed")

The target is in an unknown state. Read the events for the error, then repair by hand, e.g.:

```bash
helm history <release> -n <namespace>
helm rollback <release> <last-good-revision> -n <namespace> --wait
```

Afterwards record the real state by deploying the known-good version through shipyard (`shipyard rollback --service … --env … --version <good>`), so the history and `CurrentVersion` are correct again.

## Database failover

shipyard keeps no state outside PostgreSQL and uses short transactions, so a failover (Patroni, RDS/Cloud SQL Multi-AZ) looks like a brief outage:

* API requests fail with 5xx during the switch; the CLI retries idempotent requests (GETs and creates with an idempotency key) with backoff, so `--wait` usually rides it out.
* Workers' heartbeats fail (`shipyard_worker_heartbeats_total{result="error"}`); target calls already in progress continue. If the outage outlasts `leaseDuration`, another worker may resume the deployment after recovery and the original worker gets `ErrLeaseLost` on its next write and stops — Apply is idempotent, so the double execution is safe.
* pgx reconnects automatically; no restart needed. If the DNS name/endpoint changes, update the `shipyard-db` Secret and restart pods.
* After an asynchronous-replication failover the last transactions may be lost: check the newest `deployment_events` against what actually happened in the target (`helm history`).

## Rotating API tokens

Static tokens are listed with their hash; several can be valid at once, which makes rotation zero-downtime:

1. `shipyard hash-token --generate` → new token and hash.
2. Add the hash as a new entry (e.g. `name: gitlab-ci-2026-12`) in `auth.tokens`, roll out the config (Helm upgrade restarts pods via the config checksum).
3. Update the CI/CD variable (`SHIPYARD_TOKEN`, masked + protected) to the new token.
4. Watch the server logs: requests from the old principal (`token:gitlab-ci-2026-11`) should stop.
5. Remove the old entry and roll out again.

If a token leaked: remove its entry immediately and roll out; the audit trail (`requested_by`) shows what it was used for. Better: switch pipelines to OIDC `id_tokens` so there is nothing long-lived to leak.

## OIDC signing key rotation

Nothing to do: keys are fetched from `jwksURL` and refreshed when a token carries an unknown `kid`.

## Upgrading shipyard

`helm upgrade` runs the migrations Job first (advisory-locked, transactional per file). Workers drain in-flight deployments for up to `shutdownTimeout`; keep `terminationGracePeriodSeconds` larger. Migrations must stay backward compatible for one release (old pods run against the new schema during the rollout).
