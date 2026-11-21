# ADR 0001: PostgreSQL (`SELECT … FOR UPDATE SKIP LOCKED`) as the work queue

* Status: accepted
* Date: 2026-11-21

## Context

Workers must pick up deployments reliably, a crashed worker's deployment must be resumed, two deployments of the same service to the same environment must never run concurrently, and every state change must be auditable.

The volume is small: even a large organisation produces thousands of deployments per day, not thousands per second. Each deployment runs for minutes. The hard requirements are correctness and operability, not throughput.

Options considered:

1. **PostgreSQL table as the queue** — workers claim rows with `SELECT … FOR UPDATE SKIP LOCKED`, a lease column marks ownership.
2. **RabbitMQ** (or SQS) — publish a message per deployment, workers consume with manual acks.
3. **Kafka / NATS JetStream** — a log of deployment commands.
4. **Temporal / Argo Workflows** — a workflow engine.

## Decision

Use the `deployments` table in PostgreSQL as the queue (option 1).

## Rationale

* **One source of truth.** The deployment row *is* the job. With a broker the state lives in two systems and every handler has to keep them consistent (the dual-write problem: commit the row, then publish — what if the publish fails? Outbox pattern, relays, more moving parts).
* **Locking for free.** "At most one active deployment per (service, environment)" is a partial unique index. With a broker it needs a separate distributed lock with its own failure modes.
* **Transactions.** Claiming a row, changing its status and writing the audit event commit atomically.
* **Leases give at-least-once with resumption.** A worker that crashes stops heartbeating; after `lease_expires_at` the row is claimable again and keeps its status, so the next worker resumes at the interrupted step. Every write is fenced by `lease_owner`, so a "zombie" worker that wakes up late cannot overwrite its successor's work.
* **Operations.** The team already runs and backs up PostgreSQL. No extra cluster to run, monitor, upgrade and secure. Debugging a stuck deployment is a `SELECT`.
* **Throughput is sufficient.** `SKIP LOCKED` lets many workers poll concurrently without blocking each other; a poll every few seconds per worker is negligible load. The queue scan uses a partial index containing only active rows.

## Consequences

* Polling adds up to `worker.pollInterval` latency (2 s by default). Acceptable for deployments that take minutes; `LISTEN/NOTIFY` can remove it later without changing the model.
* PostgreSQL availability is shipyard availability. Running it highly available (Patroni, a managed service) is a prerequisite for production; see the runbook for failover behaviour.
* Long-running work must not hold a transaction open: claims are short transactions and ownership is expressed by the lease, not by a row lock.
* Fan-out to other consumers (notifications, analytics) is not built in. If needed, add an outbox table read by a relay, or logical replication — still without making the broker the source of truth.

## When to revisit

* Sustained thousands of claims per second, or many consumer types needing their own subscriptions → a broker with an outbox.
* Multi-step workflows with timers, human signals and long sleeps across days → evaluate Temporal before growing a home-made workflow engine.
