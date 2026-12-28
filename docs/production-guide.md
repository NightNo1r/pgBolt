# Production Guide

Operational guidance for running PgBolt in production on PostgreSQL and Kubernetes.

## PostgreSQL Tuning

- Use a dedicated schema or database for PgBolt when possible so autovacuum and connection limits can be tuned independently of OLTP tables.
- Tune autovacuum more aggressively on hot queue/completion tables (`autovacuum_vacuum_scale_factor = 0.01`, `autovacuum_analyze_scale_factor = 0.005`) to keep claim indexes compact.
- Monitor partition creation horizon (`pgbolt.partitions.horizon_days`, `pgbolt.partitions.today_missing`) and retention pins (`pgbolt.retention.pinned_partitions`).
- Keep job payloads small. Store large blobs in object storage and pass keys/IDs in job arguments.

## PgBouncer Transaction Mode

- Standard job operations (enqueue, claim, heartbeat, ack/fail, workflow submission) work in transaction pooling mode using `READ COMMITTED` transactions.
- Keep `No Reset On Close` / prepared statement settings aligned with Npgsql 10 (`Max Auto Prepare=0` when using PgBouncer without protocol-level prepared statement tracking).
- Session-scoped features such as `LISTEN/NOTIFY` wakeup require a dedicated direct/session-pooled connection rather than a transaction-pooled endpoint; polling continues to work if notifications are unavailable.

## Kubernetes Shutdown Timing

Ensure Kubernetes gives workers enough time to drain in-flight jobs before `SIGKILL`:

```
terminationGracePeriodSeconds > ShutdownTimeout + drain buffer (e.g., 10–15s)
```

- Set `HostOptions.ShutdownTimeout` alongside PgBolt's shutdown timeout so the host does not abort draining early.
- Keep `LeaseDuration` comfortably larger than `HeartbeatInterval` (at least 3x) so transient GC pauses or DB failovers do not spuriously expire active leases.

## Health Checks

- Expose liveness on process responsiveness (do not fail liveness solely on transient PostgreSQL blips).
- Expose readiness on database connectivity and worker loop health.
- Alert on `pgbolt.lease.heartbeat_lost`, `pgbolt.resolver.lag`, `pgbolt.storage.errors`, and `pgbolt.partitions.today_missing`.

## Maintenance Topology

- Enable `RunMaintenance = true` on a dedicated deployment or subset of workers (coordinated by PostgreSQL advisory locks) to run workflow resolution, retention, partition creation, and stats snapshots.
- Avoid running heavy retention/stats maintenance on latency-critical web pods.
- Remember that workflow continuations and batch cancellation require at least one running server with `RunMaintenance = true`.

## Online Migrations (`V002+`)

- Run schema migrations from a single init job or controlled deployment step rather than racing across many replicas on startup.
- Keep `V002+` migrations expand-and-contract: add nullable columns or new indexes concurrently first, deploy application code reading/writing both shapes, then contract in a subsequent release.
- Use `[JobAlias("old.name")]` during rolling deployments when renaming a job type so older queued messages remain executable until drained.

## Reverse Proxy & `X-Forwarded-Prefix`

- When mounting `PgBolt.Dashboard` behind a path-rewriting ingress/reverse proxy, enable `ForwardedHeadersMiddleware` with explicit `KnownProxies` / `KnownIPNetworks` and set `options.TrustForwardedPrefix = true` in `AddPgBoltDashboard`.
- Forward `X-Forwarded-Proto`, `X-Forwarded-Host`, and `X-Forwarded-Prefix` so htmx requests, redirects, and embedded asset links resolve under the external base path.

## PII Redaction & Payload Retention

- Prefer passing references (IDs) over raw personal data in job arguments and headers.
- Register an `IJobArgsRedactor` implementation to redact sensitive keys in args JSON and exception messages/stack traces.
- Configure OpenTelemetry `CardinalityLimit` via `AddPgBoltInstrumentation(o => o.CardinalityLimit = ...)` to protect metric backends from unbounded tag growth.
