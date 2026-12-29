# Production Guide

Operational guidance for running PgBolt in production on PostgreSQL and Kubernetes.

## PostgreSQL Tuning

- Use a dedicated schema or database for PgBolt when possible so autovacuum and connection limits can be tuned independently of OLTP tables.
- Tune autovacuum more aggressively on hot queue/completion tables (`autovacuum_vacuum_scale_factor = 0.01`, `autovacuum_analyze_scale_factor = 0.005`) to keep claim indexes compact.
- Monitor partition creation horizon (`pgbolt.partitions.horizon_days`, `pgbolt.partitions.today_missing`) and retention pins (`pgbolt.retention.pinned_partitions`).
- Keep job payloads small. Store large blobs in object storage and pass keys/IDs in job arguments.

## Multi-Host High Availability

Npgsql supports comma-separated hosts with target session attributes for automatic primary discovery and failover:

```
Host=pg-primary.internal:5432,pg-standby.internal:5432;Target Session Attributes=read-write;Database=app;Username=pgbolt_worker;Password=...
```

For read-only dashboard traffic, point `PgBoltDashboardOptions.ReadDataSource` at a standby replica (`Target Session Attributes=prefer-standby`).

## PgBouncer Transaction Mode

- Standard job operations (enqueue, claim, heartbeat, ack/fail, workflow submission, recurring scheduling) work in `pool_mode=transaction` using `READ COMMITTED` transactions.
- PgBolt intentionally uses stateless polling (with in-process wakeup for co-located producers via `InProcessWakeupSignal`) so zero persistent connections are pinned per pod and PgBouncer transaction pooling works everywhere.
- `No Reset On Close=true` is enabled automatically on PgBolt's connection string so prepared statements work safely when PgBouncer sets `max_prepared_statements > 0`. Leave `UsePreparedStatements = false` (the default) unless your pool version tracks protocol-level prepared statements.

## Kubernetes Shutdown Timing

Ensure Kubernetes gives workers enough time to drain in-flight jobs before `SIGKILL`:

```
terminationGracePeriodSeconds > ShutdownTimeout + AckFlushInterval + drain buffer (e.g., 10–15s)
```

- Set `HostOptions.ShutdownTimeout` alongside PgBolt's shutdown timeout so the host does not abort draining early.
- Keep `LeaseDuration` comfortably larger than `HeartbeatInterval` (at least 3×) so transient GC pauses or DB failovers do not spuriously expire active leases.

## Kubernetes Health Checks (Liveness vs Readiness)

Separate process liveness from database/worker readiness so transient PostgreSQL blips remove a pod from traffic without causing a restart storm:

```csharp
builder.Services.AddHealthChecks()
    // Liveness: in-process fatal worker/startup faults only (no transient DB dependency).
    .AddPgBoltLivenessHealthCheck(tags: ["live"])
    // Readiness: PostgreSQL connectivity + schema initialization + worker health.
    .AddPgBoltHealthChecks(tags: ["ready"]);
```

Client-only API services without `AddPgBoltServer` should register `.AddPgBoltDatabaseHealthCheck(tags: ["ready"])`.

## Least-Privilege PostgreSQL Roles & Ownership

Separate DDL ownership (migrations and partition creation/retention) from runtime DML roles:

```sql
-- Owner/migration role (used only by initContainer / migration job and maintenance pod)
CREATE ROLE pgbolt_owner LOGIN PASSWORD '...';
ALTER SCHEMA pgbolt OWNER TO pgbolt_owner;

-- Runtime producer/worker role (DML only)
CREATE ROLE pgbolt_app LOGIN PASSWORD '...';
GRANT USAGE ON SCHEMA pgbolt TO pgbolt_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA pgbolt TO pgbolt_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA pgbolt TO pgbolt_app;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA pgbolt TO pgbolt_app;

-- Ensure future partitions created by pgbolt_owner inherit DML grants
ALTER DEFAULT PRIVILEGES FOR ROLE pgbolt_owner IN SCHEMA pgbolt
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO pgbolt_app;
ALTER DEFAULT PRIVILEGES FOR ROLE pgbolt_owner IN SCHEMA pgbolt
    GRANT USAGE, SELECT ON SEQUENCES TO pgbolt_app;
ALTER DEFAULT PRIVILEGES FOR ROLE pgbolt_owner IN SCHEMA pgbolt
    GRANT EXECUTE ON FUNCTIONS TO pgbolt_app;
```

On runtime pods using `pgbolt_app`, set:

- `AutoMigrate = false`
- `EnsurePartitionsOnStartup = false`
- `RunMaintenance = false` (enable `RunMaintenance = true` only on a maintenance deployment running with `pgbolt_owner` or apply migrations/partitions from a Kubernetes `initContainer` / CronJob).

## EF Core / Dapper Transactional Outbox

Enqueue jobs in the exact same PostgreSQL transaction as business data, then wake co-located workers after commit via `IPgBoltWakeupNotifier`:

```csharp
// Dapper / raw Npgsql example
await using var conn = await dataSource.OpenConnectionAsync(ct);
await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);

await conn.ExecuteAsync(
    "INSERT INTO orders (id, total) VALUES (@Id, @Total)",
    new { order.Id, order.Total }, tx);

await jobClient.EnqueueAsync(
    new OrderCreatedArgs(order.Id),
    new EnqueueOptions { Queue = "orders", Transaction = tx }, ct);

await tx.CommitAsync(ct);

// Optional zero-latency wakeup for workers in the same process:
wakeupNotifier.NotifyEnqueued("orders");
```

With EF Core, retrieve the current `NpgsqlTransaction` via `dbContext.Database.CurrentTransaction?.GetDbTransaction()` inside a `SaveChanges` transaction scope (or queue notifications in a `DbTransactionInterceptor.TransactionCommittedAsync` override and invoke `wakeupNotifier.NotifyEnqueued(queue)` only after commit succeeds).

## Maintenance Topology

- Enable `RunMaintenance = true` on a dedicated deployment or subset of workers (coordinated by PostgreSQL advisory locks) to run workflow resolution, retention, partition creation, and stats snapshots.
- Avoid running heavy retention/stats maintenance on latency-critical web pods.
- Workflow continuations and batch cancellation require at least one running server with `RunMaintenance = true`.

## Online Migrations (`V002+`)

- Run schema migrations from a single init job or controlled deployment step rather than racing across many replicas on startup.
- Keep `V002+` migrations expand-and-contract: add nullable columns or new indexes concurrently first (as in `V005__online_indexes.sql`), deploy application code reading/writing both shapes, then contract in a subsequent release.
- Use `[JobAlias("old.name")]` and `IJobArgsUpcaster` during rolling deployments when renaming a job type or evolving payload schemas so queued messages remain executable until drained.

## NativeAOT & `PgBolt.Dashboard`

- `PgBolt.Abstractions`, `PgBolt.Postgres`, `PgBolt.Server`, `PgBolt.OpenTelemetry`, `PgBolt.Testing.Fakes`, and `PgBolt.Cli` set `IsAotCompatible = true` and carry the `aot` NuGet tag.
- `PgBolt.Dashboard` sets `IsAotCompatible = false` (Razor component reflection). If your worker services publish with NativeAOT, deploy `PgBolt.Dashboard` as a separate ASP.NET Core process sharing the same PostgreSQL database and schema.

## Reverse Proxy & `X-Forwarded-Prefix`

- When mounting `PgBolt.Dashboard` behind a path-rewriting ingress/reverse proxy, enable `ForwardedHeadersMiddleware` with explicit `KnownProxies` / `KnownIPNetworks` and set `options.TrustForwardedPrefix = true` in `AddPgBoltDashboard`.
- Forward `X-Forwarded-Proto`, `X-Forwarded-Host`, and `X-Forwarded-Prefix` so htmx requests, redirects, and embedded asset links resolve under the external base path.

## PII Redaction & Monitoring

- Prefer passing references (IDs) over raw personal data in job arguments and headers.
- Register an `IJobArgsRedactor` implementation (or `PgBoltDashboardOptions.ArgsRedactor`) to redact sensitive keys in args JSON and exception text.
- Configure OpenTelemetry `CardinalityLimit` via `AddPgBoltInstrumentation(o => o.CardinalityLimit = ...)` and enable `.AddMeter("Npgsql")` for connection pool visibility.
- Import [monitoring/grafana/pgbolt-dashboard.json](../monitoring/grafana/pgbolt-dashboard.json), load [monitoring/prometheus/pgbolt-alerts.yaml](../monitoring/prometheus/pgbolt-alerts.yaml), and follow [docs/runbooks.md](runbooks.md) for incident response.
