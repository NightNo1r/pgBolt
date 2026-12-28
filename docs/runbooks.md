# PgBolt SRE Runbooks

Actionable incident response playbooks matching [monitoring/prometheus/pgbolt-alerts.yaml](../monitoring/prometheus/pgbolt-alerts.yaml). Replace `pgbolt` with your configured schema name in SQL snippets.

---

## PgBoltTodayPartitionMissing

- **Severity:** Critical
- **Signal:** `max(pgbolt_partitions_today_missing) > 0` for `1m` (log EventId `5009`).
- **Impact:** Enqueue calls fail for new jobs until today's UTC partitions for `jobs` and `job_events` exist.
- **Triage:**
  ```sql
  SELECT relname FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = 'pgbolt' AND relname ~ '^(jobs|job_events)_\d{8}$'
  ORDER BY relname DESC LIMIT 10;

  SELECT pid, state, wait_event_type, wait_event, now() - query_start AS age, left(query, 120)
  FROM pg_stat_activity
  WHERE state <> 'idle' ORDER BY age DESC LIMIT 15;
  ```
- **Immediate Mitigation:** Identify and cancel blocking long transactions on `pgbolt.jobs` or `pgbolt.job_events`. Run `pgbolt` maintenance or restart a pod with `RunMaintenance = true` and DDL ownership privileges (or run `PgBoltMigrations` / maintenance job with higher `PartitionLockTimeout`).
- **Root-Cause Fix:** Ensure at least one replica runs `RunMaintenance = true` with partition-creation privileges, and keep `PartitionDaysAhead >= 7` (at least `2 × PartitionsInterval`).

---

## PgBoltLowPartitionHorizon

- **Severity:** Warning
- **Signal:** `min(pgbolt_partitions_horizon_days) < 2` for `15m` (log EventId `5008` / `6001`).
- **Impact:** Enqueueing continues today, but future failures of the partition loop will soon exhaust prepared partitions and cause an outage.
- **Triage:**
  - Check EventId `5008` (`FuturePartitionsLockTimeout`) and `5007` (`MaintenanceTaskFailed`) in logs.
  - Check `SELECT * FROM pgbolt.maintenance_tasks WHERE name = 'partitions';`.
- **Immediate Mitigation:** Verify the maintenance role still has `CREATE` privilege on the schema and is not blocked by `lock_timeout` against long-running analytical queries.
- **Root-Cause Fix:** Move reporting queries to a read replica, raise `PartitionDaysAhead`, and verify `PartitionsInterval` matches pod configuration consistently.

---

## PgBoltHeartbeatLossSpike

- **Severity:** Critical
- **Signal:** `sum(pgbolt_lease_heartbeat_lost) > 0` or `rate(pgbolt_job_outcome_dropped_total{pgbolt_drop_reason="lease_lost"}[5m]) > 0` for `2m` (log EventIds `4101`, `4102`, `4104`, `4105`).
- **Impact:** In-flight leases may expire and be re-dispatched by the sweeper, increasing duplicate execution and wasted work.
- **Triage:**
  - Check PostgreSQL CPU, I/O latency, failover events, and PgBouncer wait queue.
  - Check worker pod GC pauses, CPU throttling, and `db_client_connections_usage`.
  - Check EventIds `4101` (timeout) vs `4102` (DB error).
- **Immediate Mitigation:** Scale out saturated DB/PgBouncer tiers or reduce worker concurrency temporarily to relieve heartbeat contention.
- **Root-Cause Fix:** Ensure `LeaseDuration >= 3 × HeartbeatInterval`, isolate worker pools from heavy batch queries, and tune Npgsql pool sizes.

---

## PgBoltCompletionSinkBacklog

- **Severity:** Warning
- **Signal:** `sum(pgbolt_completion_sink_pending) > 500` for `5m` (log EventIds `4010`, `4012`).
- **Impact:** Finished job outcomes remain buffered in worker memory; if delays exceed `LeaseDuration`, outcomes drop (`send_timeout`) and jobs retry.
- **Triage:**
  - Check `pgbolt_storage_errors_total{pgbolt_storage_operation=~"ack|outcome"}`.
  - Check lock contention on `pgbolt.queue` and `pgbolt.jobs` via `pg_locks`.
- **Immediate Mitigation:** Clear database lock contention or restore connectivity to PostgreSQL / PgBouncer. Do not restart pods unnecessarily while outcomes are still draining.
- **Root-Cause Fix:** Scale PostgreSQL write capacity, review long transactions, and keep `ShutdownTimeout` + `AckFlushInterval` within `HostOptions.ShutdownTimeout`.

---

## PgBoltResolverLagHigh

- **Severity:** Warning
- **Signal:** `max(pgbolt_resolver_lag_seconds) > 60` for `5m` (log EventId `5001`).
- **Impact:** Workflow continuations and batch completion/cancellation transitions are delayed.
- **Triage:**
  ```sql
  SELECT count(*), min(created_at), now() - min(created_at) AS oldest_age
  FROM pgbolt.completions;

  SELECT * FROM pgbolt.maintenance_tasks WHERE name = 'resolver';
  ```
- **Immediate Mitigation:** Confirm at least one healthy worker runs with `RunMaintenance = true` and check for long transactions locking `pgbolt.queue` or `pgbolt.batches`.
- **Root-Cause Fix:** Dedicate maintenance pods isolated from heavy job execution, and tune `ResolverInterval` or reduce oversized fan-out batches.

---

## PgBoltQueueOldestReadyAgeHigh

- **Severity:** Warning
- **Signal:** `max by (pgbolt_queue) (pgbolt_cluster_queue_oldest_ready_age_seconds) > 300` for `5m`.
- **Impact:** Ready jobs in the affected queue are delayed past SLO.
- **Triage:**
  ```sql
  SELECT queue,
         default_max_concurrency,
         override_concurrency_set,
         override_max_concurrency,
         default_weight,
         override_weight_set,
         override_weight
  FROM pgbolt.queue_settings
  WHERE queue = '<queue>';
  ```
  - Compare `pgbolt_worker_active` against `pgbolt_worker_capacity` and `pgbolt_cluster_queue_limit`.
  - Check if the queue is paused (`limit == 0`).
- **Immediate Mitigation:** Unpause the queue or raise its runtime concurrency limit via `IQueueSettingsManager` / dashboard; scale worker replicas serving that queue.
- **Root-Cause Fix:** Add reserved slots (`QueueOptions.Reserved`), rebalance queue `Weight` values, or split slow job types onto a separate queue.

---

## PgBoltJobFailureRateHigh

- **Severity:** Warning
- **Signal:** Terminal `failed` fraction exceeds `5%` over `10m` with throughput `> 0.1/s`.
- **Impact:** Jobs exhaust retries and move to the dead-letter state (`Failed`).
- **Triage:**
  - Filter logs by `EventId = 3004` (`JobFailed`) or `3006` (`JobNoExecutorFailed`).
  - Use `IJobClient.ListFailedAsync` or the dashboard Failed view to inspect error classes and job types.
  ```sql
  SELECT type, count(*) AS failed_count
  FROM pgbolt.jobs
  WHERE state = 3 AND finished_at > now() - interval '1 hour'
  GROUP BY type ORDER BY failed_count DESC LIMIT 10;
  ```
- **Immediate Mitigation:** Pause affected recurring schedules or queues (`ClusterMaxConcurrency = 0`) if a downstream dependency is failing or a bad deployment shipped.
- **Root-Cause Fix:** Fix the handler or upstream outage, then replay affected jobs with `RequeueManyAsync`.

---

## PgBoltStorageErrorRateHigh

- **Severity:** Critical
- **Signal:** `sum by (pgbolt_storage_operation) (rate(pgbolt_storage_errors_total[5m])) > 0.5` for `5m`.
- **Impact:** Dequeue, heartbeat, ack, or maintenance operations are failing against PostgreSQL.
- **Triage:**
  - Group by `pgbolt_storage_operation` (`dequeue`, `ack`, `outcome`, `heartbeat`, `settings`, `stats_read`, `table_stats_read`).
  - Inspect PostgreSQL logs for connection errors, `53300` (too many clients), `40001`/`40P01` (serialization/deadlock), or `55P03` (lock timeout).
- **Immediate Mitigation:** Fail over degraded PostgreSQL primary, relieve connection exhaustion, or roll back offending schema/config changes.
- **Root-Cause Fix:** Tune connection pool limits, autovacuum, indexes, and PgBouncer transaction pool sizing.

---

## PgBoltIgnoredCancellations

- **Severity:** Warning
- **Signal:** `sum by (pgbolt_server_name) (pgbolt_job_ignored_cancellations) > 0` for `5m` (log EventId `1111`).
- **Impact:** Cancelled or timed-out jobs keep occupying worker slots, reducing queue capacity and risking abrupt abandonment on pod shutdown.
- **Triage:**
  - Search logs for EventId `1111` (`JobIgnoresCancellation`) to obtain `JobId`, `Reason`, and `Elapsed`.
  - Check `dotnet-stack` or OpenTelemetry traces for uncancelled I/O or CPU loops inside the handler.
- **Immediate Mitigation:** Restart the affected pod only if slot starvation blocks critical queues and the job is idempotent.
- **Root-Cause Fix:** Pass `CancellationToken` through every async call (`HttpClient`, Npgsql, `Task.Delay`, EF Core) and check `ThrowIfCancellationRequested()` inside loops.

---

## PgBoltQueueTableBloat

- **Severity:** Warning
- **Signal:** `pgbolt.queue` dead tuples `> 1,000,000` or table size grows `> 500 MB/h` for `10m`.
- **Impact:** Dequeue queries slow down due to index/heap bloat and rising I/O.
- **Triage:**
  ```sql
  SELECT pid, usename, state, backend_xmin, now() - xact_start AS xact_age, left(query, 120)
  FROM pg_stat_activity
  WHERE backend_xmin IS NOT NULL
  ORDER BY age(backend_xmin) DESC LIMIT 10;

  SELECT relname, n_live_tup, n_dead_tup, last_autovacuum, last_autoanalyze
  FROM pg_stat_user_tables
  WHERE schemaname = 'pgbolt' AND relname IN ('queue', 'completions');
  ```
- **Immediate Mitigation:** Terminate idle-in-transaction sessions holding back `xmin`; verify `autovacuum` is running on `pgbolt.queue`.
- **Root-Cause Fix:** Tune per-table autovacuum (`autovacuum_vacuum_scale_factor = 0.01`, `autovacuum_analyze_scale_factor = 0.005`), enforce `idle_in_transaction_session_timeout`, and keep transactions short.

---

## PgBoltConnectionPoolExhausted

- **Severity:** Critical
- **Signal:** Npgsql `db_client_connections_usage{state="used"}` exceeds `90%` of total connections for `3m` (or `db_client_connections_pending_requests > 0`).
- **Impact:** Enqueue, dequeue, heartbeat, and health checks stall waiting for connections, cascading into heartbeat losses.
- **Triage:**
  - Verify `AddMeter("Npgsql")` is enabled in OpenTelemetry metrics.
  - Check `pg_stat_activity` grouped by `application_name` and `state`.
  - Confirm app pods are not leaking open connections or running long DB transactions inside job handlers.
- **Immediate Mitigation:** Temporarily lower `Workers` or increase `Maximum Pool Size` (within PostgreSQL / PgBouncer `max_client_conn` headroom).
- **Root-Cause Fix:** Put PgBouncer in `pool_mode=transaction` in front of PostgreSQL, avoid holding connections across external HTTP calls, and separate pools for heavy OLTP vs PgBolt workers.
