using Npgsql;

namespace PgBolt.Postgres.Storage;

public sealed partial class PgBoltStore
{
    // Транзакционный lock: снимается на коммите батча; сессионный остался бы на серверном соединении PgBouncer.
    private const string QueueLockExpr = "pg_advisory_xact_lock(hashtextextended('pgbolt:{schema}:' || @queue, 0))";
    private const string QueueLockTemplate = "SELECT " + QueueLockExpr;

    // Зависимости CTE гарантируют, что сервер снимет первую метку до захвата, а вторую после него.
    private const string TimedLockTemplate = $$"""
        WITH stamp AS MATERIALIZED (SELECT clock_timestamp() AS started),
        held AS MATERIALIZED (SELECT started, {{QueueLockExpr}} FROM stamp)
        SELECT (extract(epoch FROM clock_timestamp() - started) * 1000000)::bigint FROM held
        """;
    private string TimedLockSql => field ??= Render(TimedLockTemplate);
    internal Action<long>? QueueLockMeasured { get; set; }

    // Отдельная команда после lock: snapshot берётся уже после коммита предыдущего держателя, и подсчёт видит все взятые им
    // строки (в одном statement'е с lock snapshot был бы старше ожидания и лимит превышался бы).
    // LIMIT — параметр, отсечение по room — в l: LIMIT с подзапросом планировщик оценивает в 10 % очереди и уходит в Seq Scan
    // и Hash Join. Лишние кандидаты c остаются заблокированы до коммита батча сразу после этой команды.
    private const string DequeueLimitedTemplate = $$"""
        WITH r AS (
            SELECT (SELECT {{EffectiveLimit}} FROM {schema}.queue_settings WHERE queue = @queue)
                 - (SELECT count(*) FROM {schema}.queue WHERE queue = @queue AND lease_owner IS NOT NULL) AS room
        ),
        c AS (
            SELECT job_id, row_number() OVER (ORDER BY priority DESC, run_at) AS rn
            FROM (
                SELECT job_id, priority, run_at FROM {schema}.queue
                WHERE queue = @queue AND lease_owner IS NULL AND ready
                  AND coalesce((SELECT room FROM r) > 0, true)
                ORDER BY priority DESC, run_at
                LIMIT @n
                FOR UPDATE SKIP LOCKED
            ) t
        ),
        l AS (
            UPDATE {schema}.queue q
            SET {{LeaseSet}}
            FROM c, r
            WHERE q.job_id = c.job_id AND (r.room IS NULL OR c.rn <= r.room)
            RETURNING q.job_id, q.lease_id, q.attempt, q.priority, q.run_at, {{WaitSecondsExpr}}, q.cancel_reason
        )
        SELECT r.room, {{LeasedColumns}} FROM r LEFT JOIN l ON true {{JoinDefinitions}}
        ORDER BY l.priority DESC, l.run_at
        """;

    private string QueueLockSql => field ??= Render(QueueLockTemplate);
    internal string DequeueLimitedSql => field ??= Render(DequeueLimitedTemplate);

    /// <summary>
    /// Leases up to <paramref name="max"/> jobs, bounded by remaining cluster capacity (the queue_settings limit minus leased queue rows). Without a
    /// limit, behaves like <see cref="DequeueAsync"/>. LimitReached means no capacity remains after dequeue, including when paused.
    /// </summary>
    public Task<LimitedDequeueResult> DequeueLimitedAsync(string queue, int max, Guid serverId, TimeSpan lease, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(max);
        return RunAsync(async c =>
        {
            await using var conn = await _dataSource.OpenConnectionAsync(c);
            // Multiple commands in one batch without BeginTransaction execute as one implicit transaction and round trip.
            var measure = QueueLockMeasured;
            await using var batch = new NpgsqlBatch(conn);
            ApplyTimeout(batch);
            if (HotPathLockTimeout is { } lockTimeout)
            {
                var ms = Math.Max(1, (int)Math.Ceiling(lockTimeout.TotalMilliseconds));
                batch.BatchCommands.Add(new NpgsqlBatchCommand($"SET LOCAL lock_timeout = '{ms}ms'"));
            }

            var lockCmd = new NpgsqlBatchCommand(measure is null ? QueueLockSql : TimedLockSql);
            P.Add(lockCmd.Parameters, "queue", queue);
            batch.BatchCommands.Add(lockCmd);

            var deqCmd = new NpgsqlBatchCommand(DequeueLimitedSql);
            var ps = deqCmd.Parameters;
            P.Add(ps, "queue", queue);
            P.Add(ps, "n", max);
            P.Add(ps, "server", serverId);
            P.Add(ps, "lease", lease);
            batch.BatchCommands.Add(deqCmd);

            await PrepareAsync(batch, c);

            DequeueExecuting?.Invoke();
            await using var r = await batch.ExecuteReaderAsync(c);
            while (r.FieldCount == 0 && await r.NextResultAsync(c))
            {
            }

            if (measure is not null && await r.ReadAsync(c))
            {
                measure(r.GetInt64(0));
            }

            await r.NextResultAsync(c);
            long? room = null;
            List<LeasedJob>? jobs = null;
            while (await r.ReadAsync(c))
            {
                room = r.GetNullableValue<long>(0);
                if (!r.IsDBNull(1))
                {
                    jobs ??= new List<LeasedJob>(max);
                    jobs.Add(ReadLeasedJob(r, 1));
                }
            }

            IReadOnlyList<LeasedJob> list = jobs is null ? [] : jobs;
            return new LimitedDequeueResult(list, room is { } left && list.Count >= left);
        }, ct);
    }
}
