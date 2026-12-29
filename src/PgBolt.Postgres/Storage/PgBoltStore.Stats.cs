using NpgsqlTypes;

namespace PgBolt.Postgres.Storage;

public sealed partial class PgBoltStore
{
    private const string FlushOutcomeStatsTemplate = """
        INSERT INTO {schema}.stats_minutes AS s (bucket, server_id, queue, succeeded, failed, retried)
        SELECT * FROM unnest(@buckets::timestamptz[], @servers::uuid[], @queues::text[], @succeeded::int[], @failed::int[], @retried::int[])
        ON CONFLICT (bucket, server_id, queue) DO UPDATE
            SET succeeded = s.succeeded + EXCLUDED.succeeded,
                failed    = s.failed    + EXCLUDED.failed,
                retried   = s.retried   + EXCLUDED.retried
        """;

    private const string SnapshotQueueStatsTemplate = """
        WITH s AS (
            SELECT queue,
                   count(*) FILTER (WHERE lease_owner IS NULL AND NOT ready AND await_condition IS NULL) AS scheduled,
                   count(*) FILTER (WHERE lease_owner IS NULL AND ready)                                 AS enqueued,
                   count(*) FILTER (WHERE lease_owner IS NOT NULL)                                       AS processing,
                   count(*) FILTER (WHERE await_condition IS NOT NULL)                                   AS awaiting,
                   extract(epoch FROM now() - min(run_at) FILTER (WHERE lease_owner IS NULL AND ready))::double precision
                                                                                                         AS oldest_ready_seconds
            FROM {schema}.queue GROUP BY queue
        ), up AS (
            INSERT INTO {schema}.queue_stats (queue, scheduled, enqueued, processing, awaiting, oldest_ready_seconds, measured_at)
            SELECT s.*, now() FROM s ORDER BY s.queue
            ON CONFLICT (queue) DO UPDATE SET scheduled = EXCLUDED.scheduled, enqueued = EXCLUDED.enqueued,
                processing = EXCLUDED.processing, awaiting = EXCLUDED.awaiting,
                oldest_ready_seconds = EXCLUDED.oldest_ready_seconds, measured_at = EXCLUDED.measured_at
        )
        DELETE FROM {schema}.queue_stats q WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.queue = q.queue)
        """;

    // Один statement: строки queue_stats и строка stats берутся из одного MVCC-представления. Момент снимка — последний успешный:
    // проход без ошибки (last_finished_at) либо measured_at закоммиченных строк, если проход упал уже после коммита снимка.
    // greatest пропускает NULL, а greatest(0, ...) применяется только к известному моменту. Пустой queue_stats даёт одну строку
    // с queue = NULL, из неё читается только возраст.
    private const string ReadQueueStatsTemplate = """
        WITH f AS (
            SELECT greatest(CASE WHEN t.last_error IS NULL THEN t.last_finished_at END,
                            (SELECT max(measured_at) FROM {schema}.queue_stats)) AS at
            FROM (SELECT 1) one LEFT JOIN {schema}.maintenance_tasks t ON t.name = 'stats'
        )
        SELECT q.queue, q.scheduled, q.enqueued, q.processing, q.awaiting, q.oldest_ready_seconds,
               CASE WHEN f.at IS NOT NULL THEN greatest(0, extract(epoch FROM now() - f.at))::double precision END AS age_seconds
        FROM f LEFT JOIN {schema}.queue_stats q ON true
        """;

    private const string ReadTableStatsSql = """
        SELECT c.relname, coalesce(s.n_dead_tup, 0)::bigint, pg_total_relation_size(c.oid)
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
        WHERE n.nspname = @schema AND c.relname IN ('queue', 'completions')
        """;

    private const string TrimStatsTemplate = """
        DELETE FROM {schema}.stats_minutes
        WHERE ctid IN (SELECT ctid FROM {schema}.stats_minutes WHERE bucket < now() - @retention LIMIT @limit)
        """;

    private string FlushOutcomeStatsSql => field ??= Render(FlushOutcomeStatsTemplate);
    private string SnapshotQueueStatsSql => field ??= Render(SnapshotQueueStatsTemplate);
    private string ReadQueueStatsSql => field ??= Render(ReadQueueStatsTemplate);
    private string TrimStatsSql => field ??= Render(TrimStatsTemplate);

    /// <summary>Flushes outcome counters with one upsert (Part 6 §4.1). An empty list requires no database access.</summary>
    /// <remarks>
    /// Each (BucketUtc, ServerId, Queue) key must be unique within the batch, or ON CONFLICT hits one row twice (21000). BucketUtc must be UTC for
    /// the Npgsql timestamptz parameter. Retrying cannot fix an invalid batch. A caller returning such rows for retry would repeat the error
    /// indefinitely.
    /// </remarks>
    internal Task FlushOutcomeStatsAsync(IReadOnlyList<OutcomeStatsRow> rows, CancellationToken ct)
    {
        var n = rows.Count;
        if (n == 0)
            return Task.CompletedTask;
        var (buckets, servers, queues) = (new DateTime[n], new Guid[n], new string[n]);
        var (succeeded, failed, retried) = (new int[n], new int[n], new int[n]);
        for (var i = 0; i < n; i++)
            (buckets[i], servers[i], queues[i], succeeded[i], failed[i], retried[i]) = rows[i];
        return NonQueryAsync(
            FlushOutcomeStatsSql,
            (Buckets: buckets, Servers: servers, Queues: queues, Succeeded: succeeded, Failed: failed, Retried: retried),
            static (ps, s) =>
            {
                P.Add(ps, "buckets", s.Buckets, NpgsqlDbType.Array | NpgsqlDbType.TimestampTz);
                P.Add(ps, "servers", s.Servers, NpgsqlDbType.Array | NpgsqlDbType.Uuid);
                P.Add(ps, "queues", s.Queues, NpgsqlDbType.Array | NpgsqlDbType.Text);
                P.Add(ps, "succeeded", s.Succeeded, NpgsqlDbType.Array | NpgsqlDbType.Integer);
                P.Add(ps, "failed", s.Failed, NpgsqlDbType.Array | NpgsqlDbType.Integer);
                P.Add(ps, "retried", s.Retried, NpgsqlDbType.Array | NpgsqlDbType.Integer);
            },
            ct);
    }

    /// <summary>Snapshots live states by queue into queue_stats and removes queues that have disappeared (Part 6 §4.2, step 1).</summary>
    internal Task SnapshotQueueStatsAsync(CancellationToken ct) =>
        NonQueryAsync(SnapshotQueueStatsSql, 0, static (_, _) => { }, ct);

    /// <summary>Reads queue_stats rows and the age of the last successful snapshot in one query.</summary>
    internal Task<QueueStatsSnapshot> ReadQueueStatsAsync(CancellationToken ct) =>
        QueryAsync(
            ReadQueueStatsSql,
            0,
            static (_, _) => { },
            static async (r, _, c) =>
            {
                List<QueueStatsRow>? rows = null;
                double? age = null;
                while (await r.ReadAsync(c))
                {
                    age = r.GetNullableValue<double>(6);
                    if (!r.IsDBNull(0))
                    {
                        rows ??= [];
                        rows.Add(new QueueStatsRow(r.GetString(0), r.GetInt64(1), r.GetInt64(2), r.GetInt64(3), r.GetInt64(4),
                            r.GetNullableValue<double>(5)));
                    }
                }

                return new QueueStatsSnapshot(rows is null ? [] : rows, age);
            },
            ct);

    /// <summary>Reads dead tuple counts and sizes for queue and completions in this schema as indicators of bloat.</summary>
    internal Task<IReadOnlyList<TableStatsRow>> ReadTableStatsAsync(CancellationToken ct) =>
        QueryAsync(
            ReadTableStatsSql,
            Schema,
            static (ps, schema) => P.Add(ps, "schema", schema),
            static (r, _, c) => r.ReadListAsync(static r => new TableStatsRow(r.GetString(0), r.GetInt64(1), r.GetInt64(2)), c),
            ct);

    /// <summary>Runs one stats_minutes retention batch and returns the number of deleted rows (Part 6 §4.2, step 2).</summary>
    internal Task<int> TrimStatsAsync(TimeSpan retention, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(retention, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        return NonQueryAsync(
            TrimStatsSql,
            (Retention: retention, Limit: limit),
            static (ps, s) =>
            {
                P.Add(ps, "retention", s.Retention);
                P.Add(ps, "limit", s.Limit);
            },
            ct);
    }
}
