namespace PgBolt.Postgres.Storage;

public sealed partial class PgBoltStore
{
    private const string RequeueTemplate = """
        WITH RECURSIVE s AS MATERIALIZED (
            SELECT id, state, queue, priority, max_attempts, unique_key, notify, batch_id
            FROM {schema}.jobs WHERE id = @id
            FOR UPDATE
        ),
        q AS (
            INSERT INTO {schema}.queue (job_id, queue, priority, run_at, ready, max_attempts, unique_key, notify, batch_id)
            SELECT id, queue, priority, now(), true, max_attempts, unique_key, notify OR batch_id IS NOT NULL, batch_id
            FROM s WHERE state IN (3, 4)
            ON CONFLICT DO NOTHING
            RETURNING job_id
        ),
        j AS (
            UPDATE {schema}.jobs SET state = 0, finished_at = NULL
            WHERE id = @id AND id IN (SELECT job_id FROM q)
        ),
        ev AS (
            INSERT INTO {schema}.job_events (job_id, at, kind) SELECT job_id, now(), @kind_requeued FROM q
        ),
        chain(id, depth) AS (
            SELECT s.batch_id, 0 FROM s WHERE s.batch_id IS NOT NULL AND EXISTS (SELECT 1 FROM q)
            UNION ALL
            SELECT b.parent_batch_id, chain.depth + 1
            FROM chain JOIN {schema}.batches b ON b.id = chain.id
            WHERE b.parent_batch_id IS NOT NULL
        ),
        lk AS MATERIALIZED (
            SELECT b.id, b.state, chain.depth
            FROM {schema}.batches b JOIN chain ON chain.id = b.id
            ORDER BY b.id
            FOR NO KEY UPDATE OF b
        ),
        lv AS (
            SELECT id, depth,
                   lag(state) OVER w AS below_state,
                   bool_and(state IN (2, 3, 4)) OVER (w ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS below_terminal,
                   row_number() OVER w - 1 = depth AS contiguous
            FROM lk
            WINDOW w AS (ORDER BY depth)
        ),
        u AS (
            UPDATE {schema}.batches b
            SET failed = b.failed - (k.k = 3)::int, cancelled = b.cancelled - (k.k = 4)::int,
                state = CASE WHEN b.state IN (2, 3, 4) THEN 0 ELSE b.state END,
                cancel_requested = b.cancel_requested AND b.state NOT IN (2, 3, 4),
                finished_at = NULL
            FROM (SELECT lv.id, CASE WHEN lv.depth = 0 THEN (SELECT state FROM s) ELSE lv.below_state END AS k
                  FROM lv
                  WHERE lv.contiguous AND (lv.depth = 0 OR lv.below_terminal)) k
            WHERE b.id = k.id
        )
        SELECT (SELECT state FROM s) AS state, EXISTS (SELECT 1 FROM q) AS requeued, (SELECT queue FROM s) AS queue
        """;

    private string RequeueSql => field ??= Render(RequeueTemplate);

    private const int RequeueBatchSize = 50;
    private const int PurgeBatchSize = 500;

    // Drive from partial index job_events_failed (kind IN (2, 3, 7)) to avoid any index on mutable jobs.state.
    private const string ListFailedEventsCte = """
        WITH failed_events AS (
            SELECT DISTINCT e.job_id
            FROM {schema}.job_events e
            WHERE e.kind IN (2, 3, 7)
              AND (@from_utc::timestamptz IS NULL OR e.at >= @from_utc)
              AND (@to_utc::timestamptz IS NULL OR e.at <= @to_utc)
              AND (@after_id::uuid IS NULL OR e.job_id < @after_id)
        )
        """;

    private const string ListFailedTemplate = $$"""
        {{ListFailedEventsCte}}
        SELECT {{JobInfoBaseColumns}}
        FROM failed_events fe
        JOIN {schema}.jobs j ON j.id = fe.job_id
        WHERE j.state = 3
          AND (@queue::text IS NULL OR j.queue = @queue)
          AND (@type::text IS NULL OR j.type = @type)
          AND (@batch_id::uuid IS NULL OR j.batch_id = @batch_id)
          AND (@from_utc::timestamptz IS NULL OR j.finished_at >= @from_utc)
          AND (@to_utc::timestamptz IS NULL OR j.finished_at <= @to_utc)
        ORDER BY j.id DESC
        LIMIT @lim
        """;

    private const string ListFailedIdsTemplate = $$"""
        {{ListFailedEventsCte}}
        SELECT j.id
        FROM failed_events fe
        JOIN {schema}.jobs j ON j.id = fe.job_id
        WHERE j.state = 3
          AND (@queue::text IS NULL OR j.queue = @queue)
          AND (@type::text IS NULL OR j.type = @type)
          AND (@batch_id::uuid IS NULL OR j.batch_id = @batch_id)
          AND (@from_utc::timestamptz IS NULL OR j.finished_at >= @from_utc)
          AND (@to_utc::timestamptz IS NULL OR j.finished_at <= @to_utc)
        ORDER BY j.id DESC
        LIMIT @lim
        """;

    private const string PurgeFailedChunkTemplate = "DELETE FROM {schema}.jobs WHERE id = ANY(@ids) AND state = 3";

    internal string ListFailedSql => field ??= Render(ListFailedTemplate);
    private string ListFailedIdsSql => field ??= Render(ListFailedIdsTemplate);
    private string PurgeFailedChunkSql => field ??= Render(PurgeFailedChunkTemplate);

    /// <summary>Lists failed jobs matching <paramref name="filter"/> using the partial <c>job_events_failed</c> index.</summary>
    /// <param name="filter">Optional filter criteria and cursor.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>Matching failed jobs.</returns>
    public Task<IReadOnlyList<JobInfo>> ListFailedAsync(FailedJobFilter? filter, CancellationToken ct)
    {
        var f = filter ?? new FailedJobFilter();
        var limit = Math.Clamp(f.Limit, 1, 1000);
        return QueryAsync(
            ListFailedSql,
            (Filter: f, Limit: limit),
            static (ps, s) =>
            {
                P.AddNullable(ps, "queue", s.Filter.Queue, NpgsqlTypes.NpgsqlDbType.Text);
                P.AddNullable(ps, "type", s.Filter.Type, NpgsqlTypes.NpgsqlDbType.Text);
                P.AddValue(ps, "batch_id", s.Filter.BatchId?.Value, NpgsqlTypes.NpgsqlDbType.Uuid);
                P.AddValue(ps, "from_utc", s.Filter.FromUtc?.UtcDateTime, NpgsqlTypes.NpgsqlDbType.TimestampTz);
                P.AddValue(ps, "to_utc", s.Filter.ToUtc?.UtcDateTime, NpgsqlTypes.NpgsqlDbType.TimestampTz);
                P.AddValue(ps, "after_id", s.Filter.After?.Value, NpgsqlTypes.NpgsqlDbType.Uuid);
                P.Add(ps, "lim", s.Limit);
            },
            static (r, s, c) => r.ReadListAsync(static r => ReadJobInfoSummary(r, JobState.Failed), c, s.Limit),
            ct);
    }

    /// <summary>Requeues failed jobs matching <paramref name="filter"/> in deterministic lock order and returns affected queues.</summary>
    /// <param name="filter">Filter selecting failed jobs to requeue.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>Bulk requeue counts and queues containing newly requeued jobs.</returns>
    public async Task<(BulkRequeueResult Result, IReadOnlyCollection<string> Queues)> RequeueManyAsync(FailedJobFilter filter,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(filter);
        var limit = Math.Clamp(filter.Limit, 1, 1000);
        var ids = await QueryAsync(
            ListFailedIdsSql,
            (Filter: filter, Limit: limit),
            static (ps, s) =>
            {
                P.AddNullable(ps, "queue", s.Filter.Queue, NpgsqlTypes.NpgsqlDbType.Text);
                P.AddNullable(ps, "type", s.Filter.Type, NpgsqlTypes.NpgsqlDbType.Text);
                P.AddValue(ps, "batch_id", s.Filter.BatchId?.Value, NpgsqlTypes.NpgsqlDbType.Uuid);
                P.AddValue(ps, "from_utc", s.Filter.FromUtc?.UtcDateTime, NpgsqlTypes.NpgsqlDbType.TimestampTz);
                P.AddValue(ps, "to_utc", s.Filter.ToUtc?.UtcDateTime, NpgsqlTypes.NpgsqlDbType.TimestampTz);
                P.AddValue(ps, "after_id", s.Filter.After?.Value, NpgsqlTypes.NpgsqlDbType.Uuid);
                P.Add(ps, "lim", s.Limit);
            },
            static (r, s, c) => r.ReadListAsync(static r => r.GetGuid(0), c, s.Limit),
            ct);

        if (ids.Count == 0)
        {
            return (new BulkRequeueResult(0, 0), []);
        }

        // Sort IDs ascending for deterministic lock order across chunks.
        var sorted = ids.ToArray();
        Array.Sort(sorted);

        var requeued = 0;
        var skipped = 0;
        var queues = new HashSet<string>(StringComparer.Ordinal);
        for (var offset = 0; offset < sorted.Length; offset += RequeueBatchSize)
        {
            var count = Math.Min(RequeueBatchSize, sorted.Length - offset);
            var chunk = await RunAsync(async c =>
            {
                var chunkRequeued = 0;
                var chunkSkipped = 0;
                List<string>? chunkQueues = null;
                await using var conn = await _dataSource.OpenConnectionAsync(c);
                await using var batch = CreateBatch(conn);
                for (var i = 0; i < count; i++)
                {
                    var cmd = new Npgsql.NpgsqlBatchCommand(RequeueSql);
                    P.Add(cmd.Parameters, "id", sorted[offset + i]);
                    P.Add(cmd.Parameters, "kind_requeued", (short)JobEventKind.Requeued);
                    batch.BatchCommands.Add(cmd);
                }

                await PrepareAsync(batch, c);
                await using var r = await batch.ExecuteReaderAsync(c);
                do
                {
                    if (await r.ReadAsync(c) && r.GetBoolean(1))
                    {
                        chunkRequeued++;
                        if (r.GetNullable<string>(2) is { } q)
                        {
                            (chunkQueues ??= []).Add(q);
                        }
                    }
                    else
                    {
                        chunkSkipped++;
                    }
                }
                while (await r.NextResultAsync(c));

                return (chunkRequeued, chunkSkipped, chunkQueues);
            }, ct);

            requeued += chunk.chunkRequeued;
            skipped += chunk.chunkSkipped;
            if (chunk.chunkQueues is not null)
            {
                for (var i = 0; i < chunk.chunkQueues.Count; i++)
                {
                    queues.Add(chunk.chunkQueues[i]);
                }
            }
        }

        return (new BulkRequeueResult(requeued, skipped), queues);
    }

    /// <summary>Deletes failed jobs matching <paramref name="filter"/> up to <paramref name="limit"/> in chunks.</summary>
    internal async Task<int> PurgeFailedAsync(FailedJobFilter? filter, int limit, CancellationToken ct)
    {
        var f = filter ?? new FailedJobFilter();
        var clamped = Math.Clamp(limit, 1, 10_000);
        var ids = await QueryAsync(
            ListFailedIdsSql,
            (Filter: f, Limit: clamped),
            static (ps, s) =>
            {
                P.AddNullable(ps, "queue", s.Filter.Queue, NpgsqlTypes.NpgsqlDbType.Text);
                P.AddNullable(ps, "type", s.Filter.Type, NpgsqlTypes.NpgsqlDbType.Text);
                P.AddValue(ps, "batch_id", s.Filter.BatchId?.Value, NpgsqlTypes.NpgsqlDbType.Uuid);
                P.AddValue(ps, "from_utc", s.Filter.FromUtc?.UtcDateTime, NpgsqlTypes.NpgsqlDbType.TimestampTz);
                P.AddValue(ps, "to_utc", s.Filter.ToUtc?.UtcDateTime, NpgsqlTypes.NpgsqlDbType.TimestampTz);
                P.AddValue(ps, "after_id", s.Filter.After?.Value, NpgsqlTypes.NpgsqlDbType.Uuid);
                P.Add(ps, "lim", s.Limit);
            },
            static (r, s, c) => r.ReadListAsync(static r => r.GetGuid(0), c, s.Limit),
            ct);

        if (ids.Count == 0)
        {
            return 0;
        }

        var deleted = 0;
        for (var offset = 0; offset < ids.Count; offset += PurgeBatchSize)
        {
            var count = Math.Min(PurgeBatchSize, ids.Count - offset);
            var chunk = new Guid[count];
            for (var i = 0; i < count; i++)
            {
                chunk[i] = ids[offset + i];
            }

            deleted += await NonQueryAsync(PurgeFailedChunkSql, chunk, static (ps, c) => P.Add(ps, "ids", c), ct);
        }

        return deleted;
    }

    /// <summary>
    /// Moves Failed or Cancelled jobs to Pending (core §5.9). Sets queue.notify from jobs.notify or batch membership and copies jobs.batch_id to
    /// queue.batch_id. For a batch member, synchronously decrements the counters of its batch and terminal enclosing batches in the same
    /// transaction. Locks the chain in ID order with FOR NO KEY UPDATE, then walks upward to the first nonterminal or missing batch (Part 5 §6.6).
    /// Retries the whole transaction on 40P01 or 40001.
    /// </summary>
    public Task<(RequeueResult Result, string? Queue)> RequeueAsync(Guid jobId, CancellationToken ct) =>
        QuerySingleAsync(
            RequeueSql,
            jobId,
            static (ps, id) =>
            {
                P.Add(ps, "id", id);
                P.Add(ps, "kind_requeued", (short)JobEventKind.Requeued);
            },
            static async (r, _, c) =>
            {
                await r.ReadAsync(c);
                var state = r.GetNullableValue<short>(0);
                var requeued = r.GetBoolean(1);
                var queue = r.GetNullable<string>(2);
                var result = requeued ? RequeueResult.Requeued
                    : state is null ? RequeueResult.NotFound
                    : state is not (3 or 4) ? RequeueResult.NotTerminal
                    : RequeueResult.Conflict;
                return (result, queue);
            },
            ct,
            applyLockTimeout: true);
}
