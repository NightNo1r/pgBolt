using Npgsql;
using PgBolt.Dashboard.Views;
using PgBolt.Postgres.Storage;

namespace PgBolt.Dashboard.Data;

internal sealed partial class DashboardStore
{
    private const string OverviewTemplate = """
        SELECT q.scheduled, q.enqueued, q.processing, q.awaiting,
               (SELECT count(*) FROM {schema}.servers WHERE heartbeat_at > now() - @stale)::int,
               t.next_run_at, t.last_run_at, t.last_error, now()
        FROM (
            SELECT coalesce(sum(scheduled), 0)::bigint AS scheduled,
                   coalesce(sum(enqueued), 0)::bigint AS enqueued,
                   coalesce(sum(processing), 0)::bigint AS processing,
                   coalesce(sum(awaiting), 0)::bigint AS awaiting
            FROM {schema}.queue_stats
        ) q
        LEFT JOIN {schema}.maintenance_tasks t ON t.name = 'stats'
        """;

    private const string HourTemplate = """
        SELECT c.current, s.bucket, s.succeeded, s.failed, s.retried
        FROM (SELECT date_trunc('minute', now()) AS current) c
        LEFT JOIN LATERAL (
            SELECT bucket, sum(succeeded)::bigint AS succeeded, sum(failed)::bigint AS failed, sum(retried)::bigint AS retried
            FROM {schema}.stats_minutes WHERE bucket > c.current - interval '60 minutes'
            GROUP BY bucket
        ) s ON true
        ORDER BY s.bucket
        """;

    private const string DayTemplate = """
        SELECT c.current, s.slot, s.succeeded, s.failed, s.retried
        FROM (SELECT date_bin('15 minutes', now(), timestamptz '2000-01-01') AS current) c
        LEFT JOIN LATERAL (
            SELECT date_bin('15 minutes', bucket, timestamptz '2000-01-01') AS slot,
                   sum(succeeded)::bigint AS succeeded, sum(failed)::bigint AS failed, sum(retried)::bigint AS retried
            FROM {schema}.stats_minutes WHERE bucket >= c.current - interval '1425 minutes'
            GROUP BY 1
        ) s ON true
        ORDER BY s.slot
        """;

    private const string QueuesTemplate = """
        WITH live AS (
            SELECT u.queue, count(*)::int AS servers
            FROM {schema}.servers s CROSS JOIN LATERAL unnest(s.queues) AS u(queue)
            WHERE s.heartbeat_at > now() - @stale
            GROUP BY u.queue
        ),
        names AS (
            SELECT queue FROM {schema}.queue_stats
            UNION SELECT queue FROM live
            UNION SELECT queue FROM {schema}.queue_settings WHERE override_concurrency_set OR override_weight_set OR paused OR max_jobs_per_second IS NOT NULL
        )
        SELECT n.queue, coalesce(q.scheduled, 0), coalesce(q.enqueued, 0), coalesce(q.processing, 0),
               coalesce(q.awaiting, 0), coalesce(l.servers, 0), q.measured_at, q.oldest_ready_seconds
        FROM names n LEFT JOIN {schema}.queue_stats q ON q.queue = n.queue LEFT JOIN live l ON l.queue = n.queue
        ORDER BY 1
        """;

    private const string LeasedTemplate = """
        SELECT queue, count(*)::int FROM {schema}.queue WHERE lease_owner IS NOT NULL AND queue = ANY(@queues) GROUP BY queue
        """;

    private const string ServersTemplate = """
        SELECT s.id, s.name, s.host, s.queues, s.capacity, s.started_at, s.heartbeat_at, s.heartbeat_at <= now() - @stale,
               coalesce(st.succeeded, 0), coalesce(st.failed, 0), coalesce(st.retried, 0)
        FROM {schema}.servers s
        LEFT JOIN (SELECT server_id, sum(succeeded)::bigint AS succeeded, sum(failed)::bigint AS failed, sum(retried)::bigint AS retried
                   FROM {schema}.stats_minutes WHERE bucket > now() - interval '1 hour' GROUP BY server_id) st ON st.server_id = s.id
        ORDER BY s.name, s.id
        """;

    private const string MaintenanceTasksTemplate = """
        SELECT name, next_run_at, last_run_at, last_finished_at, last_error,
               last_run_at IS NOT NULL AND (last_finished_at IS NULL OR last_finished_at < last_run_at) AND next_run_at > now()
        FROM {schema}.maintenance_tasks ORDER BY name
        """;

    // Single-queue variant for row refresh without scanning unrelated queues.
    private const string QueueTemplate = """
        WITH live AS (
            SELECT count(*)::int AS servers
            FROM {schema}.servers s
            WHERE s.heartbeat_at > now() - @stale AND @queue = ANY(s.queues)
        ),
        present AS (
            SELECT 1
            WHERE EXISTS (SELECT 1 FROM {schema}.queue_stats WHERE queue = @queue)
               OR (SELECT servers FROM live) > 0
               OR EXISTS (SELECT 1 FROM {schema}.queue_settings WHERE queue = @queue AND (override_concurrency_set OR override_weight_set OR paused OR max_jobs_per_second IS NOT NULL))
        )
        SELECT @queue, coalesce(q.scheduled, 0), coalesce(q.enqueued, 0), coalesce(q.processing, 0),
               coalesce(q.awaiting, 0), l.servers, q.measured_at, q.oldest_ready_seconds
        FROM present CROSS JOIN live l LEFT JOIN {schema}.queue_stats q ON q.queue = @queue
        """;

    private const string JobCreatedAtTemplate = "SELECT created_at FROM {schema}.jobs WHERE id = @id";
    private const string BatchCreatedAtTemplate = "SELECT created_at FROM {schema}.batches WHERE id = @id";

    private const string JobTypeColumns =
        "name, args_schema::text, default_queue, default_max_attempts, default_priority, default_retry_delays, published_by, last_seen_at";

    private const string JobTypesTemplate = $"SELECT {JobTypeColumns} FROM {{schema}}.job_types ORDER BY name";
    private const string JobTypeTemplate = $"SELECT {JobTypeColumns} FROM {{schema}}.job_types WHERE name = @name";

    private string OverviewSql => field ??= Render(OverviewTemplate);
    private string HourSql => field ??= Render(HourTemplate);
    private string DaySql => field ??= Render(DayTemplate);
    private string QueuesSql => field ??= Render(QueuesTemplate);
    private string QueueSql => field ??= Render(QueueTemplate);
    private string LeasedSql => field ??= Render(LeasedTemplate);
    private string ServersSql => field ??= Render(ServersTemplate);
    private string MaintenanceTasksSql => field ??= Render(MaintenanceTasksTemplate);
    private string JobTypesSql => field ??= Render(JobTypesTemplate);
    private string JobTypeSql => field ??= Render(JobTypeTemplate);
    private string JobCreatedAtSql => field ??= Render(JobCreatedAtTemplate);
    private string BatchCreatedAtSql => field ??= Render(BatchCreatedAtTemplate);

    private void BindStale(NpgsqlParameterCollection ps) => P.Add(ps, "stale", options.ServerStaleAfter);

    public async Task<OverviewData> GetOverviewAsync(CancellationToken ct)
    {
        var ((totals, live, stats, dbNow), lastHour) = await ReadBatch2Async(
            OverviewSql, BindStale, static async (r, c) =>
            {
                await r.ReadAsync(c);
                var stats = r.IsDBNull(5) ? null : new StatsTaskRow(r.GetDateTime(5), r.GetNullableValue<DateTime>(6), r.GetNullable<string>(7));
                return (new QueueTotals(r.GetInt64(0), r.GetInt64(1), r.GetInt64(2), r.GetInt64(3)), r.GetInt32(4), stats, r.GetDateTime(8));
            },
            HourSql, static _ => { }, static (r, c) => ReadThroughputPointsAsync(r, TimeSpan.FromMinutes(1), 60, c),
            ct);
        return new OverviewData(totals, live, StatsFreshness.Evaluate(stats, dbNow, options.StatsStaleAfter), lastHour);
    }

    public Task<IReadOnlyList<ThroughputPoint>> GetThroughputDayAsync(CancellationToken ct) =>
        ReadAsync(DaySql, static _ => { }, static (r, c) => ReadThroughputPointsAsync(r, TimeSpan.FromMinutes(15), 96, c), ct);

    /// <summary>Builds count points spaced by step ending at the current bucket (column 0); missing buckets are zero-filled.</summary>
    private static async Task<IReadOnlyList<ThroughputPoint>> ReadThroughputPointsAsync(NpgsqlDataReader r, TimeSpan step, int count,
        CancellationToken ct)
    {
        var points = new ThroughputPoint[count];
        var current = default(DateTime);
        var stepTicks = step.Ticks;
        while (await r.ReadAsync(ct))
        {
            current = r.GetDateTime(0);
            if (!r.IsDBNull(1))
            {
                var bucket = r.GetDateTime(1);
                var diff = current.Ticks - bucket.Ticks;
                if (diff >= 0 && diff % stepTicks == 0)
                {
                    var offset = diff / stepTicks;
                    if (offset < count)
                        points[count - 1 - (int)offset] = new ThroughputPoint(bucket, r.GetInt64(2), r.GetInt64(3), r.GetInt64(4));
                }
            }
        }
        for (var i = 0; i < count; i++)
        {
            if (points[i] is null)
                points[i] = new ThroughputPoint(current - step * (count - 1 - i), 0, 0, 0);
        }
        return points;
    }

    public Task<IReadOnlyList<QueueRow>> ListQueuesAsync(CancellationToken ct, string? queue = null) =>
        queue is null
            ? ReadAsync<IReadOnlyList<QueueRow>>(QueuesSql, BindStale, ReadQueueRowsAsync, ct)
            : ReadAsync<IReadOnlyList<QueueRow>>(QueueSql, ps =>
            {
                BindStale(ps);
                P.Add(ps, "queue", queue);
            }, ReadQueueRowsAsync, ct);

    private static async Task<IReadOnlyList<QueueRow>> ReadQueueRowsAsync(NpgsqlDataReader r, CancellationToken c) =>
        await r.ReadAllAsync(static r => new QueueRow(
            r.GetString(0), r.GetInt64(1), r.GetInt64(2), r.GetInt64(3), r.GetInt64(4), r.GetInt32(5), r.GetNullableValue<DateTime>(6),
            r.GetNullableValue<double>(7)), c);

    /// <summary>Leased job counts by queue; queues with zero leased jobs are omitted from the result.</summary>
    public Task<IReadOnlyDictionary<string, int>> CountLeasedAsync(string[] queues, CancellationToken ct) =>
        ReadAsync<IReadOnlyDictionary<string, int>>(LeasedSql, ps => P.Add(ps, "queues", queues),
            async (r, c) =>
            {
                var result = new Dictionary<string, int>(queues.Length, StringComparer.Ordinal);
                while (await r.ReadAsync(c))
                    result[r.GetString(0)] = r.GetInt32(1);
                return result;
            }, ct);

    public async Task<ServersData> GetServersAsync(CancellationToken ct)
    {
        var (servers, tasks) = await ReadBatch2Async(
            ServersSql, BindStale, static async (r, c) => await r.ReadAllAsync(static r => new ServerRow(
                r.GetGuid(0), r.GetString(1), r.GetString(2), r.GetFieldValue<string[]>(3), r.GetInt32(4), r.GetDateTime(5), r.GetDateTime(6),
                r.GetBoolean(7), r.GetInt64(8), r.GetInt64(9), r.GetInt64(10)), c),
            MaintenanceTasksSql, static _ => { }, static async (r, c) => await r.ReadAllAsync(static r => new MaintenanceTaskRow(
                r.GetString(0), r.GetDateTime(1), r.GetNullableValue<DateTime>(2), r.GetNullableValue<DateTime>(3), r.GetNullable<string>(4),
                r.GetBoolean(5)), c),
            ct);
        return new ServersData(servers, tasks);
    }

    public Task<IReadOnlyList<JobTypeRow>> ListJobTypesAsync(CancellationToken ct) =>
        ReadAsync<IReadOnlyList<JobTypeRow>>(JobTypesSql, static _ => { }, static async (r, c) => await r.ReadAllAsync(ReadJobType, c), ct);

    public Task<JobTypeRow?> GetJobTypeAsync(string name, CancellationToken ct) =>
        ReadAsync(JobTypeSql, ps => P.Add(ps, "name", name), static async (r, c) => await r.ReadAsync(c) ? ReadJobType(r) : null, ct);

    public Task<DateTimeOffset?> GetJobCreatedAtAsync(Guid id, CancellationToken ct) =>
        ReadAsync(JobCreatedAtSql, ps => P.Add(ps, "id", id),
            static async (r, c) => await r.ReadAsync(c) ? r.GetFieldValue<DateTimeOffset>(0) : (DateTimeOffset?)null, ct);

    public Task<DateTimeOffset?> GetBatchCreatedAtAsync(Guid id, CancellationToken ct) =>
        ReadAsync(BatchCreatedAtSql, ps => P.Add(ps, "id", id),
            static async (r, c) => await r.ReadAsync(c) ? r.GetFieldValue<DateTimeOffset>(0) : (DateTimeOffset?)null, ct);

    private static JobTypeRow ReadJobType(NpgsqlDataReader r) => new(r.GetString(0), r.GetString(1), r.GetString(2), r.GetInt32(3),
        r.GetInt16(4), r.GetNullable<int[]>(5), r.GetString(6), r.GetDateTime(7));
}
