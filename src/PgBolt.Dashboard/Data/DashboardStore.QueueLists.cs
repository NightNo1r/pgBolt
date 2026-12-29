using System.Globalization;
using Npgsql;
using NpgsqlTypes;
using PgBolt.Dashboard.Endpoints;
using PgBolt.Dashboard.Views;
using PgBolt.Postgres;
using PgBolt.Postgres.Storage;

namespace PgBolt.Dashboard.Data;

internal sealed partial class DashboardStore
{
    private const string QueueRowColumns = """
        j.id, j.type, j.queue, j.priority, q.attempt, q.max_attempts, j.created_at, CASE WHEN q.run_at < 'infinity' THEN q.run_at END,
        q.leased_at, q.lease_owner, NULL::timestamptz, q.cancel_requested, NULL::smallint, NULL::text
        """;

    private const string ScheduledFilter = "q.lease_owner IS NULL AND NOT q.ready AND q.run_at < 'infinity' AND q.await_condition IS NULL";
    private const string ScheduledAfter = "AND q.run_at >= @after_at AND (q.run_at, q.job_id) > (@after_at, @after_id)";

    private const string ScheduledTemplate = $$"""
        SELECT {{QueueRowColumns}} FROM {schema}.queue q JOIN {schema}.jobs j ON j.id = q.job_id
        WHERE {{ScheduledFilter}} {after}
        ORDER BY q.run_at, q.job_id LIMIT @limit
        """;

    private const string ScheduledKeysTemplate = $$"""
        SELECT q.* FROM {schema}.queue q WHERE {{ScheduledFilter}} {after} ORDER BY q.run_at, q.job_id LIMIT {portion}
        """;

    private const string EnqueuedFilter = "q.queue = @queue AND q.lease_owner IS NULL AND q.ready";

    private const string EnqueuedTemplate = $$"""
        SELECT {{QueueRowColumns}} FROM {schema}.queue q JOIN {schema}.jobs j ON j.id = q.job_id
        WHERE {{EnqueuedFilter}}
        ORDER BY q.priority DESC, q.run_at, q.job_id LIMIT @limit
        """;

    private const string EnqueuedKeysTemplate = $$"""
        SELECT q.* FROM {schema}.queue q WHERE {{EnqueuedFilter}} ORDER BY q.priority DESC, q.run_at, q.job_id LIMIT {portion}
        """;

    private const string EnqueuedBranches = """
        (SELECT * FROM {schema}.queue
         WHERE queue = @queue AND lease_owner IS NULL AND ready AND priority = @after_priority
           AND run_at >= @after_at AND (run_at, job_id) > (@after_at, @after_id)
         ORDER BY run_at, job_id LIMIT {limit})
        UNION ALL
        (SELECT * FROM {schema}.queue
         WHERE queue = @queue AND lease_owner IS NULL AND ready AND priority < @after_priority
         ORDER BY priority DESC, run_at, job_id LIMIT {limit})
        """;

    private const string EnqueuedAfterTemplate = $$"""
        SELECT {{QueueRowColumns}} FROM (
        {{EnqueuedBranches}}
        ) q JOIN {schema}.jobs j ON j.id = q.job_id
        ORDER BY q.priority DESC, q.run_at, q.job_id LIMIT {limit}
        """;

    private const string EnqueuedAfterKeysTemplate = $$"""
        SELECT q.* FROM (
        {{EnqueuedBranches}}
        ) q ORDER BY q.priority DESC, q.run_at, q.job_id LIMIT {limit}
        """;

    private const string ProcessingTemplate = $$"""
        SELECT {{QueueRowColumns}} FROM {schema}.queue q CROSS JOIN LATERAL (
            SELECT j.id, j.type, j.queue, j.priority, j.created_at FROM {schema}.jobs j
            WHERE j.id = q.job_id AND (@type::text IS NULL OR j.type = @type)
            OFFSET 0
        ) j
        WHERE q.lease_owner IS NOT NULL
          AND (@queue::text IS NULL OR q.queue = @queue)
          AND (@after_at::timestamptz IS NULL OR (q.leased_at, q.job_id) > (@after_at, @after_id))
        ORDER BY q.leased_at, q.job_id LIMIT @limit
        """;

    private const string ScheduledIdsTemplate = $$"""
        SELECT q.job_id FROM {schema}.queue q WHERE {{ScheduledFilter}} ORDER BY q.run_at, q.job_id LIMIT @limit
        """;

    private const string EnqueuedIdsTemplate = $$"""
        SELECT q.job_id FROM {schema}.queue q WHERE {{EnqueuedFilter}} ORDER BY q.priority DESC, q.run_at, q.job_id LIMIT @limit
        """;

    private const string AwaitingIdsTemplate = """
        SELECT q.job_id FROM {schema}.queue q WHERE q.await_condition IS NOT NULL ORDER BY q.job_id DESC LIMIT @limit
        """;

    private const string AwaitingAfter = "AND q.job_id < @after_id";

    private const string AwaitingTemplate = $$"""
        SELECT {{QueueRowColumns}} FROM {schema}.queue q JOIN {schema}.jobs j ON j.id = q.job_id
        WHERE q.await_condition IS NOT NULL {after}
        ORDER BY q.job_id DESC LIMIT @limit
        """;

    private const string AwaitingKeysTemplate = """
        SELECT q.* FROM {schema}.queue q WHERE q.await_condition IS NOT NULL {after} ORDER BY q.job_id DESC LIMIT {portion}
        """;

    private const string PortionTemplate = """
        WITH k AS MATERIALIZED ({keys}),
        s AS (
            SELECT (SELECT count(*) FROM k)::int AS scanned, l.*
            FROM (SELECT 1) one LEFT JOIN LATERAL (SELECT {last} FROM k ORDER BY {desc} LIMIT 1) l ON true
        ),
        m AS ({m})
        SELECT s.*, m.* FROM s LEFT JOIN m ON true ORDER BY {morder}
        """;

    private const string QueuePortionMatches = $$"""
        SELECT {{QueueRowColumns}}, {keycols}
        FROM k q CROSS JOIN LATERAL (
            SELECT j.id, j.type, j.queue, j.priority, j.created_at FROM {schema}.jobs j
            WHERE j.id = q.job_id AND (@type::text IS NULL OR j.type = @type)
            OFFSET 0
        ) j
        WHERE (@queue::text IS NULL OR q.queue = @queue)
        ORDER BY {order} LIMIT @need
        """;

    private const string ProcessingSearchTemplate = $$"""
        SELECT {{QueueRowColumns}} FROM {schema}.queue q CROSS JOIN LATERAL (
            SELECT j.id, j.type, j.queue, j.priority, j.created_at FROM {schema}.jobs j
            WHERE j.id = q.job_id AND (@type::text IS NULL OR j.type = @type)
              AND (@from::timestamptz IS NULL OR j.created_at >= @from)
              AND (@to::timestamptz IS NULL OR j.created_at <= @to)
            OFFSET 0
        ) j
        WHERE q.lease_owner IS NOT NULL
          AND (@queue::text IS NULL OR q.queue = @queue)
          AND (@q_prefix::text IS NULL OR q.unique_key LIKE @q_prefix ESCAPE '\')
          AND (@after_at::timestamptz IS NULL OR (q.leased_at, q.job_id) > (@after_at, @after_id))
        ORDER BY q.leased_at, q.job_id LIMIT @limit
        """;

    private const string QueueSearchPortionMatches = $$"""
        SELECT {{QueueRowColumns}}, {keycols}
        FROM k q CROSS JOIN LATERAL (
            SELECT j.id, j.type, j.queue, j.priority, j.created_at FROM {schema}.jobs j
            WHERE j.id = q.job_id AND (@type::text IS NULL OR j.type = @type)
              AND (@from::timestamptz IS NULL OR j.created_at >= @from)
              AND (@to::timestamptz IS NULL OR j.created_at <= @to)
            OFFSET 0
        ) j
        WHERE (@queue::text IS NULL OR q.queue = @queue)
          AND (@q_prefix::text IS NULL OR q.unique_key LIKE @q_prefix ESCAPE '\')
        ORDER BY {order} LIMIT @need
        """;

    private string ScheduledSearchPortion(string after) => SearchPortion(ScheduledKeysTemplate.Replace("{after}", after, StringComparison.Ordinal),
        last: "run_at, job_id", desc: "run_at DESC, job_id DESC", keycols: "q.run_at AS o1, q.job_id AS o2",
        order: "q.run_at, q.job_id", morder: "m.o1, m.o2");

    private string EnqueuedSearchPortion(string keys) => SearchPortion(keys,
        last: "priority, run_at, job_id", desc: "priority, run_at DESC, job_id DESC", keycols: "q.priority AS o1, q.run_at AS o2, q.job_id AS o3",
        order: "q.priority DESC, q.run_at, q.job_id", morder: "m.o1 DESC, m.o2, m.o3");

    private string AwaitingSearchPortion(string after) => SearchPortion(AwaitingKeysTemplate.Replace("{after}", after, StringComparison.Ordinal),
        last: "job_id", desc: "job_id", keycols: "q.job_id AS o1", order: "q.job_id DESC", morder: "m.o1 DESC");

    private string ScheduledPortion(string after) => Portion(ScheduledKeysTemplate.Replace("{after}", after, StringComparison.Ordinal),
        last: "run_at, job_id", desc: "run_at DESC, job_id DESC", keycols: "q.run_at AS o1, q.job_id AS o2",
        order: "q.run_at, q.job_id", morder: "m.o1, m.o2");

    private string EnqueuedPortion(string keys) => Portion(keys,
        last: "priority, run_at, job_id", desc: "priority, run_at DESC, job_id DESC", keycols: "q.priority AS o1, q.run_at AS o2, q.job_id AS o3",
        order: "q.priority DESC, q.run_at, q.job_id", morder: "m.o1 DESC, m.o2, m.o3");

    private string AwaitingPortion(string after) => Portion(AwaitingKeysTemplate.Replace("{after}", after, StringComparison.Ordinal),
        last: "job_id", desc: "job_id", keycols: "q.job_id AS o1", order: "q.job_id DESC", morder: "m.o1 DESC");

    private string ScheduledSql => field ??= WithAfter(ScheduledTemplate, "");
    private string ScheduledAfterSql => field ??= WithAfter(ScheduledTemplate, ScheduledAfter);
    private string ScheduledPortionSql => field ??= ScheduledPortion("");
    private string ScheduledAfterPortionSql => field ??= ScheduledPortion(ScheduledAfter);
    private string ScheduledSearchPortionSql => field ??= ScheduledSearchPortion("");
    private string ScheduledSearchAfterPortionSql => field ??= ScheduledSearchPortion(ScheduledAfter);
    private string EnqueuedSql => field ??= Render(EnqueuedTemplate);
    private string EnqueuedAfterSql => field ??= Render(EnqueuedAfterTemplate.Replace("{limit}", "@limit", StringComparison.Ordinal));
    private string EnqueuedPortionSql => field ??= EnqueuedPortion(EnqueuedKeysTemplate);
    private string EnqueuedAfterPortionSql => field ??= EnqueuedPortion(EnqueuedAfterKeysTemplate.Replace("{limit}", "{portion}", StringComparison.Ordinal));
    private string EnqueuedSearchPortionSql => field ??= EnqueuedSearchPortion(EnqueuedKeysTemplate);
    private string EnqueuedSearchAfterPortionSql => field ??= EnqueuedSearchPortion(EnqueuedAfterKeysTemplate.Replace("{limit}", "{portion}", StringComparison.Ordinal));
    private string ProcessingSql => field ??= Render(ProcessingTemplate);
    private string ProcessingSearchSql => field ??= Render(ProcessingSearchTemplate);
    private string AwaitingSql => field ??= WithAfter(AwaitingTemplate, "");
    private string AwaitingAfterSql => field ??= WithAfter(AwaitingTemplate, AwaitingAfter);
    private string AwaitingPortionSql => field ??= AwaitingPortion("");
    private string AwaitingAfterPortionSql => field ??= AwaitingPortion(AwaitingAfter);
    private string AwaitingSearchPortionSql => field ??= AwaitingSearchPortion("");
    private string AwaitingSearchAfterPortionSql => field ??= AwaitingSearchPortion(AwaitingAfter);
    private string ScheduledIdsSql => field ??= Render(ScheduledIdsTemplate);
    private string EnqueuedIdsSql => field ??= Render(EnqueuedIdsTemplate);
    private string AwaitingIdsSql => field ??= Render(AwaitingIdsTemplate);

    /// <summary>Chunked query form over the queue table: keycols and order define match key and order.</summary>
    private string Portion(string keys, string last, string desc, string keycols, string order, string morder) => Portion(keys, last, desc,
        QueuePortionMatches.Replace("{keycols}", keycols, StringComparison.Ordinal).Replace("{order}", order, StringComparison.Ordinal), morder);

    private string SearchPortion(string keys, string last, string desc, string keycols, string order, string morder) => Portion(keys, last, desc,
        QueueSearchPortionMatches.Replace("{keycols}", keycols, StringComparison.Ordinal).Replace("{order}", order, StringComparison.Ordinal), morder);

    private static readonly string PortionLimit = ChunkedScan.PortionSize.ToString(CultureInfo.InvariantCulture);

    /// <summary>Chunked query form over keys: last/desc select the trailing key in k; m/morder select matching rows and their order.</summary>
    private string Portion(string keys, string last, string desc, string m, string morder) => Render(PortionTemplate
        .Replace("{keys}", keys, StringComparison.Ordinal).Replace("{portion}", PortionLimit, StringComparison.Ordinal)
        .Replace("{last}", last, StringComparison.Ordinal)
        .Replace("{desc}", desc, StringComparison.Ordinal).Replace("{m}", m, StringComparison.Ordinal)
        .Replace("{morder}", morder, StringComparison.Ordinal));

    /// <summary>
    /// Lists jobs by state (§6.1). Uses direct LIMIT queries when predicates fit the index; otherwise uses chunked scans (§6.3).
    /// </summary>
    public Task<Page<JobListRow>> ListJobsAsync(JobState kind, string? queue, string? type, string? after, CancellationToken ct,
        string? q = null, DateTimeOffset? from = null, DateTimeOffset? to = null, int pageSize = PageSize)
    {
        if (from is null && options.DefaultSearchWindowDays is { } windowDays
            && kind is JobState.Succeeded or JobState.Failed or JobState.Cancelled)
        {
            from = time.GetUtcNow().AddDays(-windowDays);
        }
        var hasSearch = q is not null || from is not null || to is not null;
        switch (kind)
        {
            case JobState.Scheduled:
                if (hasSearch)
                {
                    return SearchPortionListAsync(ScheduledSearchPortionSql, ScheduledSearchAfterPortionSql, after, CursorShape.AtId,
                        queue, type, q, from, to, includeLike: false, includeUuidBounds: false, ScheduledKey, pageSize, ct);
                }
                return queue is null && type is null
                    ? KeysetAsync(ScheduledSql, ScheduledAfterSql, after, CursorShape.AtId, static _ => { }, ReadJobListRow, ScheduledKey, ct, pageSize)
                    : PortionListAsync(ScheduledPortionSql, ScheduledAfterPortionSql, after, CursorShape.AtId, queue, type, ScheduledKey, ct, pageSize);
            case JobState.Enqueued:
                if (queue is null)
                {
                    throw new DashboardBadRequestException("queue is required for Enqueued");
                }
                if (hasSearch)
                {
                    return SearchPortionListAsync(EnqueuedSearchPortionSql, EnqueuedSearchAfterPortionSql, after, CursorShape.PriorityAtId,
                        queue, type, q, from, to, includeLike: false, includeUuidBounds: false, EnqueuedKey, pageSize, ct);
                }
                return type is null
                    ? KeysetAsync(EnqueuedSql, EnqueuedAfterSql, after, CursorShape.PriorityAtId, ps => P.Add(ps, "queue", queue),
                        ReadJobListRow, EnqueuedKey, ct, pageSize)
                    : PortionListAsync(EnqueuedPortionSql, EnqueuedAfterPortionSql, after, CursorShape.PriorityAtId, queue, type, EnqueuedKey, ct, pageSize);
            case JobState.Processing:
                return ProcessingAsync(queue, type, after, q, from, to, pageSize, ct);
            case JobState.Awaiting:
                if (hasSearch)
                {
                    return SearchPortionListAsync(AwaitingSearchPortionSql, AwaitingSearchAfterPortionSql, after, CursorShape.Id,
                        queue, type, q, from, to, includeLike: false, includeUuidBounds: false, static r => new ListKey(r.Id), pageSize, ct);
                }
                return queue is null && type is null
                    ? KeysetAsync(AwaitingSql, AwaitingAfterSql, after, CursorShape.Id, static _ => { }, ReadJobListRow, static r => new ListKey(r.Id), ct, pageSize)
                    : PortionListAsync(AwaitingPortionSql, AwaitingAfterPortionSql, after, CursorShape.Id, queue, type,
                        static r => new ListKey(r.Id), ct, pageSize);
            case JobState.Succeeded:
                if (hasSearch)
                {
                    return SearchPortionListAsync(SucceededSearchPortionSql, SucceededSearchAfterPortionSql, after, CursorShape.Id,
                        queue, type, q, from, to, includeLike: false, includeUuidBounds: true, static r => new ListKey(r.Id), pageSize, ct);
                }
                return PortionListAsync(SucceededPortionSql, SucceededAfterPortionSql, after, CursorShape.Id, queue, type,
                    static r => new ListKey(r.Id), ct, pageSize);
            case JobState.Failed:
                if (hasSearch)
                {
                    return SearchPortionListAsync(FailedSearchPortionSql, FailedSearchAfterPortionSql, after, CursorShape.AtId,
                        queue, type, q, from, to, includeLike: true, includeUuidBounds: false, TerminalEventKey, pageSize, ct);
                }
                return PortionListAsync(FailedPortionSql, FailedAfterPortionSql, after, CursorShape.AtId, queue, type, TerminalEventKey, ct, pageSize);
            case JobState.Cancelled:
                if (hasSearch)
                {
                    return SearchPortionListAsync(CancelledSearchPortionSql, CancelledSearchAfterPortionSql, after, CursorShape.AtId,
                        queue, type, q, from, to, includeLike: true, includeUuidBounds: false, TerminalEventKey, pageSize, ct);
                }
                return PortionListAsync(CancelledPortionSql, CancelledAfterPortionSql, after, CursorShape.AtId, queue, type, TerminalEventKey, ct, pageSize);
            default:
                throw new NotSupportedException($"Job list {kind} is not supported.");
        }
    }

    public async Task<IReadOnlyList<Guid>> ListJobIdsForBulkAsync(JobState kind, string? queue, string? type, string? q,
        DateTimeOffset? from, DateTimeOffset? to, int maxCount, CancellationToken ct)
    {
        if (kind is JobState.Scheduled or JobState.Awaiting && queue is null && type is null && q is null && from is null && to is null)
        {
            var sql = kind == JobState.Scheduled ? ScheduledIdsSql : AwaitingIdsSql;
            return await ReadAsync<IReadOnlyList<Guid>>(sql, ps => P.Add(ps, "limit", maxCount),
                static async (r, c) => await r.ReadAllAsync(static r => r.GetGuid(0), c), ct);
        }
        if (kind == JobState.Enqueued && queue is not null && type is null && q is null && from is null && to is null)
        {
            return await ReadAsync<IReadOnlyList<Guid>>(EnqueuedIdsSql, ps =>
            {
                P.Add(ps, "limit", maxCount);
                P.Add(ps, "queue", queue);
            }, static async (r, c) => await r.ReadAllAsync(static r => r.GetGuid(0), c), ct);
        }
        var page = await ListJobsAsync(kind, queue, type, after: null, ct, q, from, to, pageSize: maxCount);
        return [.. page.Rows.Select(r => r.Id)];
    }

    private static ListKey ScheduledKey(JobListRow r) => new(r.Id, r.RunAt);

    private static ListKey EnqueuedKey(JobListRow r) => new(r.Id, r.RunAt, r.Priority);

    private Task<Page<JobListRow>> PortionListAsync(string firstSql, string afterSql, string? after, CursorShape shape, string? queue,
        string? type, Func<JobListRow, ListKey> keyOf, CancellationToken ct, int pageSize = PageSize) =>
        PortionPageAsync(firstSql, afterSql, after, shape, ps =>
        {
            P.AddNullable(ps, "queue", queue, NpgsqlDbType.Text);
            P.AddNullable(ps, "type", type, NpgsqlDbType.Text);
        }, ReadJobListRow, keyOf, ct, pageSize);

    private Task<Page<JobListRow>> SearchPortionListAsync(string firstSql, string afterSql, string? after, CursorShape shape,
        string? queue, string? type, string? q, DateTimeOffset? from, DateTimeOffset? to, bool includeLike, bool includeUuidBounds,
        Func<JobListRow, ListKey> keyOf, int pageSize, CancellationToken ct) =>
        PortionPageAsync(firstSql, afterSql, after, shape, ps =>
        {
            P.AddNullable(ps, "queue", queue, NpgsqlDbType.Text);
            P.AddNullable(ps, "type", type, NpgsqlDbType.Text);
            P.AddNullable(ps, "q_prefix", q is null ? null : EscapeLike(q) + "%", NpgsqlDbType.Text);
            if (includeLike)
            {
                // Suppress raw job_events.message probing when exception traces are hidden or DI redactors are active.
                var likeValue = q is null || options.HideExceptionStackTraces || hasRedactors ? null : "%" + EscapeLike(q) + "%";
                P.AddNullable(ps, "q_like", likeValue, NpgsqlDbType.Text);
            }
            if (includeUuidBounds)
            {
                P.AddValue(ps, "from_id", from is { } f ? UuidV7.LowerBound(f.AddDays(-1)) : (Guid?)null, NpgsqlDbType.Uuid);
                P.AddValue(ps, "to_id", to is { } t ? UuidV7.LowerBound(t.AddDays(1)) : (Guid?)null, NpgsqlDbType.Uuid);
            }
            AddNullableTimestamp(ps, "from", from);
            AddNullableTimestamp(ps, "to", to);
        }, ReadJobListRow, keyOf, ct, pageSize);

    /// <summary>
    /// Runs chunked scan portions inside a single READ ONLY transaction (§6.3).
    /// </summary>
    private async Task<Page<T>> PortionPageAsync<T>(string firstSql, string afterSql, string? after, CursorShape shape,
        Action<NpgsqlParameterCollection> bind, Func<NpgsqlDataReader, int, T> readRow, Func<T, ListKey> keyOf, CancellationToken ct,
        int pageSize = PageSize)
    {
        // Decode cursor before acquiring a DB connection or transaction.
        var start = Cursor.Decode(after, shape);
        return await InReadTransactionAsync(async (session, txCt) =>
        {
            var result = await ChunkedScan.RunAsync(start, pageSize,
                (cursor, need, c) => session.QueryAsync(cursor is null ? firstSql : afterSql, ps =>
                {
                    bind(ps);
                    P.Add(ps, "need", need);
                    BindAfter(ps, cursor);
                }, (r, c2) => ReadPortionAsync(r, shape, readRow, need, c2), c),
                keyOf, options.ScanBudget, time, txCt);
            return ToPage(result, shape);
        }, ct);
    }

    /// <summary>Reads a portion result: scanned count, trailing key, and matching row starting after key columns (or NULL).</summary>
    private static async Task<Portion<T>> ReadPortionAsync<T>(NpgsqlDataReader r, CursorShape shape, Func<NpgsqlDataReader, int, T> readRow,
        int need, CancellationToken ct)
    {
        var offset = 1 + shape switch { CursorShape.Id => 1, CursorShape.AtId => 2, _ => 3 };
        var matches = new List<T>(need);
        var scanned = 0;
        ListKey? last = null;
        var first = true;
        while (await r.ReadAsync(ct))
        {
            if (first)
            {
                first = false;
                scanned = r.GetInt32(0);
                if (scanned > 0)
                    last = ReadKey(r, shape);
            }
            if (!r.IsDBNull(offset))
                matches.Add(readRow(r, offset));
        }
        return new Portion<T>(matches, scanned, last);
    }

    /// <summary>Processing list: keyset paginated in SQL by (leased_at, job_id).</summary>
    private async Task<Page<JobListRow>> ProcessingAsync(string? queue, string? type, string? after,
        string? q, DateTimeOffset? from, DateTimeOffset? to, int pageSize, CancellationToken ct)
    {
        var key = Cursor.Decode(after, CursorShape.AtId);
        var hasSearch = q is not null || from is not null || to is not null;
        var fetched = await ReadAsync(hasSearch ? ProcessingSearchSql : ProcessingSql, ps =>
        {
            P.AddNullable(ps, "queue", queue, NpgsqlDbType.Text);
            P.AddNullable(ps, "type", type, NpgsqlDbType.Text);
            P.Add(ps, "limit", pageSize + 1);
            AddNullableTimestamp(ps, "after_at", key?.At);
            P.AddValue(ps, "after_id", key?.Id, NpgsqlDbType.Uuid);
            if (hasSearch)
            {
                P.AddNullable(ps, "q_prefix", q is null ? null : EscapeLike(q) + "%", NpgsqlDbType.Text);
                AddNullableTimestamp(ps, "from", from);
                AddNullableTimestamp(ps, "to", to);
            }
        }, static async (r, c) => await r.ReadAllAsync(ReadJobListRow, c), ct);
        return LimitPage(fetched, static r => new ListKey(r.Id, r.StartedAt), CursorShape.AtId, pageSize);
    }

    private static void AddNullableTimestamp(NpgsqlParameterCollection ps, string name, DateTimeOffset? value)
    {
        if (value is { } dt)
            P.Add(ps, name, dt.UtcDateTime, NpgsqlDbType.TimestampTz);
        else
            ps.Add(new NpgsqlParameter(name, NpgsqlDbType.TimestampTz) { Value = DBNull.Value });
    }

    private static void BindAfter(NpgsqlParameterCollection ps, ListKey? key)
    {
        if (key is not { } k)
            return;
        P.Add(ps, "after_id", k.Id);
        if (k.At is { } at)
            P.Add(ps, "after_at", at, NpgsqlDbType.TimestampTz);
        if (k.Priority is { } priority)
            P.Add(ps, "after_priority", priority);
    }

    private static ListKey ReadKey(NpgsqlDataReader r, CursorShape shape) => shape switch
    {
        CursorShape.Id => new ListKey(r.GetGuid(1)),
        CursorShape.AtId => new ListKey(r.GetGuid(2), r.GetDateTime(1)),
        _ => new ListKey(r.GetGuid(3), r.GetDateTime(2), r.GetInt16(1)),
    };

    private static JobListRow ReadJobListRow(NpgsqlDataReader r) => ReadJobListRow(r, 0);

    /// <summary>Reads a JobListRow starting at column offset.</summary>
    private static JobListRow ReadJobListRow(NpgsqlDataReader r, int o) => new(r.GetGuid(o), r.GetString(o + 1), r.GetString(o + 2),
        r.GetInt16(o + 3), r.GetInt32(o + 4), r.GetInt32(o + 5), r.GetDateTime(o + 6), r.GetNullableValue<DateTime>(o + 7),
        r.GetNullableValue<DateTime>(o + 8), r.GetNullableValue<Guid>(o + 9), r.GetNullableValue<DateTime>(o + 10), r.GetBoolean(o + 11),
        (JobEventKind?)r.GetNullableValue<short>(o + 12), r.GetNullable<string>(o + 13));
}
