using Npgsql;
using PgBolt.Dashboard.Views;
using PgBolt.Postgres;
using PgBolt.Postgres.Storage;

namespace PgBolt.Dashboard.Data;

internal sealed partial class DashboardStore
{
    private const string RelatedJobColumns = """
        j.id, j.type, j.queue, j.state, j.continuation, j.created_at, j.finished_at,
        q.job_id IS NOT NULL, coalesce(q.ready, false), q.lease_owner, q.await_condition IS NOT NULL
        """;

    private const string BatchColumns = """
        id, state, total, greatest(0, succeeded) AS succeeded, greatest(0, failed) AS failed, greatest(0, cancelled) AS cancelled,
        condition, cancel_requested, created_at, finished_at
        """;

    private const string JobIdAfter = "AND j.id > @after_id";
    private const string BatchIdAfter = "AND id > @after_id";

    private const string ContinuationsTemplate = $$"""
        SELECT {{RelatedJobColumns}} FROM {schema}.jobs j LEFT JOIN {schema}.queue q ON q.job_id = j.id
        WHERE j.parent_id = @parent AND j.continuation IN {codes} AND j.id >= @lower {after}
        ORDER BY j.id LIMIT @limit
        """;

    private const string BatchJobsTemplate = $$"""
        SELECT {{RelatedJobColumns}} FROM {schema}.jobs j LEFT JOIN {schema}.queue q ON q.job_id = j.id
        WHERE j.batch_id = @batch AND j.id >= @lower {after}
        ORDER BY j.id LIMIT @limit
        """;

    private const string BatchContinuationsTemplate = $$"""
        SELECT {{BatchColumns}} FROM {schema}.batches WHERE parent_id = @parent {after} ORDER BY id LIMIT @limit
        """;

    private const string NestedBatchesTemplate = $$"""
        SELECT {{BatchColumns}} FROM {schema}.batches WHERE parent_batch_id = @batch {after} ORDER BY id LIMIT @limit
        """;

    private const string BatchesAfter = "WHERE id < @after_id";
    private const string BatchesOpenAfter = "AND id < @after_id";

    private const string BatchesTemplate = $$"""
        SELECT {{BatchColumns}} FROM {schema}.batches {after} ORDER BY id DESC LIMIT @limit
        """;

    private const string BatchesKeysTemplate = $$"""
        SELECT {{BatchColumns}} FROM {schema}.batches {after} ORDER BY id DESC LIMIT {portion}
        """;

    private const string BatchesOpenKeysTemplate = $$"""
        SELECT {{BatchColumns}} FROM {schema}.batches WHERE state <> 2 {after} ORDER BY id DESC LIMIT {portion}
        """;

    private const string BatchesMatches = """
        SELECT k.*, k.id AS o1 FROM k WHERE k.state = @state ORDER BY k.id DESC LIMIT @need
        """;

    private const string RecurringTemplate = """
        SELECT id, type, cron, time_zone, owner, paused, next_fire_at, last_fire_at, last_job_id, last_error
        FROM {schema}.recurring_jobs {after} ORDER BY id LIMIT @limit
        """;

    private const string RecurringSearchTemplate = """
        SELECT id, type, cron, time_zone, owner, paused, next_fire_at, last_fire_at, last_job_id, last_error
        FROM {schema}.recurring_jobs
        WHERE (id ILIKE @q_like ESCAPE '\' OR type ILIKE @q_like ESCAPE '\') {after}
        ORDER BY id LIMIT @limit
        """;

    private const string RecurringRunsTemplate = $$"""
        SELECT {{RelatedJobColumns}} FROM {schema}.jobs j LEFT JOIN {schema}.queue q ON q.job_id = j.id
        WHERE j.recurring_id = @id {after} ORDER BY j.id DESC LIMIT @limit
        """;

    private const string RecurringRunsSinceTemplate = $$"""
        SELECT {{RelatedJobColumns}} FROM {schema}.jobs j LEFT JOIN {schema}.queue q ON q.job_id = j.id
        WHERE j.recurring_id = @id AND j.id >= @from_id {after} ORDER BY j.id DESC LIMIT @limit
        """;

    private string WithAfter(string template, string after) => Render(template.Replace("{after}", after, StringComparison.Ordinal));

    private string BatchesPortion(string after) => Portion(BatchesKeysTemplate.Replace("{after}", after, StringComparison.Ordinal),
        last: "id", desc: "id", m: BatchesMatches, morder: "m.o1 DESC");

    private string BatchesOpenPortion(string after) => Portion(BatchesOpenKeysTemplate.Replace("{after}", after, StringComparison.Ordinal),
        last: "id", desc: "id", m: BatchesMatches, morder: "m.o1 DESC");

    private string JobContinuationsSql => field ??= WithAfter(ContinuationsTemplate.Replace("{codes}", "(1, 2, 6, 7)", StringComparison.Ordinal), "");
    private string JobContinuationsAfterSql => field ??= WithAfter(ContinuationsTemplate.Replace("{codes}", "(1, 2, 6, 7)", StringComparison.Ordinal), JobIdAfter);
    private string BatchParentContinuationsSql => field ??= WithAfter(ContinuationsTemplate.Replace("{codes}", "(3, 4, 8, 9)", StringComparison.Ordinal), "");
    private string BatchParentContinuationsAfterSql => field ??= WithAfter(ContinuationsTemplate.Replace("{codes}", "(3, 4, 8, 9)", StringComparison.Ordinal), JobIdAfter);
    private string BatchJobsSql => field ??= WithAfter(BatchJobsTemplate, "");
    private string BatchJobsAfterSql => field ??= WithAfter(BatchJobsTemplate, JobIdAfter);
    private string BatchContinuationsSql => field ??= WithAfter(BatchContinuationsTemplate, "");
    private string BatchContinuationsAfterSql => field ??= WithAfter(BatchContinuationsTemplate, BatchIdAfter);
    private string NestedBatchesSql => field ??= WithAfter(NestedBatchesTemplate, "");
    private string NestedBatchesAfterSql => field ??= WithAfter(NestedBatchesTemplate, BatchIdAfter);
    private string BatchesSql => field ??= WithAfter(BatchesTemplate, "");
    private string BatchesAfterSql => field ??= WithAfter(BatchesTemplate, BatchesAfter);
    private string BatchesPortionSql => field ??= BatchesPortion("");
    private string BatchesAfterPortionSql => field ??= BatchesPortion(BatchesAfter);
    private string BatchesOpenPortionSql => field ??= BatchesOpenPortion("");
    private string BatchesOpenAfterPortionSql => field ??= BatchesOpenPortion(BatchesOpenAfter);
    private string RecurringSql => field ??= WithAfter(RecurringTemplate, "");
    private string RecurringAfterSql => field ??= WithAfter(RecurringTemplate, "WHERE id > @after_text");
    private string RecurringSearchSql => field ??= WithAfter(RecurringSearchTemplate, "");
    private string RecurringSearchAfterSql => field ??= WithAfter(RecurringSearchTemplate, "AND id > @after_text");
    private string RecurringRunsSql => field ??= WithAfter(RecurringRunsTemplate, "");
    private string RecurringRunsAfterSql => field ??= WithAfter(RecurringRunsTemplate, "AND j.id < @after_id");
    private string RecurringRunsSinceSql => field ??= WithAfter(RecurringRunsSinceTemplate, "");
    private string RecurringRunsSinceAfterSql => field ??= WithAfter(RecurringRunsSinceTemplate, "AND j.id < @after_id");

    /// <summary>Continuation jobs (§6.2): codes 1, 2, 6, 7 for job parents and 3, 4, 8, 9 for batch parents (excludes batch continuation members code 5).</summary>
    public Task<Page<RelatedJobRow>> ListContinuationsAsync(Guid parentId, bool batchParent, DateTimeOffset parentCreatedAt, string? after,
        CancellationToken ct) =>
        KeysetAsync(batchParent ? BatchParentContinuationsSql : JobContinuationsSql,
            batchParent ? BatchParentContinuationsAfterSql : JobContinuationsAfterSql, after, CursorShape.Id, ps =>
            {
                P.Add(ps, "parent", parentId);
                P.Add(ps, "lower", LowerBound(parentCreatedAt));
            }, ReadRelatedJobRow, static r => new ListKey(r.Id), ct);

    /// <summary>Checks job existence and loads its continuation jobs inside one read-only transaction.</summary>
    public Task<Page<RelatedJobRow>?> GetJobContinuationsFragmentAsync(Guid jobId, string? after, CancellationToken ct) =>
        LoadCreatedAtThenKeysetAsync(JobCreatedAtSql, jobId, after, CursorShape.Id, JobContinuationsSql, JobContinuationsAfterSql,
            created => ps =>
            {
                P.Add(ps, "parent", jobId);
                P.Add(ps, "lower", LowerBound(created));
            }, ReadRelatedJobRow, static r => new ListKey(r.Id), ct);

    /// <summary>Checks job existence and loads its batch continuations inside one read-only transaction.</summary>
    public Task<Page<BatchRow>?> GetJobBatchContinuationsFragmentAsync(Guid jobId, string? after, CancellationToken ct) =>
        LoadCreatedAtThenKeysetAsync(JobCreatedAtSql, jobId, after, CursorShape.Id, BatchContinuationsSql, BatchContinuationsAfterSql,
            _ => ps => P.Add(ps, "parent", jobId), static r => ReadBatchRow(r, 0), static r => new ListKey(r.Id), ct);

    /// <summary>Checks batch existence and loads its member jobs inside one read-only transaction.</summary>
    public Task<Page<RelatedJobRow>?> GetBatchJobsFragmentAsync(Guid batchId, string? after, CancellationToken ct) =>
        LoadCreatedAtThenKeysetAsync(BatchCreatedAtSql, batchId, after, CursorShape.Id, BatchJobsSql, BatchJobsAfterSql,
            created => ps =>
            {
                P.Add(ps, "batch", batchId);
                P.Add(ps, "lower", LowerBound(created));
            }, ReadRelatedJobRow, static r => new ListKey(r.Id), ct);

    /// <summary>Checks batch existence and loads its nested batches inside one read-only transaction.</summary>
    public Task<Page<BatchRow>?> GetBatchNestedFragmentAsync(Guid batchId, string? after, CancellationToken ct) =>
        LoadCreatedAtThenKeysetAsync(BatchCreatedAtSql, batchId, after, CursorShape.Id, NestedBatchesSql, NestedBatchesAfterSql,
            _ => ps => P.Add(ps, "batch", batchId), static r => ReadBatchRow(r, 0), static r => new ListKey(r.Id), ct);

    /// <summary>Checks batch existence and loads its job continuations inside one read-only transaction.</summary>
    public Task<Page<RelatedJobRow>?> GetBatchContinuationsFragmentAsync(Guid batchId, string? after, CancellationToken ct) =>
        LoadCreatedAtThenKeysetAsync(BatchCreatedAtSql, batchId, after, CursorShape.Id, BatchParentContinuationsSql,
            BatchParentContinuationsAfterSql, created => ps =>
            {
                P.Add(ps, "parent", batchId);
                P.Add(ps, "lower", LowerBound(created));
            }, ReadRelatedJobRow, static r => new ListKey(r.Id), ct);

    /// <summary>Checks batch existence and loads its batch continuations inside one read-only transaction.</summary>
    public Task<Page<BatchRow>?> GetBatchBatchContinuationsFragmentAsync(Guid batchId, string? after, CancellationToken ct) =>
        LoadCreatedAtThenKeysetAsync(BatchCreatedAtSql, batchId, after, CursorShape.Id, BatchContinuationsSql, BatchContinuationsAfterSql,
            _ => ps => P.Add(ps, "parent", batchId), static r => ReadBatchRow(r, 0), static r => new ListKey(r.Id), ct);

    public Task<Page<BatchRow>> ListBatchContinuationsAsync(Guid parentId, string? after, CancellationToken ct) =>
        KeysetAsync(BatchContinuationsSql, BatchContinuationsAfterSql, after, CursorShape.Id, ps => P.Add(ps, "parent", parentId),
            static r => ReadBatchRow(r, 0), static r => new ListKey(r.Id), ct);

    public Task<Page<RelatedJobRow>> ListBatchJobsAsync(Guid batchId, DateTimeOffset batchCreatedAt, string? after, CancellationToken ct) =>
        KeysetAsync(BatchJobsSql, BatchJobsAfterSql, after, CursorShape.Id, ps =>
        {
            P.Add(ps, "batch", batchId);
            P.Add(ps, "lower", LowerBound(batchCreatedAt));
        }, ReadRelatedJobRow, static r => new ListKey(r.Id), ct);

    public Task<Page<BatchRow>> ListNestedBatchesAsync(Guid batchId, string? after, CancellationToken ct) =>
        KeysetAsync(NestedBatchesSql, NestedBatchesAfterSql, after, CursorShape.Id, ps => P.Add(ps, "batch", batchId),
            static r => ReadBatchRow(r, 0), static r => new ListKey(r.Id), ct);

    /// <summary>Lists batches (§6.1): direct PK LIMIT when unfiltered, batches_open partial index for non-Succeeded filters, chunked scan for Succeeded.</summary>
    public Task<Page<BatchRow>> ListBatchesAsync(BatchState? state, string? after, CancellationToken ct)
    {
        if (state is not { } filter)
        {
            return KeysetAsync(BatchesSql, BatchesAfterSql, after, CursorShape.Id, static _ => { },
                static r => ReadBatchRow(r, 0), static r => new ListKey(r.Id), ct);
        }
        if (filter != BatchState.Succeeded)
        {
            return PortionPageAsync(BatchesOpenPortionSql, BatchesOpenAfterPortionSql, after, CursorShape.Id,
                ps => P.Add(ps, "state", (short)filter), ReadBatchRow, static r => new ListKey(r.Id), ct);
        }
        return PortionPageAsync(BatchesPortionSql, BatchesAfterPortionSql, after, CursorShape.Id, ps => P.Add(ps, "state", (short)filter),
            ReadBatchRow, static r => new ListKey(r.Id), ct);
    }

    public Task<Page<RecurringRow>> ListRecurringAsync(string? after, CancellationToken ct, string? q = null) =>
        q is null
            ? KeysetAsync(RecurringSql, RecurringAfterSql, after, CursorShape.Text, static _ => { }, ReadRecurringRow,
                static r => new ListKey(Guid.Empty, Text: r.Id), ct)
            : KeysetAsync(RecurringSearchSql, RecurringSearchAfterSql, after, CursorShape.Text,
                ps => P.Add(ps, "q_like", "%" + EscapeLike(q) + "%"), ReadRecurringRow,
                static r => new ListKey(Guid.Empty, Text: r.Id), ct);

    private static RecurringRow ReadRecurringRow(NpgsqlDataReader r) => new(
        r.GetString(0), r.GetString(1), r.GetString(2), r.GetString(3), r.GetNullable<string>(4), r.GetBoolean(5),
        r.GetNullableValue<DateTime>(6), r.GetNullableValue<DateTime>(7), r.GetNullableValue<Guid>(8), r.GetNullable<string>(9));

    /// <summary>Recurring job run history ordered by id DESC with derived state.</summary>
    public Task<Page<RelatedJobRow>> ListRecurringRunsAsync(string recurringId, string? after, CancellationToken ct)
    {
        if (options.DefaultSearchWindowDays is { } windowDays)
        {
            var fromId = UuidV7.LowerBound(time.GetUtcNow().AddDays(-windowDays).AddDays(-1));
            return KeysetAsync(RecurringRunsSinceSql, RecurringRunsSinceAfterSql, after, CursorShape.Id, ps =>
            {
                P.Add(ps, "id", recurringId);
                P.Add(ps, "from_id", fromId);
            }, ReadRelatedJobRow, static r => new ListKey(r.Id), ct);
        }
        return KeysetAsync(RecurringRunsSql, RecurringRunsAfterSql, after, CursorShape.Id, ps => P.Add(ps, "id", recurringId),
            ReadRelatedJobRow, static r => new ListKey(r.Id), ct);
    }

    /// <summary>UUIDv7 lower bound one day before creation to allow for client clock skew (§6.2).</summary>
    private static Guid LowerBound(DateTimeOffset createdAt) => UuidV7.LowerBound(createdAt.AddDays(-1));

    /// <summary>Keyset page returning up to pageSize + 1 rows after the cursor (or after_text for Text shape).</summary>
    private async Task<Page<T>> KeysetAsync<T>(string firstSql, string afterSql, string? after, CursorShape shape,
        Action<NpgsqlParameterCollection> bind, Func<NpgsqlDataReader, T> readRow, Func<T, ListKey> keyOf, CancellationToken ct,
        int pageSize = PageSize)
    {
        var key = Cursor.Decode(after, shape);
        var fetched = await ReadAsync(key is null ? firstSql : afterSql, ps =>
        {
            P.Add(ps, "limit", pageSize + 1);
            bind(ps);
            if (shape != CursorShape.Text)
            {
                BindAfter(ps, key);
            }
            else if (key is { } k)
            {
                P.Add(ps, "after_text", k.Text!);
            }
        }, (r, c) => r.ReadAllAsync(readRow, c), ct);
        return LimitPage(fetched, keyOf, shape, pageSize);
    }

    private async Task<Page<T>?> LoadCreatedAtThenKeysetAsync<T>(string createdAtSql, Guid parentId, string? after, CursorShape shape,
        string firstSql, string afterSql, Func<DateTimeOffset, Action<NpgsqlParameterCollection>> bindFactory,
        Func<NpgsqlDataReader, T> readRow, Func<T, ListKey> keyOf, CancellationToken ct, int pageSize = PageSize)
    {
        // Decode cursor before acquiring a connection or transaction.
        var key = Cursor.Decode(after, shape);
        return await InReadTransactionAsync<Page<T>?>(async (session, txCt) =>
        {
            var createdAt = await session.QueryAsync(createdAtSql, ps => P.Add(ps, "id", parentId),
                static async (r, c) => await r.ReadAsync(c) ? r.GetFieldValue<DateTimeOffset>(0) : (DateTimeOffset?)null, txCt);
            if (createdAt is not { } created)
            {
                return null;
            }
            var bind = bindFactory(created);
            var fetched = await session.QueryAsync(key is null ? firstSql : afterSql, ps =>
            {
                P.Add(ps, "limit", pageSize + 1);
                bind(ps);
                BindAfter(ps, key);
            }, (r, c) => r.ReadAllAsync(readRow, c), txCt);
            return LimitPage(fetched, keyOf, shape, pageSize);
        }, ct);
    }

    private static RelatedJobRow ReadRelatedJobRow(NpgsqlDataReader r) => new(r.GetGuid(0), r.GetString(1), r.GetString(2),
        PgBoltStore.Derive(r.GetInt16(3), r.GetBoolean(7), r.GetBoolean(8), r.GetNullableValue<Guid>(9), r.GetBoolean(10)),
        r.GetNullableValue<short>(4), r.GetDateTime(5), r.GetNullableValue<DateTime>(6));

    private static BatchRow ReadBatchRow(NpgsqlDataReader r, int o) => new(r.GetGuid(o), (BatchState)r.GetInt16(o + 1), r.GetInt32(o + 2),
        r.GetInt32(o + 3), r.GetInt32(o + 4), r.GetInt32(o + 5), r.GetNullableValue<short>(o + 6), r.GetBoolean(o + 7),
        r.GetDateTime(o + 8), r.GetNullableValue<DateTime>(o + 9));
}
