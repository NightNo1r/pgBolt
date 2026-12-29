using System.Data;
using Npgsql;
using NpgsqlTypes;

namespace PgBolt.Postgres.Storage;

public sealed partial class PgBoltStore
{
    private const string QueueInsertColumns =
        "job_id, queue, priority, run_at, ready, max_attempts, unique_key, unique_cooldown, unique_cooldown_trigger";

    private const string JobsInsertColumns =
        "id, type, queue, priority, args, state, max_attempts, retry_delays, unique_key, trace_parent, trace_state, baggage, headers, created_at";

    private const string CooldownLockTemplate =
        "SELECT pg_advisory_xact_lock(hashtextextended('pgbolt:{schema}:cd:' || @unique_key, 0))";

    private const string EnqueueSingleTemplate = $$"""
        WITH existing AS (
            SELECT id FROM {schema}.jobs WHERE id = @id
        ),
        q AS (
            INSERT INTO {schema}.queue ({{QueueInsertColumns}})
            SELECT @id, @queue, @priority, r.run_at, r.run_at <= now(), @max_attempts, @unique_key, @unique_cooldown, @unique_cooldown_trigger
            FROM (SELECT COALESCE(@run_at::timestamptz, now() + @delay) AS run_at) r
            WHERE NOT EXISTS (SELECT 1 FROM existing)
            ON CONFLICT DO NOTHING
            RETURNING job_id
        ),
        j AS (
            INSERT INTO {schema}.jobs ({{JobsInsertColumns}})
            SELECT @id, @type, @queue, @priority, @args, 0, @max_attempts, @retry_delays,
                   @unique_key, @trace_parent, @trace_state, @baggage, @headers, now()
            FROM q
        )
        SELECT EXISTS (SELECT 1 FROM q) AS created,
               EXISTS (SELECT 1 FROM existing) AS existed
        """;

    private const string EnqueueSingleCooldownTemplate = $$"""
        WITH existing AS (
            SELECT id FROM {schema}.jobs WHERE id = @id
        ),
        q AS (
            INSERT INTO {schema}.queue ({{QueueInsertColumns}})
            SELECT @id, @queue, @priority, r.run_at, r.run_at <= now(), @max_attempts, @unique_key, @unique_cooldown, @unique_cooldown_trigger
            FROM (SELECT COALESCE(@run_at::timestamptz, now() + @delay) AS run_at) r
            WHERE NOT EXISTS (SELECT 1 FROM existing)
              AND NOT EXISTS (SELECT 1 FROM {schema}.unique_cooldowns
                              WHERE unique_key = @unique_key AND expires_at > now())
            ON CONFLICT DO NOTHING
            RETURNING job_id
        ),
        j AS (
            INSERT INTO {schema}.jobs ({{JobsInsertColumns}})
            SELECT @id, @type, @queue, @priority, @args, 0, @max_attempts, @retry_delays,
                   @unique_key, @trace_parent, @trace_state, @baggage, @headers, now()
            FROM q
        )
        SELECT EXISTS (SELECT 1 FROM q) AS created,
               EXISTS (SELECT 1 FROM existing) AS existed
        """;

    private const string ReplaceUniqueTemplate = """
        WITH uq AS (
            UPDATE {schema}.queue q
            SET queue = @queue,
                priority = @priority,
                run_at = COALESCE(@run_at::timestamptz, now() + @delay),
                ready = COALESCE(@run_at::timestamptz, now() + @delay) <= now(),
                max_attempts = @max_attempts,
                unique_cooldown = @unique_cooldown,
                unique_cooldown_trigger = @unique_cooldown_trigger
            WHERE q.job_id = @existing_id
              AND q.lease_owner IS NULL
              AND q.await_condition IS NULL
              AND EXISTS (SELECT 1 FROM {schema}.jobs j WHERE j.id = @existing_id AND j.id = q.job_id AND j.type = @type)
            RETURNING q.job_id
        )
        UPDATE {schema}.jobs j
        SET queue = @queue,
            args = @args,
            priority = @priority,
            max_attempts = @max_attempts,
            retry_delays = @retry_delays,
            headers = @headers,
            trace_parent = @trace_parent,
            trace_state = @trace_state,
            baggage = @baggage
        FROM uq
        WHERE j.id = @existing_id AND j.id = uq.job_id
        """;

    private const string ResolveSingleTemplate = """
        SELECT j.id IS NOT NULL AS exists_by_id, q.job_id AS existing_id
        FROM (VALUES (1)) AS one(x)
        LEFT JOIN {schema}.jobs  j ON j.id = @id
        LEFT JOIN {schema}.queue q ON q.unique_key = @unique_key
        """;

    /// <summary>
    /// Shared enqueue SQL (§5.1): rows already present by ID after a retry, remaining input, queue rows without graph columns, and results for src
    /// rows. Reuses fragments without changing statement text.
    /// </summary>
    private const string EnqueueInputCtes = """
        existing AS (
            SELECT id FROM {schema}.jobs WHERE id = ANY(@ids)
        ),
        input AS (
            SELECT * FROM src WHERE id NOT IN (SELECT id FROM existing)
        ),
        """;

    private const string EnqueueQueueCte = $$"""
        q AS (
            INSERT INTO {schema}.queue ({{QueueInsertColumns}})
            SELECT id, @queue, @priority, r.run_at, r.run_at <= now(), @max_attempts, unique_key, @unique_cooldown, @unique_cooldown_trigger
            FROM input CROSS JOIN LATERAL (SELECT COALESCE(input.run_at, now() + @delay) AS run_at) r
            ORDER BY unique_key, id
            ON CONFLICT DO NOTHING
            RETURNING job_id
        ),
        """;

    private const string EnqueueResultSelect = """
        SELECT s.id,
               q.job_id IS NOT NULL AS created,
               e.id     IS NOT NULL AS existed,
               s.ord
        FROM src s
        LEFT JOIN q        ON q.job_id = s.id
        LEFT JOIN existing e ON e.id = s.id
        """;

    private const string EnqueueTemplate = $$"""
        WITH src AS (
            SELECT * FROM unnest(@ids::uuid[], @args::jsonb[], @run_at::timestamptz[], @unique_keys::text[])
                     WITH ORDINALITY AS t(id, args, run_at, unique_key, ord)
        ),
        {{EnqueueInputCtes}}
        {{EnqueueQueueCte}}
        j AS (
            INSERT INTO {schema}.jobs (id, type, queue, priority, args, state, max_attempts, retry_delays,
                                       unique_key, trace_parent, trace_state, baggage, created_at)
            SELECT i.id, @type, @queue, @priority, i.args, 0, @max_attempts, @retry_delays,
                   i.unique_key, @trace_parent, @trace_state, @baggage, now()
            FROM input i JOIN q ON q.job_id = i.id
        )
        {{EnqueueResultSelect}}
        """;

    private const string EnqueueWithHeadersTemplate = $$"""
        WITH src AS (
            SELECT * FROM unnest(@ids::uuid[], @args::jsonb[], @run_at::timestamptz[], @unique_keys::text[], @headers::jsonb[])
                     WITH ORDINALITY AS t(id, args, run_at, unique_key, headers, ord)
        ),
        {{EnqueueInputCtes}}
        {{EnqueueQueueCte}}
        j AS (
            INSERT INTO {schema}.jobs ({{JobsInsertColumns}})
            SELECT i.id, @type, @queue, @priority, i.args, 0, @max_attempts, @retry_delays,
                   i.unique_key, @trace_parent, @trace_state, @baggage, i.headers, now()
            FROM input i JOIN q ON q.job_id = i.id
        )
        {{EnqueueResultSelect}}
        """;

    /// <summary>
    /// EnqueueTemplate variant for ticks and Trigger with scheduled_at and recurring_id arrays (Part 4 §8). scheduled_at = COALESCE(i.scheduled_at,
    /// now()). Trigger passes NULL for database time (§5.4). The regular client does not use this variant.
    /// </summary>
    private const string RecurringEnqueueTemplate = $$"""
        WITH src AS (
            SELECT * FROM unnest(@ids::uuid[], @args::jsonb[], @run_at::timestamptz[], @unique_keys::text[],
                                 @scheduled_at::timestamptz[], @recurring_ids::text[])
                     WITH ORDINALITY AS t(id, args, run_at, unique_key, scheduled_at, recurring_id, ord)
        ),
        {{EnqueueInputCtes}}
        {{EnqueueQueueCte}}
        j AS (
            INSERT INTO {schema}.jobs (id, type, queue, priority, args, state, max_attempts, retry_delays,
                                       unique_key, trace_parent, trace_state, baggage, created_at, recurring_id, scheduled_at)
            SELECT i.id, @type, @queue, @priority, i.args, 0, @max_attempts, @retry_delays,
                   i.unique_key, @trace_parent, @trace_state, @baggage, now(), i.recurring_id, COALESCE(i.scheduled_at, now())
            FROM input i JOIN q ON q.job_id = i.id
        )
        {{EnqueueResultSelect}}
        """;

    private string RecurringEnqueueSql => field ??= Render(RecurringEnqueueTemplate);

    /// <summary>
    /// Workflow EnqueueTemplate variant (Part 5 §6.1, step 2) with per-row parent_id, continuation (= await_condition), notify, and batch_id in
    /// queue and jobs. A continuation starts Awaiting with ready = false and run_at = 'infinity' (§4).
    /// </summary>
    private const string WorkflowEnqueueTemplate = $$"""
        WITH src AS (
            SELECT * FROM unnest(@ids::uuid[], @args::jsonb[], @run_at::timestamptz[], @unique_keys::text[],
                                 @parent_ids::uuid[], @continuations::smallint[], @notify::boolean[], @batch_ids::uuid[],
                                 @headers::jsonb[])
                     WITH ORDINALITY AS t(id, args, run_at, unique_key, parent_id, continuation, notify, batch_id, headers, ord)
        ),
        {{EnqueueInputCtes}}
        q AS (
            INSERT INTO {schema}.queue ({{QueueInsertColumns}}, parent_id, await_condition, batch_id, notify, deadline_at)
            SELECT id, @queue, @priority, r.run_at, input.continuation IS NULL AND r.run_at <= now(), @max_attempts, unique_key,
                   @unique_cooldown, @unique_cooldown_trigger, parent_id, continuation, batch_id, notify,
                   CASE WHEN input.continuation IS NULL AND @deadline_timeout::interval IS NOT NULL THEN now() + @deadline_timeout::interval ELSE NULL END
            FROM input CROSS JOIN LATERAL (
                SELECT CASE WHEN input.continuation IS NULL THEN COALESCE(input.run_at, now() + @delay)
                            ELSE 'infinity'::timestamptz END AS run_at) r
            WHERE input.unique_key IS NULL
               OR NOT EXISTS (
                   SELECT 1 FROM {schema}.unique_cooldowns cd
                   WHERE cd.unique_key = input.unique_key AND cd.expires_at > now()
               )
            ORDER BY unique_key, id
            ON CONFLICT DO NOTHING
            RETURNING job_id
        ),
        j AS (
            INSERT INTO {schema}.jobs ({{JobsInsertColumns}}, parent_id, batch_id, continuation, notify)
            SELECT i.id, @type, @queue, @priority, i.args, 0, @max_attempts, @retry_delays,
                   i.unique_key, @trace_parent, @trace_state, @baggage, i.headers, now(),
                   i.parent_id, i.batch_id, i.continuation, i.notify
            FROM input i JOIN q ON q.job_id = i.id
        )
        {{EnqueueResultSelect}}
        """;

    private string CooldownLockSql => field ??= Render(CooldownLockTemplate);

    private string WorkflowEnqueueSql => field ??= Render(WorkflowEnqueueTemplate);
    private string EnqueueWithHeadersSql => field ??= Render(EnqueueWithHeadersTemplate);
    private string EnqueueSingleCooldownSql => field ??= Render(EnqueueSingleCooldownTemplate);
    private string ReplaceUniqueSql => field ??= Render(ReplaceUniqueTemplate);

    /// <summary>
    /// Graph arrays select workflow columns, RecurringIds selects schedule columns, and other calls use the original client SQL (Part 4 §8, Part 5
    /// §6.1).
    /// </summary>
    internal string EnqueueSqlFor(EnqueueBatch batch) =>
        batch.ParentIds is not null ? WorkflowEnqueueSql
            : batch.RecurringIds is not null ? RecurringEnqueueSql
            : (batch.HeadersJson is not null || batch.HeadersUtf8 is not null) ? EnqueueWithHeadersSql
            : EnqueueSql;

    private const string ResolveTemplate = """
        SELECT s.id, j.id IS NOT NULL AS exists_by_id, q.job_id AS existing_id, s.ord
        FROM unnest(@ids::uuid[], @unique_keys::text[]) WITH ORDINALITY AS s(id, unique_key, ord)
        LEFT JOIN {schema}.jobs  j ON j.id = s.id AND j.id = ANY(@ids)
        LEFT JOIN {schema}.queue q ON q.unique_key = s.unique_key
        """;

    private string EnqueueSingleSql => field ??= Render(EnqueueSingleTemplate);
    private string ResolveSingleSql => field ??= Render(ResolveSingleTemplate);
    internal string EnqueueSql => field ??= Render(EnqueueTemplate);
    private string ResolveSql => field ??= Render(ResolveTemplate);

    /// <summary>Scalar fast path for a single job with direct UTF-8 jsonb bytes (no unnest, no array allocations).</summary>
    public Task<EnqueueRowResult> EnqueueSingleAsync(
        Guid id,
        string type,
        string queue,
        short priority,
        int maxAttempts,
        int[]? retryDelaysSeconds,
        string? traceParent,
        TimeSpan delay,
        byte[] argsUtf8,
        DateTime? runAtUtc,
        string? uniqueKey,
        NpgsqlTransaction? transaction,
        CancellationToken ct) =>
        EnqueueSingleAsync(
            id, type, queue, priority, maxAttempts, retryDelaysSeconds,
            traceParent, null, null, null, delay, argsUtf8, runAtUtc, uniqueKey,
            UniqueConflictPolicy.Skip, null, transaction, ct);

    internal async Task<EnqueueRowResult> EnqueueSingleAsync(
        Guid id,
        string type,
        string queue,
        short priority,
        int maxAttempts,
        int[]? retryDelaysSeconds,
        string? traceParent,
        string? traceState,
        string? baggage,
        byte[]? headersUtf8,
        TimeSpan delay,
        byte[] argsUtf8,
        DateTime? runAtUtc,
        string? uniqueKey,
        UniqueConflictPolicy uniqueConflict,
        TimeSpan? uniqueCooldown,
        NpgsqlTransaction? transaction,
        CancellationToken ct) =>
        (await EnqueueSingleWithReplaceAsync(
            id, type, queue, priority, maxAttempts, retryDelaysSeconds,
            traceParent, traceState, baggage, headersUtf8, delay, argsUtf8, runAtUtc, uniqueKey,
            uniqueConflict, uniqueCooldown, transaction, ct)).Row;

    internal async Task<(EnqueueRowResult Row, bool Replaced)> EnqueueSingleWithReplaceAsync(
        Guid id,
        string type,
        string queue,
        short priority,
        int maxAttempts,
        int[]? retryDelaysSeconds,
        string? traceParent,
        string? traceState,
        string? baggage,
        byte[]? headersUtf8,
        TimeSpan delay,
        byte[] argsUtf8,
        DateTime? runAtUtc,
        string? uniqueKey,
        UniqueConflictPolicy uniqueConflict,
        TimeSpan? uniqueCooldown,
        NpgsqlTransaction? transaction,
        CancellationToken ct,
        UniqueCooldownTrigger uniqueCooldownTrigger = UniqueCooldownTrigger.OnSucceeded)
    {
        ArgumentNullException.ThrowIfNull(argsUtf8);
        if (delay < TimeSpan.Zero)
        {
            throw new ArgumentException("Delay must be non-negative.");
        }

        if (maxAttempts < 1)
        {
            throw new ArgumentException("MaxAttempts must be >= 1.");
        }

        if (runAtUtc is { Kind: not DateTimeKind.Utc })
        {
            throw new ArgumentException("RunAtUtc values must have DateTimeKind.Utc.");
        }

        if (uniqueCooldown is { } cd && cd < TimeSpan.Zero)
        {
            throw new ArgumentException("UniqueCooldown must be non-negative.");
        }

        if (transaction is not null)
        {
            var conn = transaction.Connection ?? throw new InvalidOperationException("The transaction is already completed.");
            return await EnqueueSingleOnceAsync(
                conn, transaction, id, type, queue, priority, maxAttempts, retryDelaysSeconds,
                traceParent, traceState, baggage, headersUtf8, delay, argsUtf8, runAtUtc, uniqueKey,
                uniqueConflict, uniqueCooldown, uniqueCooldownTrigger, ct);
        }

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await using var conn = await _dataSource.OpenConnectionAsync(ct);
                return await EnqueueSingleOnceAsync(
                    conn, null, id, type, queue, priority, maxAttempts, retryDelaysSeconds,
                    traceParent, traceState, baggage, headersUtf8, delay, argsUtf8, runAtUtc, uniqueKey,
                    uniqueConflict, uniqueCooldown, uniqueCooldownTrigger, ct);
            }
            catch (Exception e) when (attempt < MaxStatementAttempts && !ct.IsCancellationRequested
                                      && ((e is PostgresException pg && IsJobsPrimaryKeyViolation(pg))
                                          || (_retryOnConflict && DbRetry.IsRetryable(e))))
            {
                OnRetry?.Invoke(DbRetry.GetReason(e));
                await Task.Delay(DbRetry.GetDelay(attempt), ct);
            }
        }
    }

    private async Task<(EnqueueRowResult Row, bool Replaced)> EnqueueSingleOnceAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        Guid id,
        string type,
        string queue,
        short priority,
        int maxAttempts,
        int[]? retryDelaysSeconds,
        string? traceParent,
        string? traceState,
        string? baggage,
        byte[]? headersUtf8,
        TimeSpan delay,
        byte[] argsUtf8,
        DateTime? runAtUtc,
        string? uniqueKey,
        UniqueConflictPolicy uniqueConflict,
        TimeSpan? uniqueCooldown,
        UniqueCooldownTrigger uniqueCooldownTrigger,
        CancellationToken ct)
    {
        var useCooldown = uniqueCooldown is { } cd && cd > TimeSpan.Zero && uniqueKey is not null;
        var useLockTimeout = tx is null && HasSessionTimeouts;
        var sql = useCooldown ? EnqueueSingleCooldownSql : EnqueueSingleSql;
        bool created;
        bool existed;
        if (useCooldown || useLockTimeout)
        {
            // Separate batch command for advisory lock ensures EnqueueSingleCooldownSql takes a fresh
            // READ COMMITTED snapshot after any concurrent AckAsync commits its unique_cooldowns row.
            await using var batch = CreateBatch(conn, tx);
            if (useLockTimeout)
            {
                AddLockTimeoutCommand(batch);
            }

            if (useCooldown)
            {
                var lockCmd = new NpgsqlBatchCommand(CooldownLockSql);
                P.Add(lockCmd.Parameters, "unique_key", uniqueKey!);
                batch.BatchCommands.Add(lockCmd);
            }

            var insertCmd = new NpgsqlBatchCommand(sql);
            BindSingleEnqueue(insertCmd.Parameters, id, type, queue, priority, maxAttempts, retryDelaysSeconds,
                traceParent, traceState, baggage, headersUtf8, delay, argsUtf8, runAtUtc, uniqueKey, uniqueCooldown, uniqueCooldownTrigger);
            batch.BatchCommands.Add(insertCmd);
            await PrepareAsync(batch, ct);

            await using var r = await batch.ExecuteReaderAsync(ct);
            var skips = (useLockTimeout ? 1 : 0) + (useCooldown ? 1 : 0);
            for (var i = 0; i < skips; i++)
            {
                await r.NextResultAsync(ct);
            }

            await r.ReadAsync(ct);
            created = r.GetBoolean(0);
            existed = r.GetBoolean(1);
        }
        else
        {
            await using var cmd = CreateCommand(sql, conn, tx);
            BindSingleEnqueue(cmd.Parameters, id, type, queue, priority, maxAttempts, retryDelaysSeconds,
                traceParent, traceState, baggage, headersUtf8, delay, argsUtf8, runAtUtc, uniqueKey, uniqueCooldown, uniqueCooldownTrigger);
            await PrepareAsync(cmd, ct);

            await using var r = await cmd.ExecuteReaderAsync(CommandBehavior.SingleRow, ct);
            await r.ReadAsync(ct);
            created = r.GetBoolean(0);
            existed = r.GetBoolean(1);
        }

        if (created || existed)
        {
            return (new EnqueueRowResult(id, true), false);
        }

        bool existsById;
        Guid? existingId;
        await using (var cmd = CreateCommand(ResolveSingleSql, conn, tx))
        {
            P.Add(cmd.Parameters, "id", id);
            P.AddNullable(cmd.Parameters, "unique_key", uniqueKey, NpgsqlDbType.Text);
            await PrepareAsync(cmd, ct);

            await using var r = await cmd.ExecuteReaderAsync(CommandBehavior.SingleRow, ct);
            await r.ReadAsync(ct);
            existsById = r.GetBoolean(0);
            existingId = r.GetNullableValue<Guid>(1);
        }

        if (existsById)
        {
            return (new EnqueueRowResult(id, true), false);
        }

        var replaced = false;
        if (uniqueConflict == UniqueConflictPolicy.Replace && existingId is { } targetId)
        {
            await using var replace = CreateCommand(ReplaceUniqueSql, conn, tx);
            var ps = replace.Parameters;
            P.Add(ps, "existing_id", targetId);
            P.Add(ps, "type", type);
            P.Add(ps, "queue", queue);
            P.Add(ps, "args", argsUtf8, NpgsqlDbType.Jsonb);
            P.AddValue(ps, "run_at", runAtUtc, NpgsqlDbType.TimestampTz);
            P.Add(ps, "delay", delay);
            P.Add(ps, "priority", priority);
            P.Add(ps, "max_attempts", maxAttempts);
            P.AddNullable(ps, "retry_delays", retryDelaysSeconds, NpgsqlDbType.Array | NpgsqlDbType.Integer);
            P.AddNullable(ps, "trace_parent", traceParent, NpgsqlDbType.Text);
            P.AddNullable(ps, "trace_state", traceState, NpgsqlDbType.Text);
            P.AddNullable(ps, "baggage", baggage, NpgsqlDbType.Text);
            P.AddNullable(ps, "headers", headersUtf8, NpgsqlDbType.Jsonb);
            P.AddValue(ps, "unique_cooldown", uniqueCooldown, NpgsqlDbType.Interval);
            P.Add(ps, "unique_cooldown_trigger", (short)uniqueCooldownTrigger, NpgsqlDbType.Smallint);
            await PrepareAsync(replace, ct);

            replaced = await replace.ExecuteNonQueryAsync(ct) > 0;
        }

        return (new EnqueueRowResult(existingId, false), replaced);
    }

    private static void BindSingleEnqueue(
        NpgsqlParameterCollection ps,
        Guid id,
        string type,
        string queue,
        short priority,
        int maxAttempts,
        int[]? retryDelaysSeconds,
        string? traceParent,
        string? traceState,
        string? baggage,
        byte[]? headersUtf8,
        TimeSpan delay,
        byte[] argsUtf8,
        DateTime? runAtUtc,
        string? uniqueKey,
        TimeSpan? uniqueCooldown,
        UniqueCooldownTrigger uniqueCooldownTrigger)
    {
        P.Add(ps, "id", id);
        P.Add(ps, "args", argsUtf8, NpgsqlDbType.Jsonb);
        P.AddValue(ps, "run_at", runAtUtc, NpgsqlDbType.TimestampTz);
        P.AddNullable(ps, "unique_key", uniqueKey, NpgsqlDbType.Text);
        P.Add(ps, "type", type);
        P.Add(ps, "queue", queue);
        P.Add(ps, "priority", priority);
        P.Add(ps, "max_attempts", maxAttempts);
        P.AddNullable(ps, "retry_delays", retryDelaysSeconds, NpgsqlDbType.Array | NpgsqlDbType.Integer);
        P.AddNullable(ps, "trace_parent", traceParent, NpgsqlDbType.Text);
        P.AddNullable(ps, "trace_state", traceState, NpgsqlDbType.Text);
        P.AddNullable(ps, "baggage", baggage, NpgsqlDbType.Text);
        P.AddNullable(ps, "headers", headersUtf8, NpgsqlDbType.Jsonb);
        P.AddValue(ps, "unique_cooldown", uniqueCooldown, NpgsqlDbType.Interval);
        P.Add(ps, "unique_cooldown_trigger", (short)uniqueCooldownTrigger, NpgsqlDbType.Smallint);
        P.Add(ps, "delay", delay);
    }

    /// <summary>Enqueues a batch of jobs in one statement, optionally inside a caller-supplied transaction.</summary>
    /// <param name="batch">Batch payload containing shared scalars and per-row arrays.</param>
    /// <param name="transaction">Optional READ COMMITTED transaction to enlist in.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>One <see cref="EnqueueRowResult"/> per input row, in order.</returns>
    public async Task<IReadOnlyList<EnqueueRowResult>> EnqueueAsync(EnqueueBatch batch, NpgsqlTransaction? transaction, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(batch);
        batch.Validate();

        if (transaction is not null)
        {
            // Внутри пользовательской транзакции повторов нет (§9).
            var conn = transaction.Connection ?? throw new InvalidOperationException("The transaction is already completed.");
            return await EnqueueOnceAsync(conn, transaction, batch, ct);
        }

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await using var conn = await _dataSource.OpenConnectionAsync(ct);
                return await EnqueueOnceAsync(conn, null, batch, ct);
            }
            catch (Exception e) when (attempt < MaxStatementAttempts && !ct.IsCancellationRequested
                                      && ((e is PostgresException pg && IsJobsPrimaryKeyViolation(pg))
                                          || (_retryOnConflict && DbRetry.IsRetryable(e))))
            {
                // 23505 по PK jobs: исходная попытка закоммитилась между снимком existing и вставкой — повтор увидит её (§5.1).
                OnRetry?.Invoke(DbRetry.GetReason(e));
                await Task.Delay(DbRetry.GetDelay(attempt), ct);
            }
        }
    }

    private static bool IsJobsPrimaryKeyViolation(PostgresException e) =>
        e.SqlState == PostgresErrorCodes.UniqueViolation
        && e.TableName is { } table
        && (table == "jobs" || table.StartsWith("jobs_", StringComparison.Ordinal));

    private async Task<IReadOnlyList<EnqueueRowResult>> EnqueueOnceAsync(
        NpgsqlConnection conn, NpgsqlTransaction? tx, EnqueueBatch b, CancellationToken ct)
    {
        var count = b.Ids.Length;
        var results = new EnqueueRowResult[count];
        var resolved = 0;

        // Populate directly by unnest ordinality — no Dictionary<Guid, int> or intermediate bool[] buffers.
        if (tx is null && HasSessionTimeouts)
        {
            await using var batch = CreateBatch(conn);
            AddLockTimeoutCommand(batch);
            var enqCmd = new NpgsqlBatchCommand(EnqueueSqlFor(b));
            BindEnqueue(enqCmd.Parameters, b);
            batch.BatchCommands.Add(enqCmd);
            await PrepareAsync(batch, ct);

            await using var r = await batch.ExecuteReaderAsync(ct);
            await r.NextResultAsync(ct);
            while (await r.ReadAsync(ct))
            {
                var i = (int)r.GetInt64(3) - 1;
                if (r.GetBoolean(1) || r.GetBoolean(2))
                {
                    results[i] = new EnqueueRowResult(b.Ids[i], true);
                    resolved++;
                }
            }
        }
        else
        {
            await using var cmd = CreateCommand(EnqueueSqlFor(b), conn, tx);
            BindEnqueue(cmd.Parameters, b);
            await PrepareAsync(cmd, ct);

            await using var r = await cmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                var i = (int)r.GetInt64(3) - 1;
                if (r.GetBoolean(1) || r.GetBoolean(2))
                {
                    results[i] = new EnqueueRowResult(b.Ids[i], true);
                    resolved++;
                }
            }
        }

        if (resolved == count)
        {
            return results;
        }

        var unresolved = new List<int>(count - resolved);
        for (var i = 0; i < count; i++)
        {
            if (results[i].Id is null && !results[i].Created)
            {
                unresolved.Add(i);
            }
        }

        var unresolvedIds = new Guid[unresolved.Count];
        var unresolvedKeys = new string?[unresolved.Count];
        for (var i = 0; i < unresolved.Count; i++)
        {
            var idx = unresolved[i];
            unresolvedIds[i] = b.Ids[idx];
            unresolvedKeys[i] = b.UniqueKeys[idx];
        }

        // Конфликт в queue: по unique_key или по PK с ещё не видимой исходной транзакцией. Новый снимок (§5.1).
        await using (var cmd = CreateCommand(ResolveSql, conn, tx))
        {
            P.Add(cmd.Parameters, "ids", unresolvedIds);
            P.Add(cmd.Parameters, "unique_keys", unresolvedKeys, NpgsqlDbType.Array | NpgsqlDbType.Text);
            await PrepareAsync(cmd, ct);

            await using var r = await cmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                var idx = unresolved[(int)r.GetInt64(3) - 1];
                var existingId = r.GetNullableValue<Guid>(2);
                results[idx] = r.GetBoolean(1)
                    ? new EnqueueRowResult(b.Ids[idx], true)
                    : new EnqueueRowResult(existingId, false);
            }
        }

        return results;
    }

    internal static void BindEnqueue(NpgsqlParameterCollection ps, EnqueueBatch b)
    {
        P.Add(ps, "ids", b.Ids);
        if (b.ArgsUtf8 is { } argsUtf8)
        {
            P.Add(ps, "args", argsUtf8, NpgsqlDbType.Array | NpgsqlDbType.Jsonb);
        }
        else
        {
            P.Add(ps, "args", b.ArgsJson, NpgsqlDbType.Array | NpgsqlDbType.Jsonb);
        }

        P.Add(ps, "run_at", b.RunAtUtc, NpgsqlDbType.Array | NpgsqlDbType.TimestampTz);
        P.Add(ps, "unique_keys", b.UniqueKeys, NpgsqlDbType.Array | NpgsqlDbType.Text);
        if (b.RecurringIds is { } recurringIds)
        {
            P.Add(ps, "scheduled_at", b.ScheduledAtUtc ?? new DateTime?[b.Ids.Length], NpgsqlDbType.Array | NpgsqlDbType.TimestampTz);
            P.Add(ps, "recurring_ids", recurringIds, NpgsqlDbType.Array | NpgsqlDbType.Text);
        }
        if (b.ParentIds is { } parents)
        {
            P.Add(ps, "parent_ids", parents, NpgsqlDbType.Array | NpgsqlDbType.Uuid);
            P.Add(ps, "continuations", b.Continuations!, NpgsqlDbType.Array | NpgsqlDbType.Smallint);
            P.Add(ps, "notify", b.Notify!);
            P.Add(ps, "batch_ids", b.BatchIds!, NpgsqlDbType.Array | NpgsqlDbType.Uuid);
            if (b.HeadersUtf8 is { } wfHeadersUtf8)
            {
                P.Add(ps, "headers", wfHeadersUtf8, NpgsqlDbType.Array | NpgsqlDbType.Jsonb);
            }
            else
            {
                P.Add(ps, "headers", b.HeadersJson ?? new string?[b.Ids.Length], NpgsqlDbType.Array | NpgsqlDbType.Jsonb);
            }
        }
        else if (b.HeadersUtf8 is { } headersUtf8)
        {
            P.Add(ps, "headers", headersUtf8, NpgsqlDbType.Array | NpgsqlDbType.Jsonb);
        }
        else if (b.HeadersJson is { } headers)
        {
            P.Add(ps, "headers", headers, NpgsqlDbType.Array | NpgsqlDbType.Jsonb);
        }
        P.Add(ps, "type", b.Type);
        P.Add(ps, "queue", b.Queue);
        P.Add(ps, "priority", b.Priority);
        P.Add(ps, "max_attempts", b.MaxAttempts);
        P.AddNullable(ps, "retry_delays", b.RetryDelaysSeconds, NpgsqlDbType.Array | NpgsqlDbType.Integer);
        P.AddNullable(ps, "trace_parent", b.TraceParent, NpgsqlDbType.Text);
        P.AddNullable(ps, "trace_state", b.TraceState, NpgsqlDbType.Text);
        P.AddNullable(ps, "baggage", b.Baggage, NpgsqlDbType.Text);
        P.AddValue(ps, "unique_cooldown", b.UniqueCooldown, NpgsqlDbType.Interval);
        P.Add(ps, "unique_cooldown_trigger", (short)b.UniqueCooldownTrigger, NpgsqlDbType.Smallint);
        if (b.ParentIds is not null)
        {
            P.AddValue(ps, "deadline_timeout", b.DeadlineTimeout, NpgsqlDbType.Interval);
        }

        P.Add(ps, "delay", b.Delay);
    }

    /// <summary>
    /// Enqueue statement for the scheduler tick's NpgsqlBatch transaction, without retries or a conflict lookup (Part 4 §5.2). Returns (id, created,
    /// existed). IDs are fresh, so !created means a unique_key conflict.
    /// </summary>
    internal NpgsqlBatchCommand CreateEnqueueCommand(EnqueueBatch batch)
    {
        batch.Validate();
        var cmd = new NpgsqlBatchCommand(EnqueueSqlFor(batch));
        BindEnqueue(cmd.Parameters, batch);
        return cmd;
    }
}
