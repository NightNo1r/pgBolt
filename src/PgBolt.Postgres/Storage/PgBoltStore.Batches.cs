using System.Data;
using Npgsql;

namespace PgBolt.Postgres.Storage;

/// <summary>
/// Cancels a batch (Part 5 §6.5). CancelBatchAsync uses one statement. CancelMembers processes signals individually in short transactions with a
/// 1-second lock_timeout. Stage 0 cancels member jobs using jobs_batch and set-based core §5.7 semantics. Stage 1 processes nested batches. Each
/// portion rereads its node's cancel_requested flag. If requeue cleared it (§6.6), the portion changes nothing and the signal is removed.
/// </summary>
public sealed partial class PgBoltStore
{
    private const string CancelBatchTemplate = """
        WITH b AS MATERIALIZED (
            SELECT id, state, cancel_requested FROM {schema}.batches WHERE id = @id FOR NO KEY UPDATE
        ),
        u AS (
            UPDATE {schema}.batches t
            SET cancel_requested = true,
                cancel_reason = COALESCE(@reason, t.cancel_reason)
            FROM b
            WHERE t.id = b.id AND b.state IN (0, 1, 5) AND NOT b.cancel_requested
            RETURNING t.id
        ),
        s AS (INSERT INTO {schema}.completions (node_id, kind) SELECT id, 6 FROM u RETURNING 1)
        SELECT b.state, EXISTS (SELECT 1 FROM s) AS signalled FROM b
        """;

    private const string CancelExpiredBatchesTemplate = """
        WITH expired AS MATERIALIZED (
            SELECT id FROM {schema}.batches
            WHERE deadline_at IS NOT NULL AND state <> 2 AND deadline_at <= now()
              AND state IN (0, 1, 5) AND NOT cancel_requested
            ORDER BY deadline_at, id
            LIMIT @lim
            FOR NO KEY UPDATE SKIP LOCKED
        ),
        u AS (
            UPDATE {schema}.batches b
            SET cancel_requested = true,
                cancel_reason = COALESCE(b.cancel_reason, 'workflow timeout')
            FROM expired
            WHERE b.id = expired.id
            RETURNING b.id
        ),
        s AS (
            INSERT INTO {schema}.completions (node_id, kind)
            SELECT id, 6 FROM u
            RETURNING 1
        )
        SELECT count(*)::int AS cancelled, (SELECT count(*) FROM s) AS signals FROM u
        """;

    private const string GetBatchTemplate = """
        SELECT id, parent_batch_id, parent_id, condition, state, total,
               greatest(0, succeeded), greatest(0, failed), greatest(0, cancelled), cancel_requested, created_at, finished_at
        FROM {schema}.batches WHERE id = @id
        """;

    private const string CancelCaptureTemplate = $$"""
        SELECT id, node_id, stage, cursor FROM {schema}.completions
        WHERE {{CancelReadyPredicate}}
        ORDER BY id
        LIMIT 1
        FOR UPDATE SKIP LOCKED
        """;

    /// <summary>
    /// Stage 0 (§6.5) finds members via jobs_batch without locking jobs, then locks their queue rows with ORDER BY job_id FOR UPDATE without SKIP
    /// LOCKED.
    /// </summary>
    private const string CancelJobsTemplate = """
        WITH b AS (
            SELECT cancel_requested, cancel_reason FROM {schema}.batches WHERE id = @node
        ),
        m AS MATERIALIZED (
            SELECT id FROM {schema}.jobs
            WHERE batch_id = @node AND batch_id IS NOT NULL AND id > @cursor AND (SELECT cancel_requested FROM b)
            ORDER BY id
            LIMIT @lim
        ),
        l AS MATERIALIZED (
            SELECT q.job_id, q.lease_owner FROM {schema}.queue q
            WHERE q.job_id IN (SELECT id FROM m)
            ORDER BY q.job_id
            FOR UPDATE
        ),
        mark AS (
            UPDATE {schema}.queue q
            SET cancel_requested = true,
                cancel_reason = COALESCE((SELECT cancel_reason FROM b), q.cancel_reason)
            FROM l WHERE q.job_id = l.job_id AND l.lease_owner IS NOT NULL
        ),
        x AS (
            DELETE FROM {schema}.queue q USING l
            WHERE q.job_id = l.job_id AND l.lease_owner IS NULL
            RETURNING q.job_id, q.attempt, q.notify
        ),
        xj AS (
            UPDATE {schema}.jobs j SET state = 4, attempt = x.attempt, finished_at = now(), notify = j.notify OR x.notify
            FROM x WHERE j.id = x.job_id
            RETURNING j.id, j.batch_id, x.notify
        ),
        xe AS (
            INSERT INTO {schema}.job_events (job_id, at, kind, attempt, message)
            SELECT job_id, now(), @kind_cancelled, attempt,
                   COALESCE((SELECT cancel_reason FROM b), 'batch ' || @node || ' cancelled')
            FROM x
        ),
        xs AS (
            INSERT INTO {schema}.completions (node_id, kind, batch_id)
            SELECT id, 4, batch_id FROM xj WHERE notify
        )
        SELECT COALESCE((SELECT cancel_requested FROM b), false) AS requested,
               (SELECT count(*) FROM m)::int AS taken,
               (SELECT id FROM m ORDER BY id DESC LIMIT 1) AS last_id
        """;

    /// <summary>
    /// Stage 1 (§6.5) visits nested batches (batches_nested) in ID order. Active or Awaiting batches without a flag get cancel_requested and their
    /// own CancelMembers signal. A nested batch must be open both in the statement snapshot (c.open, which also reads the node flag b) and in the
    /// latest version under FOR NO KEY UPDATE (lk). A batch reactivated by a requeue committed after the snapshot counts as already visited: it was
    /// terminal in the snapshot and fails c.open (§6.5, §6.6). Requeue clears the node flag only on a terminal node. The upward traversal stops at a
    /// nonterminal node with cancel_requested, preserving that flag (§6.6, step 2). The enclosing flag therefore still cancels waiting branch
    /// members (§6.4 T2.3). Closed batches in the snapshot are left unlocked. The cursor and portion size include all nested batches (c).
    /// </summary>
    private const string CancelNestedTemplate = """
        WITH b AS (
            SELECT cancel_requested, cancel_reason FROM {schema}.batches WHERE id = @node
        ),
        c AS MATERIALIZED (
            SELECT id, state IN (0, 1, 5) AND NOT cancel_requested AS open FROM {schema}.batches
            WHERE parent_batch_id = @node AND parent_batch_id IS NOT NULL AND id > @cursor AND (SELECT cancel_requested FROM b)
            ORDER BY id
            LIMIT @lim
        ),
        lk AS MATERIALIZED (
            SELECT t.id, t.state, t.cancel_requested FROM {schema}.batches t
            WHERE t.id IN (SELECT id FROM c WHERE open)
            ORDER BY t.id
            FOR NO KEY UPDATE
        ),
        u AS (
            UPDATE {schema}.batches t
            SET cancel_requested = true,
                cancel_reason = COALESCE((SELECT cancel_reason FROM b), t.cancel_reason)
            FROM lk WHERE t.id = lk.id AND lk.state IN (0, 1, 5) AND NOT lk.cancel_requested
            RETURNING t.id
        ),
        s AS (
            INSERT INTO {schema}.completions (node_id, kind) SELECT id, 6 FROM u
        )
        SELECT COALESCE((SELECT cancel_requested FROM b), false) AS requested,
               (SELECT count(*) FROM c)::int AS taken,
               (SELECT id FROM c ORDER BY id DESC LIMIT 1) AS last_id
        """;

    private const string CancelAdvanceTemplate =
        "UPDATE {schema}.completions SET stage = @stage, cursor = @cursor, retry_after = NULL WHERE id = @id";

    private const string CancelDoneTemplate = "DELETE FROM {schema}.completions WHERE id = @id";

    private const string CancelDeferTemplate = "UPDATE {schema}.completions SET retry_after = now() + @delay WHERE id = @id";

    private string CancelBatchSql => field ??= Render(CancelBatchTemplate);
    private string CancelExpiredBatchesSql => field ??= Render(CancelExpiredBatchesTemplate);
    private string GetBatchSql => field ??= Render(GetBatchTemplate);
    private string CancelCaptureSql => field ??= Render(CancelCaptureTemplate);
    private string CancelJobsSql => field ??= Render(CancelJobsTemplate);
    private string CancelNestedSql => field ??= Render(CancelNestedTemplate);
    private string CancelAdvanceSql => field ??= Render(CancelAdvanceTemplate);
    private string CancelDoneSql => field ??= Render(CancelDoneTemplate);
    private string CancelDeferSql => field ??= Render(CancelDeferTemplate);

    private const string ListBatchJobsTemplate = $$"""
        SELECT {{JobInfoBaseColumns}},
               {{JobInfoQueueColumns}}
        FROM {schema}.jobs j LEFT JOIN {schema}.queue q ON q.job_id = j.id
        WHERE j.batch_id = @batch_id AND j.batch_id IS NOT NULL
          AND (@after_id::uuid IS NULL OR j.id > @after_id)
          AND (
              @state::smallint IS NULL
              OR (@state = 0 AND j.state = 0 AND q.job_id IS NOT NULL AND q.ready AND q.lease_owner IS NULL AND q.await_condition IS NULL)
              OR (@state = 1 AND j.state = 0 AND q.job_id IS NOT NULL AND NOT q.ready AND q.lease_owner IS NULL AND q.await_condition IS NULL)
              OR (@state = 2 AND j.state = 0 AND q.lease_owner IS NOT NULL)
              OR (@state = 3 AND j.state = 2)
              OR (@state = 4 AND j.state = 3)
              OR (@state = 5 AND j.state = 4)
              OR (@state = 6 AND j.state = 0 AND q.await_condition IS NOT NULL)
          )
        ORDER BY j.id
        LIMIT @lim
        """;

    private const string CreateOpenBatchTemplate = """
        INSERT INTO {schema}.batches (id, parent_batch_id, state, total, created_at, deadline_at)
        VALUES (@id, NULL, 5, 0, now(),
                CASE WHEN @timeout::interval IS NOT NULL THEN now() + @timeout::interval ELSE NULL END)
        ON CONFLICT (id) DO NOTHING
        """;

    private const string CreateNestedOpenBatchTemplate = """
        WITH ins AS (
            INSERT INTO {schema}.batches (id, parent_batch_id, state, total, created_at, deadline_at)
            VALUES (@id, @parent_batch_id, 5, 0, now(),
                    CASE WHEN @timeout::interval IS NOT NULL THEN now() + @timeout::interval ELSE NULL END)
            ON CONFLICT (id) DO NOTHING
            RETURNING id
        )
        UPDATE {schema}.batches
        SET total = total + 1
        WHERE id = @parent_batch_id AND EXISTS (SELECT 1 FROM ins)
        """;

    private const string SealBatchTemplate = """
        WITH b AS MATERIALIZED (
            SELECT id, parent_batch_id, total, succeeded, failed, cancelled, cancel_requested
            FROM {schema}.batches
            WHERE id = @id AND state = 5
            FOR NO KEY UPDATE
        ),
        n AS (
            SELECT id, parent_batch_id,
                   CASE
                       WHEN total = 0 AND cancel_requested THEN 4::smallint
                       WHEN total = 0 THEN 2::smallint
                       WHEN succeeded + failed + cancelled = total THEN
                           CASE WHEN cancelled > 0 THEN 4::smallint WHEN failed > 0 THEN 3::smallint ELSE 2::smallint END
                       ELSE 0::smallint
                   END AS new_state
            FROM b
        ),
        u AS (
            UPDATE {schema}.batches t
            SET state = n.new_state,
                finished_at = CASE WHEN n.new_state IN (2, 3, 4) THEN now() ELSE NULL END
            FROM n
            WHERE t.id = n.id
            RETURNING t.id, n.new_state, n.parent_batch_id
        ),
        s AS (
            INSERT INTO {schema}.completions (node_id, kind, batch_id)
            SELECT id, new_state, parent_batch_id FROM u WHERE new_state IN (2, 3, 4)
            RETURNING 1
        )
        SELECT EXISTS (SELECT 1 FROM u) AS sealed, (SELECT count(*) FROM s) AS signals
        """;

    private const string LockBatchForAddTemplate = """
        SELECT state, cancel_requested FROM {schema}.batches WHERE id = @batch_id FOR NO KEY UPDATE
        """;

    private const string IncrementBatchTotalTemplate = """
        UPDATE {schema}.batches SET total = total + @inserted WHERE id = @batch_id
        """;

    private string ListBatchJobsSql => field ??= Render(ListBatchJobsTemplate);
    private string CreateOpenBatchSql => field ??= Render(CreateOpenBatchTemplate);
    private string CreateNestedOpenBatchSql => field ??= Render(CreateNestedOpenBatchTemplate);
    private string SealBatchSql => field ??= Render(SealBatchTemplate);
    private string LockBatchForAddSql => field ??= Render(LockBatchForAddTemplate);
    private string IncrementBatchTotalSql => field ??= Render(IncrementBatchTotalTemplate);

    /// <summary>
    /// Returns NotFound for a missing batch, AlreadyFinished for a terminal batch, and CancellationRequested otherwise. A repeated request sends no
    /// new signal (§6.5).
    /// </summary>
    internal Task<BatchCancelResult> CancelBatchAsync(Guid batchId, CancellationToken ct) =>
        CancelBatchAsync(batchId, reason: null, ct);

    internal Task<BatchCancelResult> CancelBatchAsync(Guid batchId, string? reason, CancellationToken ct)
    {
        var sanitized = TextSanitizer.SanitizeAndTruncate(reason);
        return QueryAndSignalAsync<BatchCancelResult>(CancelBatchSql, ps =>
        {
            P.Add(ps, "id", batchId);
            P.AddNullable(ps, "reason", sanitized, NpgsqlTypes.NpgsqlDbType.Text);
        }, async (r, c) =>
        {
            if (!await r.ReadAsync(c))
            {
                return (BatchCancelResult.NotFound, 0L);
            }

            var state = r.GetInt16(0);
            var result = state is 2 or 3 or 4 ? BatchCancelResult.AlreadyFinished : BatchCancelResult.CancellationRequested;
            return (result, r.GetBoolean(1) ? 1L : 0L);   // сигнал — после завершения statement'а (коммит на Sync)
        }, ct);
    }

    /// <summary>Marks open batches whose deadline_at has passed for cancellation with reason 'workflow timeout'.</summary>
    internal Task<int> CancelExpiredBatchesAsync(int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        return QueryAndSignalAsync(
            CancelExpiredBatchesSql,
            limit,
            static (ps, lim) => P.Add(ps, "lim", lim),
            static async (r, _, c) =>
            {
                await r.ReadAsync(c);
                return (r.GetInt32(0), r.GetInt64(1));
            },
            ct,
            CommandBehavior.SingleRow);
    }

    internal Task<IReadOnlyList<JobInfo>> ListBatchJobsAsync(Guid batchId, int limit, Guid? afterId, CancellationToken ct) =>
        ListBatchJobsAsync(batchId, state: null, limit, afterId, ct);

    internal Task<IReadOnlyList<JobInfo>> ListBatchJobsAsync(Guid batchId, JobState? state, int limit, Guid? afterId, CancellationToken ct)
    {
        var clamped = Math.Clamp(limit, 1, 1000);
        short? stateFilter = state switch
        {
            null => null,
            JobState.Enqueued => 0,
            JobState.Scheduled => 1,
            JobState.Processing => 2,
            JobState.Succeeded => 3,
            JobState.Failed => 4,
            JobState.Cancelled => 5,
            JobState.Awaiting => 6,
            _ => throw new ArgumentOutOfRangeException(nameof(state), state, "Unknown job state."),
        };

        return QueryAsync(
            ListBatchJobsSql,
            (BatchId: batchId, State: stateFilter, Limit: clamped, AfterId: afterId),
            static (ps, s) =>
            {
                P.Add(ps, "batch_id", s.BatchId);
                P.AddValue(ps, "after_id", s.AfterId, NpgsqlTypes.NpgsqlDbType.Uuid);
                P.AddValue(ps, "state", s.State, NpgsqlTypes.NpgsqlDbType.Smallint);
                P.Add(ps, "lim", s.Limit);
            },
            static (r, s, c) => r.ReadListAsync(ReadJobInfoWithQueue, c, s.Limit),
            ct);
    }

    internal Task<Guid> CreateOpenBatchAsync(TimeSpan? timeout, Guid? parentBatchId, CancellationToken ct) =>
        CreateOpenBatchAsync(Guid.CreateVersion7(), timeout, parentBatchId, ct);

    internal async Task<Guid> CreateOpenBatchAsync(Guid id, TimeSpan? timeout, Guid? parentBatchId, CancellationToken ct)
    {
        if (timeout is { } t && t <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), t, "Batch timeout must be positive.");
        }

        if (parentBatchId is not { } parentId)
        {
            await NonQueryAsync(
                CreateOpenBatchSql,
                (Id: id, Timeout: timeout),
                static (ps, s) =>
                {
                    P.Add(ps, "id", s.Id);
                    P.AddValue(ps, "timeout", s.Timeout, NpgsqlTypes.NpgsqlDbType.Interval);
                },
                ct);
            return id;
        }

        await RunAsync(async c =>
        {
            await using var conn = await _dataSource.OpenConnectionAsync(c);
            await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, c);

            short parentState;
            bool cancelRequested;
            await using (var lockCmd = CreateCommand(LockBatchForAddSql, conn, tx))
            {
                P.Add(lockCmd.Parameters, "batch_id", parentId);
                await using var r = await lockCmd.ExecuteReaderAsync(CommandBehavior.SingleRow, c);
                if (!await r.ReadAsync(c))
                {
                    throw new ParentNotFoundException(parentId);
                }

                parentState = r.GetInt16(0);
                cancelRequested = r.GetBoolean(1);
            }

            if (cancelRequested)
            {
                throw new InvalidOperationException(
                    $"Cannot create nested batch under batch '{parentId}' because cancellation has been requested.");
            }

            if (parentState is not (0 or 1 or 5))
            {
                throw new InvalidOperationException(
                    $"Cannot create nested batch under batch '{parentId}' in state {(BatchState)parentState}.");
            }

            await using (var insertCmd = CreateCommand(CreateNestedOpenBatchSql, conn, tx))
            {
                P.Add(insertCmd.Parameters, "id", id);
                P.Add(insertCmd.Parameters, "parent_batch_id", parentId);
                P.AddValue(insertCmd.Parameters, "timeout", timeout, NpgsqlTypes.NpgsqlDbType.Interval);
                await PrepareAsync(insertCmd, c);
                await insertCmd.ExecuteNonQueryAsync(c);
            }

            await tx.CommitAsync(c);
            return id;
        }, ct);

        return id;
    }

    internal Task<bool> SealBatchAsync(Guid batchId, CancellationToken ct) =>
        QueryAndSignalAsync(
            SealBatchSql,
            batchId,
            static (ps, id) => P.Add(ps, "id", id),
            static async (r, _, c) =>
            {
                await r.ReadAsync(c);
                return (r.GetBoolean(0), r.GetInt64(1));
            },
            ct,
            CommandBehavior.SingleRow,
            applyLockTimeout: true);

    internal Task<(IReadOnlyList<EnqueueRowResult> Rows, bool Activated)> AddManyToBatchAsync(
        Guid batchId,
        string type,
        string queue,
        short priority,
        int maxAttempts,
        int[]? retryDelaysSeconds,
        string? traceParent,
        string? traceState,
        string? baggage,
        byte[]?[]? headersUtf8,
        TimeSpan delay,
        Guid[] jobIds,
        byte[][] argsUtf8,
        DateTime?[] runAtUtc,
        NpgsqlTransaction? transaction,
        CancellationToken ct)
    {
        if (transaction is not null)
        {
            var conn = transaction.Connection ?? throw new InvalidOperationException("The transaction is already completed.");
            return AddManyToBatchCoreAsync(conn, transaction, batchId, type, queue, priority, maxAttempts,
                retryDelaysSeconds, traceParent, traceState, baggage, headersUtf8, delay, jobIds, argsUtf8, runAtUtc, ct);
        }

        return RunAsync(async c =>
        {
            await using var conn = await _dataSource.OpenConnectionAsync(c);
            await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, c);
            var res = await AddManyToBatchCoreAsync(conn, tx, batchId, type, queue, priority, maxAttempts,
                retryDelaysSeconds, traceParent, traceState, baggage, headersUtf8, delay, jobIds, argsUtf8, runAtUtc, c);
            await tx.CommitAsync(c);
            return res;
        }, ct);
    }

    private async Task<short> LockOpenBatchAsync(NpgsqlConnection conn, NpgsqlTransaction tx, Guid batchId, CancellationToken ct)
    {
        await using var check = CreateCommand(LockBatchForAddSql, conn, tx);
        P.Add(check.Parameters, "batch_id", batchId);
        await using var r = await check.ExecuteReaderAsync(CommandBehavior.SingleRow, ct);
        if (!await r.ReadAsync(ct))
        {
            throw new InvalidOperationException($"Batch '{batchId}' does not exist.");
        }

        var state = r.GetInt16(0);
        var cancelReq = r.GetBoolean(1);
        if (cancelReq)
        {
            throw new InvalidOperationException(
                $"Cannot add jobs to batch '{batchId}' because cancellation has been requested.");
        }

        if (state is not (0 or 1 or 5))
        {
            throw new InvalidOperationException(
                $"Cannot add jobs to batch '{batchId}' in state {(BatchState)state}.");
        }

        return state;
    }

    private async Task IncrementBatchTotalAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, Guid batchId, int inserted, CancellationToken ct)
    {
        if (inserted <= 0)
        {
            return;
        }

        await using var cmd = CreateCommand(IncrementBatchTotalSql, conn, tx);
        P.Add(cmd.Parameters, "batch_id", batchId);
        P.Add(cmd.Parameters, "inserted", inserted);
        await PrepareAsync(cmd, ct);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private async Task<(IReadOnlyList<EnqueueRowResult> Rows, bool Activated)> AddManyToBatchCoreAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid batchId,
        string type,
        string queue,
        short priority,
        int maxAttempts,
        int[]? retryDelaysSeconds,
        string? traceParent,
        string? traceState,
        string? baggage,
        byte[]?[]? headersUtf8,
        TimeSpan delay,
        Guid[] jobIds,
        byte[][] argsUtf8,
        DateTime?[] runAtUtc,
        CancellationToken ct)
    {
        var batchState = await LockOpenBatchAsync(conn, tx, batchId, ct);

        var count = jobIds.Length;
        var awaiting = batchState == WorkflowCodes.BatchAwaiting;
        var parentIds = new Guid?[count];
        var continuations = new short?[count];
        var notify = new bool[count];
        var batchIds = new Guid?[count];
        Array.Fill(notify, true);
        Array.Fill(batchIds, batchId);
        if (awaiting)
        {
            Array.Fill(parentIds, batchId);
            Array.Fill(continuations, WorkflowCodes.Activation);
        }

        var batch = new EnqueueBatch(type, queue, priority, maxAttempts, retryDelaysSeconds, traceParent, delay,
            jobIds, [], runAtUtc, new string?[count])
        {
            ArgsUtf8 = argsUtf8,
            ParentIds = parentIds,
            Continuations = continuations,
            Notify = notify,
            BatchIds = batchIds,
            TraceState = traceState,
            Baggage = baggage,
            HeadersUtf8 = headersUtf8,
        };

        var results = new EnqueueRowResult[count];
        var insertedCount = 0;
        await using (var cmd = CreateCommand(EnqueueSqlFor(batch), conn, tx))
        {
            BindEnqueue(cmd.Parameters, batch);
            await PrepareAsync(cmd, ct);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var idx = (int)reader.GetInt64(3) - 1;
                var created = reader.GetBoolean(1);
                var existed = reader.GetBoolean(2);
                results[idx] = new EnqueueRowResult(jobIds[idx], created || existed);
                if (created)
                {
                    insertedCount++;
                }
            }
        }

        await IncrementBatchTotalAsync(conn, tx, batchId, insertedCount, ct);
        return (results, !awaiting && insertedCount > 0);
    }

    internal Task<(EnqueueRowResult Row, bool Activated)> AddToBatchAsync(
        Guid batchId,
        Guid jobId,
        string type,
        string queue,
        short priority,
        int maxAttempts,
        int[]? retryDelaysSeconds,
        string? traceParent,
        string? traceState,
        string? baggage,
        string? headersJson,
        TimeSpan delay,
        string argsJson,
        DateTime? runAtUtc,
        NpgsqlTransaction? transaction,
        CancellationToken ct)
    {
        if (transaction is not null)
        {
            var conn = transaction.Connection ?? throw new InvalidOperationException("The transaction is already completed.");
            return AddToBatchCoreAsync(conn, transaction, batchId, jobId, type, queue, priority, maxAttempts,
                retryDelaysSeconds, traceParent, traceState, baggage, headersJson, delay, argsJson, runAtUtc, ct);
        }

        return RunAsync(async c =>
        {
            await using var conn = await _dataSource.OpenConnectionAsync(c);
            await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, c);
            var res = await AddToBatchCoreAsync(conn, tx, batchId, jobId, type, queue, priority, maxAttempts,
                retryDelaysSeconds, traceParent, traceState, baggage, headersJson, delay, argsJson, runAtUtc, c);
            await tx.CommitAsync(c);
            return res;
        }, ct);
    }

    private async Task<(EnqueueRowResult Row, bool Activated)> AddToBatchCoreAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid batchId,
        Guid jobId,
        string type,
        string queue,
        short priority,
        int maxAttempts,
        int[]? retryDelaysSeconds,
        string? traceParent,
        string? traceState,
        string? baggage,
        string? headersJson,
        TimeSpan delay,
        string argsJson,
        DateTime? runAtUtc,
        CancellationToken ct)
    {
        var batchState = await LockOpenBatchAsync(conn, tx, batchId, ct);

        var awaiting = batchState == WorkflowCodes.BatchAwaiting;
        var batch = new EnqueueBatch(type, queue, priority, maxAttempts, retryDelaysSeconds, traceParent, delay,
            [jobId], [argsJson], [runAtUtc], [null])
        {
            ParentIds = [awaiting ? batchId : null],
            Continuations = [awaiting ? WorkflowCodes.Activation : null],
            Notify = [true],
            BatchIds = [batchId],
            TraceState = traceState,
            Baggage = baggage,
            HeadersJson = headersJson is null ? null : [headersJson],
        };

        bool created;
        bool existed;
        await using (var cmd = CreateCommand(EnqueueSqlFor(batch), conn, tx))
        {
            BindEnqueue(cmd.Parameters, batch);
            await PrepareAsync(cmd, ct);
            await using var reader = await cmd.ExecuteReaderAsync(CommandBehavior.SingleRow, ct);
            await reader.ReadAsync(ct);
            created = reader.GetBoolean(1);
            existed = reader.GetBoolean(2);
        }

        if (created)
        {
            await IncrementBatchTotalAsync(conn, tx, batchId, 1, ct);
        }

        return (new EnqueueRowResult(jobId, created || existed), !awaiting && created);
    }

    /// <summary>
    /// Counters have a floor of zero. They can temporarily undercount after a member is requeued and before its previous signal is processed (§10,
    /// §6.6).
    /// </summary>
    internal Task<BatchInfo?> GetBatchAsync(Guid batchId, CancellationToken ct) =>
        QueryAsync<BatchInfo?>(GetBatchSql, ps => P.Add(ps, "id", batchId), async (r, c) =>
        {
            if (!await r.ReadAsync(c))
                return null;
            var parent = r.GetNullableValue<Guid>(2);
            var condition = r.GetNullableValue<short>(3);
            return new BatchInfo(new BatchId(r.GetGuid(0)), (BatchState)r.GetInt16(4), r.GetInt32(5), r.GetInt32(6), r.GetInt32(7),
                r.GetInt32(8), r.GetNullableValue<Guid>(1) is { } outer ? new BatchId(outer) : null,
                WorkflowCodes.ParentJob(condition, parent), WorkflowCodes.ParentBatch(condition, parent), WorkflowCodes.Condition(condition),
                r.GetBoolean(9), r.GetFieldValue<DateTimeOffset>(10), r.GetNullableValue<DateTimeOffset>(11));
        }, ct);

    private enum PortionKind { Empty, Done, LockTimeout }

    private readonly record struct CancelPortion(PortionKind Kind, long SignalId, int Rows);

    private readonly record struct CancelStage(bool Requested, int Taken, Guid? Last);

    /// <summary>
    /// Processes ready signals in consecutive transactions until rowBudget or maxTransactions is reached (§6.5). On lock_timeout, rolls back the
    /// portion, sets retry_after for its signal separately, and continues.
    /// </summary>
    internal async Task<CancelMembersResult> CancelMembersAsync(int portion, int rowBudget, int maxTransactions, TimeSpan retryDelay,
        CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(portion);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(rowBudget);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxTransactions);
        int portions = 0, rows = 0, timedOut = 0;
        for (var transactions = 0; transactions < maxTransactions && rows < rowBudget; transactions++)
        {
            var lim = Math.Min(portion, rowBudget - rows);
            var step = await RunAsync(c => CancelMembersOnceAsync(lim, c), ct);
            if (step.Kind == PortionKind.Empty)
                break;
            if (step.Kind == PortionKind.LockTimeout)
            {
                timedOut++;
                await NonQueryAsync(CancelDeferSql, ps =>
                {
                    P.Add(ps, "id", step.SignalId);
                    P.Add(ps, "delay", retryDelay);
                }, ct);
                continue;
            }
            portions++;
            rows += step.Rows;
        }
        return new CancelMembersResult(portions, rows, timedOut);
    }

    private async Task<CancelPortion> CancelMembersOnceAsync(int lim, CancellationToken ct)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        // SET LOCAL и захват — одним NpgsqlBatch (BEGIN уходит с ним же): statement'ы выполняются по порядку, lock_timeout
        // действует на захват и statement'ы порции.
        (long Id, Guid Node, short Stage, Guid? Cursor)? captured = null;
        await using (var capture = CreateBatch(conn, tx))
        {
            capture.BatchCommands.Add(new NpgsqlBatchCommand("SET LOCAL lock_timeout = '1s'"));
            capture.BatchCommands.Add(new NpgsqlBatchCommand(CancelCaptureSql));
            if (_prepare)
            {
                await capture.PrepareAsync(ct);
            }

            await using var r = await capture.ExecuteReaderAsync(ct);
            if (await r.ReadAsync(ct))
            {
                captured = (r.GetInt64(0), r.GetGuid(1), r.GetInt16(2), r.GetNullableValue<Guid>(3));
            }
        }
        if (captured is not { } signal)
        {
            await tx.CommitAsync(ct);
            return new CancelPortion(PortionKind.Empty, 0, 0);
        }

        try
        {
            var (stage, cursor) = (signal.Stage, signal.Cursor);
            var rows = 0;
            var done = false;
            if (stage == 0)
            {
                var jobs = await CancelStageAsync(conn, tx, CancelJobsSql, signal.Node, cursor, lim, jobsStage: true, ct);
                rows += jobs.Taken;
                if (!jobs.Requested)
                    done = true;                       // флаг сброшен requeue'ом или строки нет: устаревший сигнал
                else if (jobs.Taken == lim)
                    cursor = jobs.Last;                // порция исчерпана
                else
                    (stage, cursor) = ((short)1, null);
            }
            if (!done && stage == 1 && rows < lim)
            {
                var left = lim - rows;
                var nested = await CancelStageAsync(conn, tx, CancelNestedSql, signal.Node, cursor, left, jobsStage: false, ct);
                rows += nested.Taken;
                if (!nested.Requested || nested.Taken < left)
                    done = true;
                else
                    cursor = nested.Last;
            }

            await using (var finish = CreateCommand(done ? CancelDoneSql : CancelAdvanceSql, conn, tx))
            {
                P.Add(finish.Parameters, "id", signal.Id);
                if (!done)
                {
                    P.Add(finish.Parameters, "stage", stage);
                    P.AddValue(finish.Parameters, "cursor", cursor, NpgsqlTypes.NpgsqlDbType.Uuid);
                }
                await PrepareAsync(finish, ct);
                await finish.ExecuteNonQueryAsync(ct);
            }
            await tx.CommitAsync(ct);
            return new CancelPortion(PortionKind.Done, signal.Id, rows);
        }
        catch (PostgresException e) when (e.SqlState == PostgresErrorCodes.LockNotAvailable)
        {
            return new CancelPortion(PortionKind.LockTimeout, signal.Id, 0);   // dispose транзакции — откат порции
        }
    }

    private async Task<CancelStage> CancelStageAsync(NpgsqlConnection conn, NpgsqlTransaction tx, string sql, Guid node, Guid? cursor,
        int lim, bool jobsStage, CancellationToken ct)
    {
        await using var cmd = CreateCommand(sql, conn, tx);
        P.Add(cmd.Parameters, "node", node);
        P.Add(cmd.Parameters, "cursor", cursor ?? Guid.Empty);
        P.Add(cmd.Parameters, "lim", lim);
        if (jobsStage)
            P.Add(cmd.Parameters, "kind_cancelled", (short)JobEventKind.Cancelled);
        await PrepareAsync(cmd, ct);
        await using var r = await cmd.ExecuteReaderAsync(CommandBehavior.SingleRow, ct);
        await r.ReadAsync(ct);
        return new CancelStage(r.GetBoolean(0), r.GetInt32(1), r.GetNullableValue<Guid>(2));
    }
}
