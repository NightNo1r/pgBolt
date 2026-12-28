using System.Data;
using Npgsql;
using NpgsqlTypes;

namespace PgBolt.Postgres.Storage;

public sealed partial class PgBoltStore
{
    private const string CancelOneRttTemplate = """
        WITH cd_pre AS MATERIALIZED (
            SELECT pg_advisory_xact_lock(hashtextextended('pgbolt:{schema}:cd:' || k.unique_key, 0))
            FROM (
                SELECT DISTINCT unique_key
                FROM {schema}.queue
                WHERE job_id = @id
                  AND unique_key IS NOT NULL AND unique_cooldown IS NOT NULL AND unique_cooldown > interval '0'
                  AND unique_cooldown_trigger = 1
                ORDER BY unique_key
            ) k
        ),
        cd_gate AS MATERIALIZED (
            SELECT count(*) AS locked FROM cd_pre
        ),
        q AS MATERIALIZED (
            SELECT t.job_id, t.lease_owner FROM {schema}.queue t
            CROSS JOIN cd_gate
            WHERE t.job_id = @id
            FOR UPDATE OF t
        ),
        mark AS (
            UPDATE {schema}.queue t
            SET cancel_requested = true,
                cancel_reason = COALESCE(@reason, t.cancel_reason)
            FROM q
            WHERE t.job_id = q.job_id AND q.lease_owner IS NOT NULL
        ),
        d AS (
            DELETE FROM {schema}.queue t
            USING q
            WHERE t.job_id = q.job_id AND q.lease_owner IS NULL
            RETURNING t.job_id, t.attempt, t.notify, t.unique_key, t.unique_cooldown, t.unique_cooldown_trigger
        ),
        cd AS (
            INSERT INTO {schema}.unique_cooldowns (unique_key, expires_at)
            SELECT unique_key, now() + unique_cooldown
            FROM d
            WHERE unique_key IS NOT NULL AND unique_cooldown IS NOT NULL AND unique_cooldown > interval '0'
              AND unique_cooldown_trigger = 1
            ON CONFLICT (unique_key) DO UPDATE SET expires_at = GREATEST({schema}.unique_cooldowns.expires_at, EXCLUDED.expires_at)
        ),
        j AS (
            UPDATE {schema}.jobs
            SET state = 4, attempt = d.attempt, finished_at = now(), notify = jobs.notify OR d.notify
            FROM d
            WHERE jobs.id = d.job_id AND jobs.id = @id
            RETURNING jobs.id, jobs.batch_id, d.notify
        ),
        s AS (
            INSERT INTO {schema}.completions (node_id, kind, batch_id)
            SELECT id, 4, batch_id FROM j WHERE notify
            RETURNING 1
        ),
        ev AS (
            INSERT INTO {schema}.job_events (job_id, at, kind, attempt, message)
            SELECT job_id, now(), @kind_cancelled, attempt, @reason FROM d
        )
        SELECT EXISTS (SELECT 1 FROM q) AS found,
               (SELECT lease_owner FROM q) IS NOT NULL AS leased,
               (SELECT state FROM {schema}.jobs WHERE id = @id) AS job_state,
               (SELECT count(*) FROM s) AS signals
        """;

    private const string CancelExpiredJobsTemplate = """
        WITH cd_pre AS MATERIALIZED (
            SELECT pg_advisory_xact_lock(hashtextextended('pgbolt:{schema}:cd:' || k.unique_key, 0))
            FROM (
                SELECT DISTINCT unique_key
                FROM {schema}.queue
                WHERE deadline_at IS NOT NULL AND deadline_at <= now() AND NOT cancel_requested
                  AND unique_key IS NOT NULL AND unique_cooldown IS NOT NULL AND unique_cooldown > interval '0'
                  AND unique_cooldown_trigger = 1
                ORDER BY unique_key
            ) k
        ),
        cd_gate AS MATERIALIZED (
            SELECT count(*) AS locked FROM cd_pre
        ),
        q AS MATERIALIZED (
            SELECT t.job_id, t.lease_owner FROM {schema}.queue t
            CROSS JOIN cd_gate
            WHERE t.deadline_at IS NOT NULL AND t.deadline_at <= now() AND NOT t.cancel_requested
            ORDER BY t.deadline_at, t.job_id
            LIMIT @lim
            FOR UPDATE OF t SKIP LOCKED
        ),
        mark AS (
            UPDATE {schema}.queue t
            SET cancel_requested = true,
                cancel_reason = COALESCE(t.cancel_reason, 'workflow timeout')
            FROM q
            WHERE t.job_id = q.job_id AND q.lease_owner IS NOT NULL
        ),
        d AS (
            DELETE FROM {schema}.queue t
            USING q
            WHERE t.job_id = q.job_id AND q.lease_owner IS NULL
            RETURNING t.job_id, t.attempt, t.notify, t.unique_key, t.unique_cooldown, t.unique_cooldown_trigger
        ),
        cd AS (
            INSERT INTO {schema}.unique_cooldowns (unique_key, expires_at)
            SELECT unique_key, now() + unique_cooldown
            FROM d
            WHERE unique_key IS NOT NULL AND unique_cooldown IS NOT NULL AND unique_cooldown > interval '0'
              AND unique_cooldown_trigger = 1
            ON CONFLICT (unique_key) DO UPDATE SET expires_at = GREATEST({schema}.unique_cooldowns.expires_at, EXCLUDED.expires_at)
        ),
        j AS (
            UPDATE {schema}.jobs
            SET state = 4, attempt = d.attempt, finished_at = now(), notify = jobs.notify OR d.notify
            FROM d
            WHERE jobs.id = d.job_id
            RETURNING jobs.id, jobs.batch_id, d.notify
        ),
        s AS (
            INSERT INTO {schema}.completions (node_id, kind, batch_id)
            SELECT id, 4, batch_id FROM j WHERE notify
            RETURNING 1
        ),
        ev AS (
            INSERT INTO {schema}.job_events (job_id, at, kind, attempt, message)
            SELECT job_id, now(), @kind_cancelled, attempt, 'workflow timeout' FROM d
        )
        SELECT (SELECT count(*) FROM q)::int AS cancelled, (SELECT count(*) FROM s) AS signals
        """;

    private const string DeleteJobTemplate = "DELETE FROM {schema}.jobs WHERE id = @id AND state IN (2, 3, 4)";

    private const string RescheduleTemplate = """
        UPDATE {schema}.queue
        SET run_at = COALESCE(@run_at::timestamptz, now() + @delay),
            ready = COALESCE(@run_at::timestamptz, now() + @delay) <= now()
        WHERE job_id = @id AND lease_owner IS NULL AND NOT ready AND await_condition IS NULL
        RETURNING queue, ready
        """;

    private const string JobStateTemplate = "SELECT state FROM {schema}.jobs WHERE id = @id";

    private string CancelOneRttSql => field ??= Render(CancelOneRttTemplate);
    private string CancelExpiredJobsSql => field ??= Render(CancelExpiredJobsTemplate);
    private string DeleteJobSql => field ??= Render(DeleteJobTemplate);
    private string RescheduleSql => field ??= Render(RescheduleTemplate);
    private string JobStateSql => field ??= Render(JobStateTemplate);

    /// <summary>Cancels a queued job immediately or flags a running job for cancellation.</summary>
    /// <param name="jobId">Identifier of the job to cancel.</param>
    /// <param name="reason">Optional cancellation reason.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The outcome of the cancellation request.</returns>
    public Task<CancelResult> CancelAsync(Guid jobId, string? reason, CancellationToken ct) =>
        RunAsync(async c =>
        {
            var sanitizedReason = TextSanitizer.SanitizeAndTruncate(reason);
            await using var conn = await _dataSource.OpenConnectionAsync(c);

            bool found;
            bool leased;
            short? jobState;
            long signals;
            if (HasSessionTimeouts)
            {
                await using var batch = CreateBatch(conn);
                AddLockTimeoutCommand(batch);
                var cmd = new NpgsqlBatchCommand(CancelOneRttSql);
                P.Add(cmd.Parameters, "id", jobId);
                P.Add(cmd.Parameters, "kind_cancelled", (short)JobEventKind.Cancelled);
                P.AddNullable(cmd.Parameters, "reason", sanitizedReason, NpgsqlDbType.Text);
                batch.BatchCommands.Add(cmd);
                await PrepareAsync(batch, c);
                await using var r = await batch.ExecuteReaderAsync(c);
                await r.NextResultAsync(c);
                await r.ReadAsync(c);
                found = r.GetBoolean(0);
                leased = r.GetBoolean(1);
                jobState = r.GetNullableValue<short>(2);
                signals = r.GetInt64(3);
            }
            else
            {
                await using var cmd = CreateCommand(CancelOneRttSql, conn);
                P.Add(cmd.Parameters, "id", jobId);
                P.Add(cmd.Parameters, "kind_cancelled", (short)JobEventKind.Cancelled);
                P.AddNullable(cmd.Parameters, "reason", sanitizedReason, NpgsqlDbType.Text);
                await PrepareAsync(cmd, c);
                await using var r = await cmd.ExecuteReaderAsync(CommandBehavior.SingleRow, c);
                await r.ReadAsync(c);
                found = r.GetBoolean(0);
                leased = r.GetBoolean(1);
                jobState = r.GetNullableValue<short>(2);
                signals = r.GetInt64(3);
            }

            if (found)
            {
                SignalCompletions(signals);
                return leased ? CancelResult.CancellationRequested : CancelResult.Cancelled;
            }

            // If a concurrent Ack/Fail committed while q waited on FOR UPDATE, the statement snapshot
            // still sees state = 0. Re-read jobs.state on a fresh snapshot only in that rare race.
            if (jobState == 0)
            {
                await using var stateCmd = CreateCommand(JobStateSql, conn);
                P.Add(stateCmd.Parameters, "id", jobId);
                await PrepareAsync(stateCmd, c);
                jobState = await stateCmd.ExecuteScalarAsync(c) as short?;
            }

            return jobState is 2 or 3 or 4 ? CancelResult.AlreadyFinished : CancelResult.NotFound;
        }, ct);

    /// <summary>Cancels or marks cancellation on queued jobs whose <c>deadline_at</c> has elapsed using the <c>queue_deadline</c> index.</summary>
    internal Task<int> CancelExpiredJobsAsync(int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        return QueryAndSignalAsync(
            CancelExpiredJobsSql,
            limit,
            static (ps, lim) =>
            {
                P.Add(ps, "lim", lim);
                P.Add(ps, "kind_cancelled", (short)JobEventKind.Cancelled);
            },
            static async (r, _, c) =>
            {
                await r.ReadAsync(c);
                return (r.GetInt32(0), r.GetInt64(1));
            },
            ct,
            CommandBehavior.SingleRow,
            applyLockTimeout: true);
    }

    /// <summary>Deletes a terminal (<c>Succeeded</c>, <c>Failed</c>, or <c>Cancelled</c>) job row.</summary>
    internal async Task<bool> DeleteJobAsync(Guid jobId, CancellationToken ct) =>
        await NonQueryAsync(DeleteJobSql, jobId, static (ps, id) => P.Add(ps, "id", id), ct) > 0;

    /// <summary>Updates <c>run_at</c> and <c>ready</c> on a scheduled job. Returns the queue name and readiness when updated.</summary>
    internal Task<(string Queue, bool Ready)?> RescheduleAsync(Guid jobId, DateTime? runAtUtc, TimeSpan delay, CancellationToken ct)
    {
        if (runAtUtc is { Kind: not DateTimeKind.Utc })
        {
            throw new ArgumentException("runAtUtc must have DateTimeKind.Utc.", nameof(runAtUtc));
        }

        if (delay < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(delay), delay, "Delay must be non-negative.");
        }

        return QuerySingleAsync(
            RescheduleSql,
            (JobId: jobId, RunAt: runAtUtc, Delay: delay),
            static (ps, s) =>
            {
                P.Add(ps, "id", s.JobId);
                P.AddValue(ps, "run_at", s.RunAt, NpgsqlDbType.TimestampTz);
                P.Add(ps, "delay", s.Delay);
            },
            static async (r, _, c) => await r.ReadAsync(c) ? ((string, bool)?)(r.GetString(0), r.GetBoolean(1)) : null,
            ct,
            applyLockTimeout: true);
    }
}
