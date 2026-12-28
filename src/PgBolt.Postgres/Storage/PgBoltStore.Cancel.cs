using System.Data;
using Npgsql;
using NpgsqlTypes;

namespace PgBolt.Postgres.Storage;

public sealed partial class PgBoltStore
{
    private const string CancelOneRttTemplate = """
        WITH q AS MATERIALIZED (
            SELECT job_id, lease_owner FROM {schema}.queue
            WHERE job_id = @id
            FOR UPDATE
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
            RETURNING t.job_id, t.attempt, t.notify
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

    private const string JobStateTemplate = "SELECT state FROM {schema}.jobs WHERE id = @id";

    private string CancelOneRttSql => field ??= Render(CancelOneRttTemplate);
    private string JobStateSql => field ??= Render(JobStateTemplate);

    public Task<CancelResult> CancelAsync(Guid jobId, string? reason, CancellationToken ct) =>
        RunAsync(async c =>
        {
            var sanitizedReason = TextSanitizer.SanitizeAndTruncate(reason);
            await using var conn = await _dataSource.OpenConnectionAsync(c);

            bool found;
            bool leased;
            short? jobState;
            long signals;
            await using (var cmd = CreateCommand(CancelOneRttSql, conn))
            {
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
}
