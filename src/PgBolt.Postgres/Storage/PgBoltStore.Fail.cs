using System.Data;
using NpgsqlTypes;

namespace PgBolt.Postgres.Storage;

public sealed partial class PgBoltStore
{
    private const string RetryTemplate = """
        WITH cd_pre AS MATERIALIZED (
            SELECT pg_advisory_xact_lock(hashtextextended('pgbolt:{schema}:cd:' || k.unique_key, 0))
            FROM (
                SELECT DISTINCT unique_key
                FROM {schema}.queue
                WHERE job_id = @id AND lease_id = @lease_id
                  AND unique_key IS NOT NULL AND unique_cooldown IS NOT NULL AND unique_cooldown > interval '0'
                  AND unique_cooldown_trigger = 1
                ORDER BY unique_key
            ) k
        ),
        cd_gate AS MATERIALIZED (
            SELECT count(*) AS locked FROM cd_pre
        ),
        l AS MATERIALIZED (
            SELECT q.job_id, q.cancel_requested FROM {schema}.queue q
            CROSS JOIN cd_gate
            WHERE q.job_id = @id AND q.lease_id = @lease_id
            FOR UPDATE OF q
        ),
        r AS (
            UPDATE {schema}.queue q
            SET lease_owner = NULL, lease_id = NULL, lease_until = NULL, leased_at = NULL,
                run_at = now() + @delay, ready = (@delay <= interval '0')
            FROM l WHERE q.job_id = l.job_id AND NOT l.cancel_requested
            RETURNING q.job_id, q.attempt
        ),
        c AS (
            DELETE FROM {schema}.queue q USING l
            WHERE q.job_id = l.job_id AND l.cancel_requested
            RETURNING q.job_id, q.attempt, q.leased_at, q.notify, q.unique_key, q.unique_cooldown, q.unique_cooldown_trigger
        ),
        cd AS (
            INSERT INTO {schema}.unique_cooldowns (unique_key, expires_at)
            SELECT unique_key, now() + unique_cooldown
            FROM c
            WHERE unique_key IS NOT NULL AND unique_cooldown IS NOT NULL AND unique_cooldown > interval '0'
              AND unique_cooldown_trigger = 1
            ON CONFLICT (unique_key) DO UPDATE SET expires_at = GREATEST({schema}.unique_cooldowns.expires_at, EXCLUDED.expires_at)
        ),
        cj AS (
            UPDATE {schema}.jobs j SET state = 4, attempt = c.attempt, started_at = c.leased_at,
                                       finished_at = now(), server_id = @server, notify = j.notify OR c.notify
            FROM c WHERE j.id = c.job_id AND j.id = @id
            RETURNING j.id, j.batch_id, c.notify
        ),
        s AS (
            INSERT INTO {schema}.completions (node_id, kind, batch_id)
            SELECT id, 4, batch_id FROM cj WHERE notify
            RETURNING 1
        ),
        ev AS (
            INSERT INTO {schema}.job_events (job_id, at, kind, server_id, attempt, message, exception)
            SELECT job_id, now(), @kind, @server, attempt, @message, @exception FROM r
            UNION ALL
            SELECT job_id, now(), @kind_cancelled, @server, attempt, @message, @exception FROM c
            RETURNING kind
        )
        SELECT kind, (SELECT count(*) FROM s) AS signals FROM ev
        """;

    private const string FinalFailTemplate = """
        WITH cd_pre AS MATERIALIZED (
            SELECT pg_advisory_xact_lock(hashtextextended('pgbolt:{schema}:cd:' || k.unique_key, 0))
            FROM (
                SELECT DISTINCT unique_key
                FROM {schema}.queue
                WHERE job_id = @id AND lease_id = @lease_id
                  AND unique_key IS NOT NULL AND unique_cooldown IS NOT NULL AND unique_cooldown > interval '0'
                  AND unique_cooldown_trigger = 1
                ORDER BY unique_key
            ) k
        ),
        cd_gate AS MATERIALIZED (
            SELECT count(*) AS locked FROM cd_pre
        ),
        d AS (
            DELETE FROM {schema}.queue q
            USING cd_gate
            WHERE q.job_id = @id AND q.lease_id = @lease_id
            RETURNING q.job_id, q.attempt, q.leased_at, q.cancel_requested, q.notify, q.unique_key, q.unique_cooldown, q.unique_cooldown_trigger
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
            SET state = CASE WHEN d.cancel_requested THEN 4 ELSE @state END,
                attempt = d.attempt, started_at = d.leased_at, finished_at = now(), server_id = @server,
                notify = jobs.notify OR d.notify
            FROM d WHERE jobs.id = d.job_id AND jobs.id = @id
            RETURNING jobs.id, jobs.batch_id, jobs.state, d.notify
        ),
        s AS (
            INSERT INTO {schema}.completions (node_id, kind, batch_id)
            SELECT id, state, batch_id FROM j WHERE notify
            RETURNING 1
        ),
        ev AS (
            INSERT INTO {schema}.job_events (job_id, at, kind, server_id, attempt, message, exception)
            SELECT job_id, now(), CASE WHEN cancel_requested THEN @kind_cancelled ELSE @kind END,
                   @server, attempt, @message, @exception
            FROM d
            RETURNING kind
        )
        SELECT kind, (SELECT count(*) FROM s) AS signals FROM ev
        """;

    internal string RetrySql => field ??= Render(RetryTemplate);
    internal string FinalFailSql => field ??= Render(FinalFailTemplate);

    /// <summary>Releases a leased job back to the queue for retry after <paramref name="delay"/>, unless cancellation was requested.</summary>
    /// <param name="jobId">Identifier of the job.</param>
    /// <param name="leaseId">Fencing lease identifier.</param>
    /// <param name="serverId">Identifier of the server holding the lease.</param>
    /// <param name="delay">Delay before the next attempt becomes ready.</param>
    /// <param name="kind">Event kind (<see cref="JobEventKind.Retry"/> or <see cref="JobEventKind.NoExecutor"/>).</param>
    /// <param name="message">Optional event message.</param>
    /// <param name="exception">Optional formatted exception details.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The retry outcome.</returns>
    public Task<FailOutcome> RetryAsync(Guid jobId, Guid leaseId, Guid serverId, TimeSpan delay, JobEventKind kind,
        string? message, string? exception, CancellationToken ct)
    {
        if (kind is not (JobEventKind.Retry or JobEventKind.NoExecutor))
        {
            throw new ArgumentOutOfRangeException(nameof(kind), kind, "Retry accepts Retry or NoExecutor.");
        }

        return FailStatementAsync(RetrySql, jobId, leaseId, serverId, kind, message, exception, delay, stateCode: null,
            FailOutcome.Retried, ct);
    }

    /// <summary>Finalizes a leased job as <c>Failed</c> (or <c>Cancelled</c> if cancellation was requested).</summary>
    /// <param name="jobId">Identifier of the job.</param>
    /// <param name="leaseId">Fencing lease identifier.</param>
    /// <param name="serverId">Identifier of the server holding the lease.</param>
    /// <param name="kind">Event kind (<see cref="JobEventKind.Failed"/> or <see cref="JobEventKind.NoExecutor"/>).</param>
    /// <param name="message">Optional event message.</param>
    /// <param name="exception">Optional formatted exception details.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The finalization outcome.</returns>
    public Task<FailOutcome> FailAsync(Guid jobId, Guid leaseId, Guid serverId, JobEventKind kind,
        string? message, string? exception, CancellationToken ct)
    {
        if (kind is not (JobEventKind.Failed or JobEventKind.NoExecutor))
        {
            throw new ArgumentOutOfRangeException(nameof(kind), kind, "Fail accepts Failed or NoExecutor.");
        }

        return FailStatementAsync(FinalFailSql, jobId, leaseId, serverId, kind, message, exception, delay: null, stateCode: 3,
            FailOutcome.Failed, ct);
    }

    /// <summary>Finalizes a leased job as <c>Cancelled</c>.</summary>
    /// <param name="jobId">Identifier of the job.</param>
    /// <param name="leaseId">Fencing lease identifier.</param>
    /// <param name="serverId">Identifier of the server holding the lease.</param>
    /// <param name="message">Optional cancellation message.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The finalization outcome.</returns>
    public Task<FailOutcome> ConfirmCancelAsync(Guid jobId, Guid leaseId, Guid serverId, string? message, CancellationToken ct) =>
        FailStatementAsync(FinalFailSql, jobId, leaseId, serverId, JobEventKind.Cancelled, message, null, delay: null,
            stateCode: 4, FailOutcome.Cancelled, ct);

    private Task<FailOutcome> FailStatementAsync(string sql, Guid jobId, Guid leaseId, Guid serverId, JobEventKind kind,
        string? message, string? exception, TimeSpan? delay, short? stateCode, FailOutcome normalOutcome,
        CancellationToken ct) =>
        QueryAndSignalAsync(
            sql,
            (JobId: jobId, LeaseId: leaseId, ServerId: serverId, Kind: kind, Message: message, Exception: exception,
                Delay: delay, StateCode: stateCode, NormalOutcome: normalOutcome),
            static (ps, s) =>
            {
                P.Add(ps, "id", s.JobId);
                P.Add(ps, "lease_id", s.LeaseId);
                P.Add(ps, "server", s.ServerId);
                P.Add(ps, "kind", (short)s.Kind);
                P.Add(ps, "kind_cancelled", (short)JobEventKind.Cancelled);
                P.AddNullable(ps, "message", s.Message, NpgsqlDbType.Text);
                P.AddNullable(ps, "exception", s.Exception, NpgsqlDbType.Text);
                if (s.Delay is { } d)
                {
                    P.Add(ps, "delay", d);
                }

                if (s.StateCode is { } st)
                {
                    P.Add(ps, "state", st);
                }
            },
            static async (r, s, c) =>
            {
                if (!await r.ReadAsync(c))
                {
                    return (FailOutcome.LeaseLost, 0L);
                }

                var outcome = r.GetInt16(0) == (short)JobEventKind.Cancelled && s.Kind != JobEventKind.Cancelled
                    ? FailOutcome.Cancelled
                    : s.NormalOutcome;
                return (outcome, r.GetInt64(1));
            },
            ct,
            CommandBehavior.SingleRow,
            applyLockTimeout: true);
}
