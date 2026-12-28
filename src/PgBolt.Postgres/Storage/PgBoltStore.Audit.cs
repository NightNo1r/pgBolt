using Npgsql;
using NpgsqlTypes;

namespace PgBolt.Postgres.Storage;

/// <summary>Persisted audit trail entry for administrative and operational actions.</summary>
/// <param name="Id">Monotonic audit entry identifier.</param>
/// <param name="At">UTC timestamp when the action was recorded.</param>
/// <param name="Actor">Identity of the user or service performing the action.</param>
/// <param name="Action">Action name (for example, <c>queue.pause</c> or <c>job.requeue</c>).</param>
/// <param name="TargetType">Kind of target entity (for example, <c>queue</c>, <c>job</c>, or <c>batch</c>).</param>
/// <param name="TargetId">Optional identifier of the target entity.</param>
/// <param name="ClientIp">Optional originating client IP address.</param>
/// <param name="TraceId">Optional W3C trace identifier for correlation.</param>
/// <param name="Details">Optional human-readable details or structured summary.</param>
public sealed record AuditLogRow(
    long Id,
    DateTimeOffset At,
    string Actor,
    string Action,
    string TargetType,
    string? TargetId,
    string? ClientIp,
    string? TraceId,
    string? Details);

public sealed partial class PgBoltStore
{
    private const string InsertAuditLogTemplate = """
        INSERT INTO {schema}.audit_log (actor, action, target_type, target_id, client_ip, trace_id, details)
        VALUES (@actor, @action, @target_type, @target_id, @client_ip, @trace_id, @details)
        RETURNING id
        """;

    private const string ListAuditLogsTemplate = """
        SELECT id, at, actor, action, target_type, target_id, client_ip, trace_id, details
        FROM {schema}.audit_log
        WHERE (@before_id::bigint IS NULL OR id < @before_id)
          AND (@actor::text IS NULL OR actor = @actor)
          AND (@target_type::text IS NULL OR target_type = @target_type)
          AND (@target_id::text IS NULL OR target_id = @target_id)
        ORDER BY id DESC
        LIMIT @lim
        """;

    private string InsertAuditLogSql => field ??= Render(InsertAuditLogTemplate);
    private string ListAuditLogsSql => field ??= Render(ListAuditLogsTemplate);

    /// <summary>Appends an entry to the <c>audit_log</c> table and returns its generated identifier.</summary>
    /// <param name="actor">Identity of the user or service performing the action.</param>
    /// <param name="action">Action name.</param>
    /// <param name="targetType">Kind of target entity.</param>
    /// <param name="targetId">Optional identifier of the target entity.</param>
    /// <param name="clientIp">Optional originating client IP address.</param>
    /// <param name="traceId">Optional W3C trace identifier.</param>
    /// <param name="details">Optional details text.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The generated audit log entry ID.</returns>
    public Task<long> WriteAuditLogAsync(
        string actor,
        string action,
        string targetType,
        string? targetId = null,
        string? clientIp = null,
        string? traceId = null,
        string? details = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(actor);
        ArgumentException.ThrowIfNullOrWhiteSpace(action);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetType);

        return QuerySingleAsync(
            InsertAuditLogSql,
            (Actor: actor, Action: action, TargetType: targetType, TargetId: targetId,
                ClientIp: clientIp, TraceId: traceId, Details: details),
            static (ps, s) =>
            {
                P.Add(ps, "actor", TextSanitizer.SanitizeAndTruncate(s.Actor, 512)!);
                P.Add(ps, "action", TextSanitizer.SanitizeAndTruncate(s.Action, 128)!);
                P.Add(ps, "target_type", TextSanitizer.SanitizeAndTruncate(s.TargetType, 128)!);
                P.AddNullable(ps, "target_id", TextSanitizer.SanitizeAndTruncate(s.TargetId, 256), NpgsqlDbType.Text);
                P.AddNullable(ps, "client_ip", TextSanitizer.SanitizeAndTruncate(s.ClientIp, 128), NpgsqlDbType.Text);
                P.AddNullable(ps, "trace_id", TextSanitizer.SanitizeAndTruncate(s.TraceId, 128), NpgsqlDbType.Text);
                P.AddNullable(ps, "details", TextSanitizer.SanitizeAndTruncate(s.Details, 4096), NpgsqlDbType.Text);
            },
            static async (r, _, c) =>
            {
                await r.ReadAsync(c);
                return r.GetInt64(0);
            },
            ct,
            rollbackSafeOnly: true);
    }

    /// <summary>Returns audit log entries ordered newest first with optional filtering and keyset pagination.</summary>
    /// <param name="limit">Maximum number of entries to return (clamped to 1..1000).</param>
    /// <param name="beforeId">Exclusive keyset cursor returning entries with <c>id &lt; beforeId</c>.</param>
    /// <param name="actor">Optional actor filter.</param>
    /// <param name="targetType">Optional target type filter.</param>
    /// <param name="targetId">Optional target identifier filter.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>Matching audit log entries in descending ID order.</returns>
    public Task<IReadOnlyList<AuditLogRow>> ListAuditLogsAsync(
        int limit = 100,
        long? beforeId = null,
        string? actor = null,
        string? targetType = null,
        string? targetId = null,
        CancellationToken ct = default)
    {
        var clamped = Math.Clamp(limit, 1, 1000);
        return QueryAsync(
            ListAuditLogsSql,
            (Limit: clamped, BeforeId: beforeId, Actor: actor, TargetType: targetType, TargetId: targetId),
            static (ps, s) =>
            {
                P.AddValue(ps, "before_id", s.BeforeId, NpgsqlDbType.Bigint);
                P.AddNullable(ps, "actor", s.Actor, NpgsqlDbType.Text);
                P.AddNullable(ps, "target_type", s.TargetType, NpgsqlDbType.Text);
                P.AddNullable(ps, "target_id", s.TargetId, NpgsqlDbType.Text);
                P.Add(ps, "lim", s.Limit);
            },
            static (r, s, c) => r.ReadListAsync(static r => new AuditLogRow(
                r.GetInt64(0),
                r.GetFieldValue<DateTimeOffset>(1),
                r.GetString(2),
                r.GetString(3),
                r.GetString(4),
                r.GetNullable<string>(5),
                r.GetNullable<string>(6),
                r.GetNullable<string>(7),
                r.GetNullable<string>(8)), c, s.Limit),
            ct);
    }
}
