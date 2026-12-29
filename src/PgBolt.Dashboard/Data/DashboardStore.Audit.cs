using NpgsqlTypes;
using PgBolt.Postgres.Storage;

namespace PgBolt.Dashboard.Data;

internal sealed partial class DashboardStore
{
    private const string AuditLogsTemplate = """
        SELECT id, at, actor, action, target_type, target_id, client_ip, trace_id, details
        FROM {schema}.audit_log
        WHERE (@before_id::bigint IS NULL OR id < @before_id)
          AND (@actor::text IS NULL OR actor = @actor)
          AND (@target_type::text IS NULL OR target_type = @target_type)
          AND (@target_id::text IS NULL OR target_id = @target_id)
        ORDER BY id DESC
        LIMIT @lim
        """;

    private string AuditLogsSql => field ??= Render(AuditLogsTemplate);

    public Task<IReadOnlyList<AuditLogRow>> ListAuditLogsAsync(
        int limit,
        long? beforeId,
        string? actor,
        string? targetType,
        string? targetId,
        CancellationToken ct)
    {
        var clamped = Math.Clamp(limit, 1, 1000);
        return ReadAsync<IReadOnlyList<AuditLogRow>>(
            AuditLogsSql,
            ps =>
            {
                P.AddValue(ps, "before_id", beforeId, NpgsqlDbType.Bigint);
                P.AddNullable(ps, "actor", actor, NpgsqlDbType.Text);
                P.AddNullable(ps, "target_type", targetType, NpgsqlDbType.Text);
                P.AddNullable(ps, "target_id", targetId, NpgsqlDbType.Text);
                P.Add(ps, "lim", clamped);
            },
            static async (r, c) => await r.ReadAllAsync(static r => new AuditLogRow(
                r.GetInt64(0),
                r.GetFieldValue<DateTimeOffset>(1),
                r.GetString(2),
                r.GetString(3),
                r.GetString(4),
                r.GetNullable<string>(5),
                r.GetNullable<string>(6),
                r.GetNullable<string>(7),
                r.GetNullable<string>(8)), c),
            ct);
    }

    private const string FailedByBatchTemplate = """
        SELECT j.id, j.type, j.queue, j.priority, j.attempt, j.max_attempts, j.created_at, NULL::timestamptz,
               j.started_at, j.server_id, j.finished_at, false, NULL::smallint, NULL::text
        FROM {schema}.jobs j
        WHERE j.batch_id = @batch_id
          AND j.state = 3
          AND (@queue::text IS NULL OR j.queue = @queue)
          AND (@type::text IS NULL OR j.type = @type)
          AND (@after_id::uuid IS NULL OR j.id < @after_id)
        ORDER BY j.id DESC
        LIMIT @lim
        """;

    private string FailedByBatchSql => field ??= Render(FailedByBatchTemplate);

    public Task<IReadOnlyList<PgBolt.Dashboard.Views.JobListRow>> ListFailedByBatchAsync(
        Guid batchId,
        string? queue,
        string? type,
        int limit,
        string? after,
        CancellationToken ct)
    {
        var key = Cursor.Decode(after, CursorShape.Id);
        return ReadAsync<IReadOnlyList<PgBolt.Dashboard.Views.JobListRow>>(
            FailedByBatchSql,
            ps =>
            {
                P.Add(ps, "batch_id", batchId);
                P.AddNullable(ps, "queue", queue, NpgsqlDbType.Text);
                P.AddNullable(ps, "type", type, NpgsqlDbType.Text);
                P.AddValue(ps, "after_id", key?.Id, NpgsqlDbType.Uuid);
                P.Add(ps, "lim", limit);
            },
            static async (r, c) => await r.ReadAllAsync(ReadJobListRow, c),
            ct);
    }
}
