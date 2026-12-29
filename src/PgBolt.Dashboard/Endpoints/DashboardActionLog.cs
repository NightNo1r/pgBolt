using System.Collections;
using System.Diagnostics;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using PgBolt.Postgres.Storage;

namespace PgBolt.Dashboard.Endpoints;

/// <summary>Structured audit logging and best-effort persistence for dashboard actions.</summary>
internal static partial class DashboardActionLog
{
    private static readonly EventId ActionEventId = new(7100, nameof(DashboardActionPerformed));

    [LoggerMessage(EventId = 7100, EventName = nameof(DashboardActionPerformed), Level = LogLevel.Information,
        Message = "PgBolt dashboard: {User} {Action} {Target}: {Result}.")]
    internal static partial void DashboardActionPerformed(ILogger logger, string user, string action, string target, string result);

    /// <summary>
    /// Emits EventId 7100 with structured ClientIp, TraceId, and Details fields while preserving the canonical message text.
    /// </summary>
    internal static void LogPerformed(ILogger logger, string user, string action, string target, string result,
        string clientIp, string traceId, string? details)
    {
        if (!logger.IsEnabled(LogLevel.Information))
            return;
        var state = new ActionLogState(user, action, target, result, clientIp, traceId, details);
        logger.Log(LogLevel.Information, ActionEventId, state, exception: null, ActionLogState.Format);
    }

    /// <summary>
    /// Persists an operator action into <c>audit_log</c> on a best-effort basis without ever failing the caller's action.
    /// </summary>
    internal static async Task WriteAuditAsync(
        HttpContext http,
        string action,
        string targetType,
        string? targetId,
        string? details,
        CancellationToken ct)
    {
        var store = http.RequestServices.GetService<PgBoltStore>();
        if (store is null)
        {
            return;
        }
        try
        {
            var actor = ActionEndpoints.ResolveOperator(http);
            var clientIp = http.Connection.RemoteIpAddress?.ToString() ?? "unknown";
            var traceId = Activity.Current?.TraceId.ToString() ?? http.TraceIdentifier;
            await store.WriteAuditLogAsync(actor, action, targetType, targetId, clientIp, traceId, details, ct);
        }
        catch
        {
            // Best-effort audit persistence must never break the completed operator mutation.
        }
    }

    private readonly struct ActionLogState(string user, string action, string target, string result,
        string clientIp, string traceId, string? details) : IReadOnlyList<KeyValuePair<string, object?>>
    {
        private const string OriginalFormat = "PgBolt dashboard: {User} {Action} {Target}: {Result}.";

        public int Count => details is null ? 7 : 8;

        public KeyValuePair<string, object?> this[int index] => index switch
        {
            0 => new("User", user),
            1 => new("Action", action),
            2 => new("Target", target),
            3 => new("Result", result),
            4 => new("ClientIp", clientIp),
            5 => new("TraceId", traceId),
            6 when details is not null => new("Details", details),
            _ => new("{OriginalFormat}", OriginalFormat),
        };

        public IEnumerator<KeyValuePair<string, object?>> GetEnumerator()
        {
            for (var i = 0; i < Count; i++)
                yield return this[i];
        }

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

        public static string Format(ActionLogState state, Exception? _) => state.ToString();

        public override string ToString() => $"PgBolt dashboard: {user} {action} {target}: {result}.";
    }
}
