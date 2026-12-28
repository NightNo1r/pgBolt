using System.Collections;
using Microsoft.Extensions.Logging;

namespace PgBolt.Dashboard.Endpoints;

/// <summary>Structured audit logging for dashboard actions.</summary>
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
