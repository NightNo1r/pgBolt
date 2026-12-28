using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Routing;

namespace PgBolt.Dashboard.Endpoints;

[Flags]
internal enum DashboardCapabilities : byte
{
    None = 0,
    Action = 1,
    QueueSettings = 2,
    Enqueue = 4,
    All = Action | QueueSettings | Enqueue,
}

internal enum DashboardCapability : byte
{
    View = 0,
    Action = 1,
    QueueSettings = 2,
    Enqueue = 3,
}

/// <summary>
/// Endpoint metadata marker storing local template segment count (for base path calculation), asset flag, required
/// POST capability, and policy evaluation mask.
/// </summary>
internal sealed record DashboardEndpoint(int LocalSegments, bool Asset = false, DashboardCapability Capability = DashboardCapability.View,
    DashboardCapabilities PolicyMask = DashboardCapabilities.All);

internal static class DashboardRoutes
{
    public static RouteHandlerBuilder Get(RouteGroupBuilder g, string pattern, Delegate handler, bool asset = false,
        DashboardCapabilities policyMask = DashboardCapabilities.All) =>
        g.MapGet(pattern, handler).WithMetadata(new DashboardEndpoint(Segments(pattern), asset, DashboardCapability.View, policyMask));

    public static RouteHandlerBuilder Post(RouteGroupBuilder g, string pattern, Delegate handler,
        DashboardCapability capability = DashboardCapability.Action)
    {
        var mask = capability switch
        {
            DashboardCapability.QueueSettings => DashboardCapabilities.QueueSettings,
            DashboardCapability.Enqueue => DashboardCapabilities.Enqueue,
            _ => DashboardCapabilities.Action,
        };
        return g.MapPost(pattern, handler).WithMetadata(new DashboardEndpoint(Segments(pattern), Asset: false, capability, mask));
    }

    /// <summary>Optional enum query parameter: returns null when empty, throws 400 on unknown value.</summary>
    public static T? OptionalEnum<T>(string? value, string what) where T : struct, Enum =>
        string.IsNullOrEmpty(value) ? null
        : ParseEnum<T>(value) ?? throw new DashboardBadRequestException($"unknown {what}: {value}");

    /// <summary>Case-insensitive enum name parser. Rejects numeric strings.</summary>
    public static T? ParseEnum<T>(string value) where T : struct, Enum =>
        Enum.TryParse<T>(value, ignoreCase: true, out var parsed) && !char.IsDigit(value[0]) && value[0] != '-'
        && Enum.IsDefined(parsed) ? parsed : null;

    /// <summary>Number of non-empty segments in a route template (e.g. "/jobs/{id:guid}/continuations" → 3).</summary>
    private static int Segments(string pattern) => pattern.Split('/', StringSplitOptions.RemoveEmptyEntries).Length;
}
