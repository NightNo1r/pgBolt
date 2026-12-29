using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using PgBolt.Dashboard.Components.Pages;
using PgBolt.Dashboard.Data;
using PgBolt.Dashboard.Views;

namespace PgBolt.Dashboard.Endpoints;

/// <summary>Persistent operator audit log viewer page.</summary>
internal static class AuditEndpoints
{
    internal const int PageSize = 50;

    public static void Map(RouteGroupBuilder g)
    {
        DashboardRoutes.Get(g, "/audit", async (string? actor, string? targetType, string? targetId, long? beforeId,
            HttpContext http, DashboardStore store) =>
        {
            actor = Clean(actor);
            targetType = Clean(targetType);
            targetId = Clean(targetId);
            var rows = await store.ListAuditLogsAsync(PageSize + 1, beforeId, actor, targetType, targetId, http.RequestAborted);
            long? nextBeforeId = null;
            if (rows.Count > PageSize)
            {
                var trimmed = rows.Take(PageSize).ToList();
                nextBeforeId = trimmed[^1].Id;
                rows = trimmed;
            }

            var context = DashboardContext.Of(http);
            return await DashboardView.PageAsync<AuditPage>(http, DashboardText.NavAudit(context.Language), new Dictionary<string, object?>
            {
                [nameof(AuditPage.Entries)] = rows,
                [nameof(AuditPage.NextBeforeId)] = nextBeforeId,
                [nameof(AuditPage.Actor)] = actor,
                [nameof(AuditPage.TargetType)] = targetType,
                [nameof(AuditPage.TargetId)] = targetId,
                [nameof(AuditPage.Context)] = context,
            });
        }, policyMask: DashboardCapabilities.None);
    }

    private static string? Clean(string? value) =>
        string.IsNullOrWhiteSpace(value) ? null : value.Trim();
}
