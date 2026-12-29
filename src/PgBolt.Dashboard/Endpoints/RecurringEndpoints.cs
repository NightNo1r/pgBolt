using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using PgBolt.Dashboard.Components.Pages;
using PgBolt.Dashboard.Data;
using PgBolt.Dashboard.Views;

namespace PgBolt.Dashboard.Endpoints;

/// <summary>Recurring job list and detail card with run history (§6.1, §9).</summary>
internal static class RecurringEndpoints
{
    public static void Map(RouteGroupBuilder g)
    {
        DashboardRoutes.Get(g, "/recurring", async (string? q, string? after, HttpContext http, DashboardStore store) =>
        {
            q = string.IsNullOrWhiteSpace(q) ? null : q.Trim();
            var context = DashboardContext.Of(http);
            return await DashboardView.PageAsync<RecurringListPage>(http, DashboardText.NavRecurring(context.Language), new Dictionary<string, object?>
            {
                [nameof(RecurringListPage.Page)] = await store.ListRecurringAsync(after, http.RequestAborted, q),
                [nameof(RecurringListPage.Search)] = q,
                [nameof(RecurringListPage.Context)] = context,
            });
        }, policyMask: DashboardCapabilities.Action);
        DashboardRoutes.Get(g, "/recurring/item", async (string? id, string? after, HttpContext http, IRecurringJobManager manager,
            DashboardStore store) =>
        {
            if (string.IsNullOrEmpty(id))
            {
                throw new DashboardBadRequestException("id is required");
            }
            var recurring = await manager.GetAsync(id, http.RequestAborted)
                ?? throw new DashboardNotFoundException($"recurring job {id} not found");
            var context = DashboardContext.Of(http);
            return await DashboardView.PageAsync<RecurringPage>(http, DashboardText.TitleRecurring(context.Language), new Dictionary<string, object?>
            {
                [nameof(RecurringPage.Recurring)] = recurring,
                [nameof(RecurringPage.Runs)] = await store.ListRecurringRunsAsync(id, after, http.RequestAborted),
                [nameof(RecurringPage.Context)] = context,
            });
        }, policyMask: DashboardCapabilities.Action);
    }
}
