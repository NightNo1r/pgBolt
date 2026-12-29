using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using PgBolt.Dashboard.Components.Pages;
using PgBolt.Dashboard.Components.Parts;
using PgBolt.Dashboard.Data;
using PgBolt.Dashboard.Views;

namespace PgBolt.Dashboard.Endpoints;

/// <summary>Overview (hourly polling and daily fragment), queues, servers, and job types (§6.1, §9).</summary>
internal static class OverviewEndpoints
{
    public static void Map(RouteGroupBuilder g)
    {
        DashboardRoutes.Get(g, "/", async (HttpContext http, DashboardStore store) =>
        {
            var context = DashboardContext.Of(http);
            return await DashboardView.PageAsync<OverviewPage>(http, DashboardText.NavOverview(context.Language), new Dictionary<string, object?>
            {
                [nameof(OverviewPage.Data)] = await store.GetOverviewAsync(http.RequestAborted),
                [nameof(OverviewPage.Context)] = context,
            });
        }, policyMask: DashboardCapabilities.None);
        DashboardRoutes.Get(g, "/overview/hour", async (HttpContext http, DashboardStore store) =>
        {
            var context = DashboardContext.Of(http);
            return await DashboardView.PageAsync<HourPanel>(http, DashboardText.NavOverview(context.Language), new Dictionary<string, object?>
            {
                [nameof(HourPanel.Data)] = await store.GetOverviewAsync(http.RequestAborted),
                [nameof(HourPanel.Context)] = context,
            }, partial: true);
        }, policyMask: DashboardCapabilities.None);
        DashboardRoutes.Get(g, "/overview/day", async (HttpContext http, DashboardStore store) =>
        {
            var context = DashboardContext.Of(http);
            return await DashboardView.PageAsync<DayPanel>(http, DashboardText.NavOverview(context.Language), new Dictionary<string, object?>
            {
                [nameof(DayPanel.Points)] = await store.GetThroughputDayAsync(http.RequestAborted),
                [nameof(DayPanel.Context)] = context,
            }, partial: true);
        }, policyMask: DashboardCapabilities.None);
        DashboardRoutes.Get(g, "/queues", async (HttpContext http, DashboardStore store, IQueueSettingsManager settings) =>
        {
            var context = DashboardContext.Of(http);
            return await DashboardView.PageAsync<QueuesPage>(http, DashboardText.NavQueues(context.Language), new Dictionary<string, object?>
            {
                [nameof(QueuesPage.Queues)] = await QueueLinesAsync(store, settings, null, http.RequestAborted),
                [nameof(QueuesPage.Context)] = context,
            });
        }, policyMask: DashboardCapabilities.QueueSettings);
        DashboardRoutes.Get(g, "/queues/rows", async (HttpContext http, DashboardStore store, IQueueSettingsManager settings) =>
        {
            var context = DashboardContext.Of(http);
            return await DashboardView.PageAsync<QueueRows>(http, DashboardText.NavQueues(context.Language), new Dictionary<string, object?>
            {
                [nameof(QueueRows.Queues)] = await QueueLinesAsync(store, settings, null, http.RequestAborted),
                [nameof(QueueRows.Context)] = context,
            }, partial: true);
        }, policyMask: DashboardCapabilities.QueueSettings);
        DashboardRoutes.Get(g, "/servers", async (HttpContext http, DashboardStore store) =>
        {
            var context = DashboardContext.Of(http);
            return await DashboardView.PageAsync<ServersPage>(http, DashboardText.NavServers(context.Language), new Dictionary<string, object?>
            {
                [nameof(ServersPage.Data)] = await store.GetServersAsync(http.RequestAborted),
                [nameof(ServersPage.Context)] = context,
            });
        }, policyMask: DashboardCapabilities.None);
        DashboardRoutes.Get(g, "/types", async (string? q, HttpContext http, DashboardStore store) =>
        {
            var context = DashboardContext.Of(http);
            q = string.IsNullOrWhiteSpace(q) ? null : q.Trim();
            var types = await store.ListJobTypesAsync(http.RequestAborted);
            if (q is not null)
            {
                types = [.. types.Where(t => t.Name.Contains(q, StringComparison.OrdinalIgnoreCase)
                    || t.DefaultQueue.Contains(q, StringComparison.OrdinalIgnoreCase))];
            }
            return await DashboardView.PageAsync<JobTypesPage>(http, DashboardText.NavTypes(context.Language), new Dictionary<string, object?>
            {
                [nameof(JobTypesPage.Types)] = types,
                [nameof(JobTypesPage.Search)] = q,
                [nameof(JobTypesPage.Context)] = context,
            });
        }, policyMask: DashboardCapabilities.Enqueue);
    }

    /// <summary>
    /// Builds queue table rows combining stats snapshots, effective settings, and live leased job counts for queues with settings.
    /// </summary>
    internal static async Task<IReadOnlyList<QueueLine>> QueueLinesAsync(DashboardStore store, IQueueSettingsManager settings,
        string? queue, CancellationToken ct)
    {
        var stats = await store.ListQueuesAsync(ct, queue);
        if (stats.Count == 0)
            return [];
        var byQueue = queue is null
            ? (await settings.ListAsync(ct)).ToDictionary(s => s.Queue, StringComparer.Ordinal)
            : await settings.GetAsync(queue, ct) is { } one ? new Dictionary<string, QueueSettings> { [queue] = one } : [];
        var withSettings = stats.Select(s => s.Name).Where(byQueue.ContainsKey).ToArray();
        var leased = withSettings.Length == 0
            ? new Dictionary<string, int>()
            : await store.CountLeasedAsync(withSettings, ct);
        return [.. stats.Select(s => byQueue.TryGetValue(s.Name, out var x)
            ? new QueueLine(s, x, leased.GetValueOrDefault(s.Name))
            : new QueueLine(s, null, null))];
    }
}
