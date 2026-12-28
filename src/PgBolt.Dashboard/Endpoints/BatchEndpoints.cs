using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using PgBolt.Dashboard.Components.Pages;
using PgBolt.Dashboard.Data;
using PgBolt.Dashboard.Views;

namespace PgBolt.Dashboard.Endpoints;

/// <summary>Batch list, batch detail card, and fragment endpoints for members, nested batches, and continuations (§6.1, §6.2, §9).</summary>
internal static class BatchEndpoints
{
    public static void Map(RouteGroupBuilder g)
    {
        DashboardRoutes.Get(g, "/batches", async (string? state, string? after, HttpContext http, DashboardStore store) =>
        {
            var filter = DashboardRoutes.OptionalEnum<BatchState>(state, "batch state");
            var context = DashboardContext.Of(http);
            return await DashboardView.PageAsync<BatchesPage>(http, DashboardText.NavBatches(context.Language), new Dictionary<string, object?>
            {
                [nameof(BatchesPage.State)] = filter,
                [nameof(BatchesPage.Page)] = await store.ListBatchesAsync(filter, after, http.RequestAborted),
                [nameof(BatchesPage.Context)] = context,
            });
        }, policyMask: DashboardCapabilities.None);
        DashboardRoutes.Get(g, "/batches/{id:guid}", async (Guid id, HttpContext http, IJobClient client) =>
        {
            var context = DashboardContext.Of(http);
            return await DashboardView.PageAsync<BatchPage>(http, DashboardText.TitleBatch(context.Language), new Dictionary<string, object?>
            {
                [nameof(BatchPage.Batch)] = await GetBatchAsync(client, id, http.RequestAborted),
                [nameof(BatchPage.Context)] = context,
            });
        }, policyMask: DashboardCapabilities.Action);
        DashboardRoutes.Get(g, "/batches/{id:guid}/jobs", async (Guid id, string? after, HttpContext http, DashboardStore store) =>
        {
            var page = await store.GetBatchJobsFragmentAsync(id, after, http.RequestAborted)
                ?? throw new DashboardNotFoundException($"batch {id} not found");
            return await JobEndpoints.FragmentAsync(http, $"batches/{id}/jobs", page);
        }, policyMask: DashboardCapabilities.None);
        DashboardRoutes.Get(g, "/batches/{id:guid}/nested", async (Guid id, string? after, HttpContext http, DashboardStore store) =>
        {
            var page = await store.GetBatchNestedFragmentAsync(id, after, http.RequestAborted)
                ?? throw new DashboardNotFoundException($"batch {id} not found");
            return await JobEndpoints.FragmentAsync(http, $"batches/{id}/nested", page);
        }, policyMask: DashboardCapabilities.None);
        DashboardRoutes.Get(g, "/batches/{id:guid}/continuations", async (Guid id, string? after, HttpContext http, DashboardStore store) =>
        {
            var page = await store.GetBatchContinuationsFragmentAsync(id, after, http.RequestAborted)
                ?? throw new DashboardNotFoundException($"batch {id} not found");
            return await JobEndpoints.FragmentAsync(http, $"batches/{id}/continuations", page);
        }, policyMask: DashboardCapabilities.None);
        DashboardRoutes.Get(g, "/batches/{id:guid}/batch-continuations", async (Guid id, string? after, HttpContext http,
            DashboardStore store) =>
        {
            var page = await store.GetBatchBatchContinuationsFragmentAsync(id, after, http.RequestAborted)
                ?? throw new DashboardNotFoundException($"batch {id} not found");
            return await JobEndpoints.FragmentAsync(http, $"batches/{id}/batch-continuations", page);
        }, policyMask: DashboardCapabilities.None);
    }

    internal static async Task<BatchInfo> GetBatchAsync(IJobClient client, Guid id, CancellationToken ct) =>
        await client.GetBatchAsync(new BatchId(id), ct) ?? throw new DashboardNotFoundException($"batch {id} not found");
}
