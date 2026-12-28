using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using PgBolt.Dashboard.Components.Pages;
using PgBolt.Dashboard.Data;

namespace PgBolt.Dashboard.Endpoints;

/// <summary>Batch list, batch detail card, and fragment endpoints for members, nested batches, and continuations (§6.1, §6.2, §9).</summary>
internal static class BatchEndpoints
{
    public static void Map(RouteGroupBuilder g)
    {
        DashboardRoutes.Get(g, "/batches", async (string? state, string? after, HttpContext http, DashboardStore store) =>
        {
            var filter = DashboardRoutes.OptionalEnum<BatchState>(state, "batch state");
            return await DashboardView.PageAsync<BatchesPage>(http, "Batches", new Dictionary<string, object?>
            {
                [nameof(BatchesPage.State)] = filter,
                [nameof(BatchesPage.Page)] = await store.ListBatchesAsync(filter, after, http.RequestAborted),
                [nameof(BatchesPage.Context)] = DashboardContext.Of(http),
            });
        });
        DashboardRoutes.Get(g, "/batches/{id:guid}", async (Guid id, HttpContext http, IJobClient client) =>
            await DashboardView.PageAsync<BatchPage>(http, "Batch", new Dictionary<string, object?>
            {
                [nameof(BatchPage.Batch)] = await GetBatchAsync(client, id, http.RequestAborted),
                [nameof(BatchPage.Context)] = DashboardContext.Of(http),
            }));
        DashboardRoutes.Get(g, "/batches/{id:guid}/jobs", async (Guid id, string? after, HttpContext http, DashboardStore store) =>
        {
            var createdAt = await GetBatchCreatedAtAsync(store, id, http.RequestAborted);
            return await JobEndpoints.FragmentAsync(http, $"batches/{id}/jobs",
                await store.ListBatchJobsAsync(id, createdAt, after, http.RequestAborted));
        });
        DashboardRoutes.Get(g, "/batches/{id:guid}/nested", async (Guid id, string? after, HttpContext http, DashboardStore store) =>
        {
            await GetBatchCreatedAtAsync(store, id, http.RequestAborted);
            return await JobEndpoints.FragmentAsync(http, $"batches/{id}/nested",
                await store.ListNestedBatchesAsync(id, after, http.RequestAborted));
        });
        DashboardRoutes.Get(g, "/batches/{id:guid}/continuations", async (Guid id, string? after, HttpContext http, DashboardStore store) =>
        {
            var createdAt = await GetBatchCreatedAtAsync(store, id, http.RequestAborted);
            return await JobEndpoints.FragmentAsync(http, $"batches/{id}/continuations",
                await store.ListContinuationsAsync(id, batchParent: true, createdAt, after, http.RequestAborted));
        });
        DashboardRoutes.Get(g, "/batches/{id:guid}/batch-continuations", async (Guid id, string? after, HttpContext http,
            DashboardStore store) =>
        {
            await GetBatchCreatedAtAsync(store, id, http.RequestAborted);
            return await JobEndpoints.FragmentAsync(http, $"batches/{id}/batch-continuations",
                await store.ListBatchContinuationsAsync(id, after, http.RequestAborted));
        });
    }

    internal static async Task<BatchInfo> GetBatchAsync(IJobClient client, Guid id, CancellationToken ct) =>
        await client.GetBatchAsync(new BatchId(id), ct) ?? throw new DashboardNotFoundException($"batch {id} not found");

    private static async Task<DateTimeOffset> GetBatchCreatedAtAsync(DashboardStore store, Guid id, CancellationToken ct) =>
        await store.GetBatchCreatedAtAsync(id, ct) ?? throw new DashboardNotFoundException($"batch {id} not found");
}
