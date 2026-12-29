using System.Globalization;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using PgBolt.Dashboard.Components.Pages;
using PgBolt.Dashboard.Components.Parts;
using PgBolt.Dashboard.Data;
using PgBolt.Dashboard.Views;

namespace PgBolt.Dashboard.Endpoints;

/// <summary>Job state tabs, detail card, and continuation fragments (§6.1, §6.2, §9).</summary>
internal static class JobEndpoints
{
    public static void Map(RouteGroupBuilder g)
    {
        DashboardRoutes.Get(g, "/jobs/{list}", async (string list, string? queue, string? type, string? q, string? from, string? to,
            string? after, HttpContext http, DashboardStore store) =>
        {
            var kind = DashboardRoutes.ParseEnum<JobState>(list) ?? throw new DashboardNotFoundException($"unknown job list: {list}");
            queue = string.IsNullOrEmpty(queue) ? null : queue;
            type = string.IsNullOrEmpty(type) ? null : type;
            q = string.IsNullOrWhiteSpace(q) ? null : q.Trim();
            if (q is not null && Guid.TryParse(q, out var targetId))
            {
                DashboardView.ApplySecurityHeaders(http);
                http.Response.Headers.CacheControl = "no-store";
                var target = $"{DashboardPaths.BasePath(http)}/jobs/{targetId}";
                return Results.Redirect(target);
            }
            var fromDt = ParseOptionalUtc(from, "from");
            var toDt = ParseOptionalUtc(to, "to");
            var context = DashboardContext.Of(http);
            var chooseQueue = kind == JobState.Enqueued && queue is null;
            return await DashboardView.PageAsync<JobsPage>(http, DashboardText.NavJobs(context.Language), new Dictionary<string, object?>
            {
                [nameof(JobsPage.Kind)] = kind,
                [nameof(JobsPage.Queue)] = queue,
                [nameof(JobsPage.Type)] = type,
                [nameof(JobsPage.Search)] = q,
                [nameof(JobsPage.From)] = string.IsNullOrWhiteSpace(from) ? null : from.Trim(),
                [nameof(JobsPage.To)] = string.IsNullOrWhiteSpace(to) ? null : to.Trim(),
                [nameof(JobsPage.Page)] = chooseQueue ? null : await store.ListJobsAsync(kind, queue, type, after, http.RequestAborted, q, fromDt, toDt),
                [nameof(JobsPage.Queues)] = chooseQueue ? await store.ListQueuesAsync(http.RequestAborted) : null,
                [nameof(JobsPage.Context)] = context,
            });
        }, policyMask: DashboardCapabilities.Action);
        DashboardRoutes.Get(g, "/jobs/{id:guid}", async (Guid id, HttpContext http, IJobClient client) =>
        {
            var context = DashboardContext.Of(http);
            return await DashboardView.PageAsync<JobPage>(http, DashboardText.TitleJob(context.Language), new Dictionary<string, object?>
            {
                [nameof(JobPage.Job)] = await GetJobAsync(client, id, http.RequestAborted),
                [nameof(JobPage.Context)] = context,
            });
        }, policyMask: DashboardCapabilities.Action);
        DashboardRoutes.Get(g, "/jobs/{id:guid}/continuations", async (Guid id, string? after, HttpContext http,
            DashboardStore store) =>
        {
            var page = await store.GetJobContinuationsFragmentAsync(id, after, http.RequestAborted)
                ?? throw new DashboardNotFoundException($"job {id} not found");
            return await FragmentAsync(http, $"jobs/{id}/continuations", page);
        }, policyMask: DashboardCapabilities.None);
        DashboardRoutes.Get(g, "/jobs/{id:guid}/batch-continuations", async (Guid id, string? after, HttpContext http,
            DashboardStore store) =>
        {
            var page = await store.GetJobBatchContinuationsFragmentAsync(id, after, http.RequestAborted)
                ?? throw new DashboardNotFoundException($"job {id} not found");
            return await FragmentAsync(http, $"jobs/{id}/batch-continuations", page);
        }, policyMask: DashboardCapabilities.None);
    }

    internal static DateTimeOffset? ParseOptionalUtc(string? value, string name)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return null;
        }
        if (DateTimeOffset.TryParse(value.Trim(), CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var parsed))
        {
            return parsed;
        }
        throw new DashboardBadRequestException($"invalid {name} timestamp: {value}");
    }

    /// <summary>Renders a related jobs fragment without &lt;title&gt;.</summary>
    internal static Task<IResult> FragmentAsync(HttpContext http, string baseUrl, Page<RelatedJobRow> page) =>
        DashboardView.PageAsync<RelatedJobs>(http, "", new Dictionary<string, object?>
        {
            [nameof(RelatedJobs.Page)] = page,
            [nameof(RelatedJobs.BaseUrl)] = baseUrl,
            [nameof(RelatedJobs.Context)] = DashboardContext.Of(http),
        }, partial: true);

    /// <summary>Renders a related batches fragment without &lt;title&gt;.</summary>
    internal static Task<IResult> FragmentAsync(HttpContext http, string baseUrl, Page<BatchRow> page) =>
        DashboardView.PageAsync<RelatedBatches>(http, "", new Dictionary<string, object?>
        {
            [nameof(RelatedBatches.Page)] = page,
            [nameof(RelatedBatches.BaseUrl)] = baseUrl,
            [nameof(RelatedBatches.Context)] = DashboardContext.Of(http),
        }, partial: true);

    internal static async Task<JobInfo> GetJobAsync(IJobClient client, Guid id, CancellationToken ct) =>
        await client.GetAsync(new JobId(id), ct) ?? throw new DashboardNotFoundException($"job {id} not found");
}
