using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using PgBolt.Dashboard.Components.Parts;
using PgBolt.Dashboard.Data;
using PgBolt.Dashboard.Endpoints;
using PgBolt.Dashboard.Views;

namespace PgBolt.Dashboard.AdminApi;

/// <summary>Programmatic JSON/REST Admin API endpoints sharing dashboard RBAC, redaction, audit logging, and rate limiting.</summary>
internal static class AdminApiEndpoints
{
    private const int MaxJsonBodyBytes = 64 * 1024;
    private const int DefaultFailedLimit = 50;
    private const int MaxFailedLimit = 500;
    private const int DefaultPurgeLimit = 500;

    public static void Map(RouteGroupBuilder g, ILogger logger)
    {
        MapGet(g, "/overview", GetOverviewAsync, DashboardCapabilities.None);
        MapGet(g, "/queues", GetQueuesAsync, DashboardCapabilities.QueueSettings);
        MapPost(g, "/queues/{name}/pause", (string name, HttpContext http, IQueueSettingsManager settings) =>
            PauseQueueAsync(name, paused: true, http, settings, logger), DashboardCapability.QueueSettings);
        MapPost(g, "/queues/{name}/resume", (string name, HttpContext http, IQueueSettingsManager settings) =>
            PauseQueueAsync(name, paused: false, http, settings, logger), DashboardCapability.QueueSettings);
        MapPut(g, "/queues/{name}/rate-limit", (string name, HttpContext http, IQueueSettingsManager settings) =>
            SetRateLimitAsync(name, http, settings, logger), DashboardCapability.QueueSettings);

        MapGet(g, "/jobs/failed", GetFailedJobsAsync, DashboardCapabilities.Action);
        MapGet(g, "/jobs/{id:guid}", GetJobAsync, DashboardCapabilities.Action);
        MapPost(g, "/jobs/{id:guid}/requeue", (Guid id, HttpContext http, IJobClient client) =>
            RequeueJobAsync(id, http, client, logger), DashboardCapability.Action);
        MapPost(g, "/jobs/{id:guid}/cancel", (Guid id, HttpContext http, IJobClient client) =>
            CancelJobAsync(id, http, client, logger), DashboardCapability.Action);
        MapPost(g, "/jobs/{id:guid}/reschedule", (Guid id, HttpContext http, IJobClient client) =>
            RescheduleJobAsync(id, http, client, logger), DashboardCapability.Action);
        MapDelete(g, "/jobs/{id:guid}", (Guid id, HttpContext http, IJobClient client) =>
            DeleteJobAsync(id, http, client, logger), DashboardCapability.Action);
        MapPost(g, "/jobs/failed/requeue", (HttpContext http, IJobClient client) =>
            RequeueFailedAsync(http, client, logger), DashboardCapability.Action);
        MapPost(g, "/jobs/failed/purge", (HttpContext http, IJobClient client) =>
            PurgeFailedAsync(http, client, logger), DashboardCapability.Action);

        MapGet(g, "/batches/{id:guid}", GetBatchAsync, DashboardCapabilities.Action);

        MapGet(g, "/recurring", GetRecurringAsync, DashboardCapabilities.Action);
        MapPost(g, "/recurring/{id}/trigger", (string id, HttpContext http, IRecurringJobManager manager) =>
            TriggerRecurringAsync(id, http, manager, logger), DashboardCapability.Action);
        MapPost(g, "/recurring/{id}/pause", (string id, HttpContext http, IRecurringJobManager manager) =>
            SetRecurringPausedAsync(id, paused: true, http, manager, logger), DashboardCapability.Action);
        MapPost(g, "/recurring/{id}/resume", (string id, HttpContext http, IRecurringJobManager manager) =>
            SetRecurringPausedAsync(id, paused: false, http, manager, logger), DashboardCapability.Action);

        MapGet(g, "/audit", GetAuditAsync, DashboardCapabilities.None);
    }

    private static void MapGet(RouteGroupBuilder g, string pattern, Delegate handler, DashboardCapabilities mask) =>
        g.MapGet(pattern, handler).WithMetadata(new DashboardEndpoint(0, Asset: false, DashboardCapability.View, mask));

    private static void MapPost(RouteGroupBuilder g, string pattern, Delegate handler, DashboardCapability cap) =>
        g.MapPost(pattern, handler).WithMetadata(new DashboardEndpoint(0, Asset: false, cap, MaskFor(cap)));

    private static void MapPut(RouteGroupBuilder g, string pattern, Delegate handler, DashboardCapability cap) =>
        g.MapPut(pattern, handler).WithMetadata(new DashboardEndpoint(0, Asset: false, cap, MaskFor(cap)));

    private static void MapDelete(RouteGroupBuilder g, string pattern, Delegate handler, DashboardCapability cap) =>
        g.MapDelete(pattern, handler).WithMetadata(new DashboardEndpoint(0, Asset: false, cap, MaskFor(cap)));

    private static DashboardCapabilities MaskFor(DashboardCapability cap) => cap switch
    {
        DashboardCapability.QueueSettings => DashboardCapabilities.QueueSettings,
        DashboardCapability.Enqueue => DashboardCapabilities.Enqueue,
        _ => DashboardCapabilities.Action,
    };

    private static async Task<IResult> GetOverviewAsync(HttpContext http, DashboardStore store)
    {
        var data = await store.GetOverviewAsync(http.RequestAborted);
        long succeeded = 0;
        long failed = 0;
        long retried = 0;
        var points = new List<ApiThroughputPointDto>(data.LastHour.Count);
        foreach (var p in data.LastHour)
        {
            succeeded += p.Succeeded;
            failed += p.Failed;
            retried += p.Retried;
            points.Add(new ApiThroughputPointDto(p.BucketUtc, p.Succeeded, p.Failed, p.Retried));
        }

        var response = new ApiOverviewResponse(
            new ApiTotalsDto(data.Totals.Scheduled, data.Totals.Enqueued, data.Totals.Processing, data.Totals.Awaiting),
            data.LiveServers,
            data.Freshness.Kind.ToString(),
            new ApiHourSummaryDto(succeeded, failed, retried),
            points);
        return AdminApiFilter.Json(response, AdminApiJsonContext.Default.ApiOverviewResponse);
    }

    private static async Task<IResult> GetQueuesAsync(HttpContext http, DashboardStore store, IQueueSettingsManager settings)
    {
        var lines = await OverviewEndpoints.QueueLinesAsync(store, settings, null, http.RequestAborted);
        var items = lines.Select(line => new ApiQueueDto(
            line.Stats.Name,
            line.Stats.Scheduled,
            line.Stats.Enqueued,
            line.Stats.Processing,
            line.Stats.Awaiting,
            line.Stats.Servers,
            line.Stats.MeasuredAt,
            line.Stats.OldestReadySeconds,
            line.Leased,
            line.Settings?.EffectiveMaxConcurrency,
            line.Settings?.EffectiveWeight,
            line.Settings?.Paused ?? false,
            line.Settings?.ExplicitlyPaused ?? false,
            line.Settings?.ClusterMaxJobsPerSecond)).ToList();
        return AdminApiFilter.Json<IReadOnlyList<ApiQueueDto>>(items, AdminApiJsonContext.Default.IReadOnlyListApiQueueDto);
    }

    private static async Task<IResult> PauseQueueAsync(string name, bool paused, HttpContext http,
        IQueueSettingsManager settings, ILogger logger)
    {
        if (string.IsNullOrWhiteSpace(name))
        {
            return AdminApiFilter.JsonError(StatusCodes.Status400BadRequest, "queue name is required");
        }
        var ct = http.RequestAborted;
        if (paused)
        {
            await settings.PauseQueueAsync(name, ct);
        }
        else
        {
            await settings.ResumeQueueAsync(name, ct);
        }
        var op = paused ? "pause" : "resume";
        ActionEndpoints.Log(logger, http, $"api queue {op}", $"queue {name}", op);
        await DashboardActionLog.WriteAuditAsync(http, $"api.queue.{op}", "queue", name, $"queue={name},paused={paused}", ct);
        return AdminApiFilter.Json(new ApiActionResult(true, op), AdminApiJsonContext.Default.ApiActionResult);
    }

    private static async Task<IResult> SetRateLimitAsync(string name, HttpContext http,
        IQueueSettingsManager settings, ILogger logger)
    {
        if (string.IsNullOrWhiteSpace(name))
        {
            return AdminApiFilter.JsonError(StatusCodes.Status400BadRequest, "queue name is required");
        }
        var ct = http.RequestAborted;
        var req = await ReadJsonAsync(http, AdminApiJsonContext.Default.ApiRateLimitRequest, ct);
        if (req?.MaxJobsPerSecond is { } rate && (rate <= 0 || !double.IsFinite(rate)))
        {
            return AdminApiFilter.JsonError(StatusCodes.Status400BadRequest, "maxJobsPerSecond must be null or positive and finite");
        }
        await settings.SetClusterRateLimitAsync(name, req?.MaxJobsPerSecond, ct);
        var details = $"queue={name},maxJobsPerSecond={req?.MaxJobsPerSecond}";
        ActionEndpoints.Log(logger, http, "api queue rate-limit", $"queue {name}", details);
        await DashboardActionLog.WriteAuditAsync(http, "api.queue.rate_limit", "queue", name, details, ct);
        return AdminApiFilter.Json(new ApiActionResult(true, "updated"), AdminApiJsonContext.Default.ApiActionResult);
    }

    private static async Task<IResult> GetJobAsync(Guid id, HttpContext http, IJobClient client)
    {
        var job = await client.GetAsync(new JobId(id), http.RequestAborted);
        if (job is null)
        {
            return AdminApiFilter.JsonError(StatusCodes.Status404NotFound, $"job {id} not found");
        }
        var context = DashboardContext.Of(http);
        var redacted = DashboardText.Redacted(context.Language);
        var args = JobCard.FormatArgs(job.Name, job.Args, context);
        var headers = job.Headers is { Count: > 0 } h ? JobCard.FormatHeaders(job.Name, h, context) : null;
        var cancelReason = string.IsNullOrEmpty(job.CancelReason)
            ? null
            : context.HideExceptionStackTraces ? redacted : JobCard.FormatException(job.Name, job.CancelReason, context);
        var progressMessage = string.IsNullOrEmpty(job.ProgressMessage)
            ? null
            : context.HideExceptionStackTraces ? redacted : JobCard.FormatException(job.Name, job.ProgressMessage, context);
        var events = job.Events.Select(e => new ApiJobEventDto(
            e.Kind.ToString(),
            e.At,
            e.ServerId,
            e.Attempt,
            e.Message is null ? null : context.HideExceptionStackTraces ? redacted : JobCard.FormatException(job.Name, e.Message, context),
            e.Exception is null ? null : context.HideExceptionStackTraces ? redacted : JobCard.FormatException(job.Name, e.Exception, context)))
            .ToList();

        var response = new ApiJobResponse(
            job.Id.Value,
            job.Name,
            job.Queue,
            job.State.ToString(),
            job.Priority,
            job.Attempt,
            job.MaxAttempts,
            job.CreatedAt,
            job.RunAt,
            job.StartedAt,
            job.FinishedAt,
            job.ServerId,
            job.UniqueKey,
            job.CancellationRequested,
            cancelReason,
            job.Progress,
            progressMessage,
            args,
            headers,
            job.ParentId?.Value,
            job.ParentBatchId?.Value,
            job.BatchId?.Value,
            job.Continuation?.ToString(),
            job.RecurringJobId,
            job.ScheduledAt,
            events);
        return AdminApiFilter.Json(response, AdminApiJsonContext.Default.ApiJobResponse);
    }

    private static async Task<IResult> GetFailedJobsAsync(string? queue, string? type, Guid? batchId, int? limit, string? after,
        HttpContext http, DashboardStore store)
    {
        var pageSize = Math.Clamp(limit ?? DefaultFailedLimit, 1, MaxFailedLimit);
        var context = DashboardContext.Of(http);
        var redacted = DashboardText.Redacted(context.Language);
        queue = string.IsNullOrWhiteSpace(queue) ? null : queue;
        type = string.IsNullOrWhiteSpace(type) ? null : type;

        Page<JobListRow> page;
        if (batchId is { } batch)
        {
            var rows = await store.ListFailedByBatchAsync(batch, queue, type, pageSize + 1, after, http.RequestAborted);
            string? next = null;
            if (rows.Count > pageSize)
            {
                var trimmed = rows.Take(pageSize).ToList();
                next = Cursor.Encode(new ListKey(trimmed[^1].Id), CursorShape.Id);
                rows = trimmed;
            }
            page = new Page<JobListRow>(rows, next, null);
        }
        else
        {
            page = await store.ListJobsAsync(JobState.Failed, queue, type, after, http.RequestAborted, pageSize: pageSize);
        }

        var items = page.Rows.Select(r => new ApiJobListRowDto(
            r.Id,
            r.Type,
            r.Queue,
            r.Priority,
            r.Attempt,
            r.MaxAttempts,
            r.CreatedAt,
            r.FinishedAt,
            r.EventKind?.ToString(),
            r.Message is null ? null : context.HideExceptionStackTraces ? redacted : JobCard.FormatException(r.Type, r.Message, context)))
            .ToList();
        return AdminApiFilter.Json(new ApiFailedJobsResponse(items, page.Next, page.ScannedTo),
            AdminApiJsonContext.Default.ApiFailedJobsResponse);
    }

    private static async Task<IResult> RequeueJobAsync(Guid id, HttpContext http, IJobClient client, ILogger logger)
    {
        var ct = http.RequestAborted;
        var result = await client.RequeueAsync(new JobId(id), ct);
        if (result == RequeueResult.NotFound)
        {
            return AdminApiFilter.JsonError(StatusCodes.Status404NotFound, $"job {id} not found");
        }
        ActionEndpoints.Log(logger, http, "api job requeue", $"job {id}", result.ToString());
        await DashboardActionLog.WriteAuditAsync(http, "api.job.requeue", "job", id.ToString(), result.ToString(), ct);
        var ok = result == RequeueResult.Requeued;
        return AdminApiFilter.Json(new ApiActionResult(ok, result.ToString(), id),
            AdminApiJsonContext.Default.ApiActionResult,
            ok ? StatusCodes.Status200OK : StatusCodes.Status409Conflict);
    }

    private static async Task<IResult> CancelJobAsync(Guid id, HttpContext http, IJobClient client, ILogger logger)
    {
        var ct = http.RequestAborted;
        var req = await ReadJsonAsync(http, AdminApiJsonContext.Default.ApiCancelRequest, ct);
        var reason = string.IsNullOrWhiteSpace(req?.Reason) ? $"api: {ActionEndpoints.ResolveOperator(http)}" : req.Reason.Trim();
        var result = await client.CancelAsync(new JobId(id), reason, ct);
        if (result == CancelResult.NotFound)
        {
            return AdminApiFilter.JsonError(StatusCodes.Status404NotFound, $"job {id} not found");
        }
        ActionEndpoints.Log(logger, http, "api job cancel", $"job {id}", result.ToString());
        await DashboardActionLog.WriteAuditAsync(http, "api.job.cancel", "job", id.ToString(), result.ToString(), ct);
        var ok = result is CancelResult.Cancelled or CancelResult.CancellationRequested;
        return AdminApiFilter.Json(new ApiActionResult(ok, result.ToString(), id),
            AdminApiJsonContext.Default.ApiActionResult,
            ok ? StatusCodes.Status200OK : StatusCodes.Status409Conflict);
    }

    private static async Task<IResult> RescheduleJobAsync(Guid id, HttpContext http, IJobClient client, ILogger logger)
    {
        var ct = http.RequestAborted;
        var req = await ReadJsonAsync(http, AdminApiJsonContext.Default.ApiRescheduleRequest, ct);
        if (req is null || (req.RunAt is null && req.DelaySeconds is null))
        {
            return AdminApiFilter.JsonError(StatusCodes.Status400BadRequest, "runAt or delaySeconds is required");
        }
        if (req.RunAt is not null && req.DelaySeconds is not null)
        {
            return AdminApiFilter.JsonError(StatusCodes.Status400BadRequest, "runAt and delaySeconds are mutually exclusive");
        }
        if (req.DelaySeconds is { } d && (d < 0 || !double.IsFinite(d) || d > ActionEndpoints.MaxRescheduleSeconds))
        {
            return AdminApiFilter.JsonError(StatusCodes.Status400BadRequest,
                $"delaySeconds must be between 0 and {ActionEndpoints.MaxRescheduleSeconds:0}");
        }

        bool ok;
        string details;
        if (req.RunAt is { } runAt)
        {
            ok = await client.RescheduleAsync(new JobId(id), runAt, ct);
            details = $"runAt={runAt:O}";
        }
        else
        {
            ok = await client.RescheduleAsync(new JobId(id), TimeSpan.FromSeconds(req.DelaySeconds!.Value), ct);
            details = $"delaySeconds={req.DelaySeconds.Value}";
        }

        if (!ok)
        {
            var exists = await client.GetAsync(new JobId(id), ct) is not null;
            if (!exists)
            {
                return AdminApiFilter.JsonError(StatusCodes.Status404NotFound, $"job {id} not found");
            }
            return AdminApiFilter.Json(new ApiActionResult(false, "not_reschedulable", id),
                AdminApiJsonContext.Default.ApiActionResult, StatusCodes.Status409Conflict);
        }

        ActionEndpoints.Log(logger, http, "api job reschedule", $"job {id}", details);
        await DashboardActionLog.WriteAuditAsync(http, "api.job.reschedule", "job", id.ToString(), details, ct);
        return AdminApiFilter.Json(new ApiActionResult(true, "rescheduled", id), AdminApiJsonContext.Default.ApiActionResult);
    }

    private static async Task<IResult> DeleteJobAsync(Guid id, HttpContext http, IJobClient client, ILogger logger)
    {
        var ct = http.RequestAborted;
        var deleted = await client.DeleteAsync(new JobId(id), ct);
        if (!deleted)
        {
            var exists = await client.GetAsync(new JobId(id), ct) is not null;
            if (!exists)
            {
                return AdminApiFilter.JsonError(StatusCodes.Status404NotFound, $"job {id} not found");
            }
            return AdminApiFilter.Json(new ApiActionResult(false, "not_terminal", id),
                AdminApiJsonContext.Default.ApiActionResult, StatusCodes.Status409Conflict);
        }
        ActionEndpoints.Log(logger, http, "api job delete", $"job {id}", "deleted");
        await DashboardActionLog.WriteAuditAsync(http, "api.job.delete", "job", id.ToString(), "deleted", ct);
        return AdminApiFilter.Json(new ApiActionResult(true, "deleted", id), AdminApiJsonContext.Default.ApiActionResult);
    }

    private static async Task<IResult> RequeueFailedAsync(HttpContext http, IJobClient client, ILogger logger)
    {
        var ct = http.RequestAborted;
        var req = await ReadJsonAsync(http, AdminApiJsonContext.Default.ApiFailedFilterRequest, ct);
        var limit = Math.Clamp(req?.Limit ?? DefaultPurgeLimit, 1, MaxFailedLimit);
        var filter = new FailedJobFilter(req?.Queue, req?.Type, req?.From, req?.To, limit,
            BatchId: req?.BatchId is { } bid ? new BatchId(bid) : null);
        var result = await client.RequeueManyAsync(filter, ct);
        var details = $"queue={req?.Queue},type={req?.Type},batchId={req?.BatchId},requeued={result.Requeued},skipped={result.Skipped}";
        ActionEndpoints.Log(logger, http, "api requeue failed", "jobs Failed", details);
        await DashboardActionLog.WriteAuditAsync(http, "api.jobs.requeue_failed", "jobs", "Failed", details, ct);
        return AdminApiFilter.Json(new ApiActionResult(true, "requeued", Count: result.Requeued, Skipped: result.Skipped),
            AdminApiJsonContext.Default.ApiActionResult);
    }

    private static async Task<IResult> PurgeFailedAsync(HttpContext http, IJobClient client, ILogger logger)
    {
        var ct = http.RequestAborted;
        var req = await ReadJsonAsync(http, AdminApiJsonContext.Default.ApiFailedFilterRequest, ct);
        var limit = Math.Clamp(req?.Limit ?? DefaultPurgeLimit, 1, MaxFailedLimit);
        var filter = new FailedJobFilter(req?.Queue, req?.Type, req?.From, req?.To, limit,
            BatchId: req?.BatchId is { } bid ? new BatchId(bid) : null);
        var purged = await client.PurgeFailedAsync(filter, limit, ct);
        var details = $"queue={req?.Queue},type={req?.Type},batchId={req?.BatchId},purged={purged}";
        ActionEndpoints.Log(logger, http, "api purge failed", "jobs Failed", details);
        await DashboardActionLog.WriteAuditAsync(http, "api.jobs.purge_failed", "jobs", "Failed", details, ct);
        return AdminApiFilter.Json(new ApiActionResult(true, "purged", Count: purged),
            AdminApiJsonContext.Default.ApiActionResult);
    }

    private static async Task<IResult> GetBatchAsync(Guid id, HttpContext http, IJobClient client)
    {
        var batch = await client.GetBatchAsync(new BatchId(id), http.RequestAborted);
        if (batch is null)
        {
            return AdminApiFilter.JsonError(StatusCodes.Status404NotFound, $"batch {id} not found");
        }
        var response = new ApiBatchResponse(
            batch.Id.Value,
            batch.State.ToString(),
            batch.Total,
            batch.Succeeded,
            batch.Failed,
            batch.Cancelled,
            batch.Condition?.ToString(),
            batch.CancellationRequested,
            batch.CreatedAt,
            batch.FinishedAt,
            batch.ParentId?.Value,
            batch.ParentBatchId?.Value);
        return AdminApiFilter.Json(response, AdminApiJsonContext.Default.ApiBatchResponse);
    }

    private static async Task<IResult> GetRecurringAsync(string? q, string? after, HttpContext http, DashboardStore store)
    {
        q = string.IsNullOrWhiteSpace(q) ? null : q.Trim();
        var context = DashboardContext.Of(http);
        var redacted = DashboardText.Redacted(context.Language);
        var page = await store.ListRecurringAsync(after, http.RequestAborted, q);
        var items = page.Rows.Select(r => new ApiRecurringDto(
            r.Id, r.Type, r.Cron, r.TimeZone, r.Owner, r.Paused, r.NextFireAt, r.LastFireAt, r.LastJobId,
            r.LastError is null ? null
                : context.HideExceptionStackTraces ? redacted
                : JobCard.FormatException(r.Type, r.LastError, context))).ToList();
        return AdminApiFilter.Json(new ApiRecurringListResponse(items, page.Next),
            AdminApiJsonContext.Default.ApiRecurringListResponse);
    }

    private static async Task<IResult> TriggerRecurringAsync(string id, HttpContext http, IRecurringJobManager manager, ILogger logger)
    {
        var ct = http.RequestAborted;
        EnqueueResult? result;
        try
        {
            result = await manager.TriggerAsync(id, ct);
        }
        catch (UnknownJobException ex)
        {
            return AdminApiFilter.JsonError(StatusCodes.Status409Conflict, $"job type {ex.JobName} is not published");
        }
        if (result is not { } enqueued)
        {
            return AdminApiFilter.JsonError(StatusCodes.Status404NotFound, $"recurring job {id} not found");
        }
        var details = $"created={enqueued.Created},jobId={enqueued.Id?.Value}";
        ActionEndpoints.Log(logger, http, "api recurring trigger", $"recurring {id}", details);
        await DashboardActionLog.WriteAuditAsync(http, "api.recurring.trigger", "recurring", id, details, ct);
        return AdminApiFilter.Json(new ApiActionResult(enqueued.Created, enqueued.Created ? "triggered" : "conflict", enqueued.Id?.Value),
            AdminApiJsonContext.Default.ApiActionResult);
    }

    private static async Task<IResult> SetRecurringPausedAsync(string id, bool paused, HttpContext http,
        IRecurringJobManager manager, ILogger logger)
    {
        var ct = http.RequestAborted;
        var by = $"api: {ActionEndpoints.ResolveOperator(http)}";
        var ok = paused ? await manager.PauseAsync(id, by, ct) : await manager.ResumeAsync(id, by, ct);
        if (!ok)
        {
            return AdminApiFilter.JsonError(StatusCodes.Status404NotFound, $"recurring job {id} not found");
        }
        var op = paused ? "pause" : "resume";
        ActionEndpoints.Log(logger, http, $"api recurring {op}", $"recurring {id}", op);
        await DashboardActionLog.WriteAuditAsync(http, $"api.recurring.{op}", "recurring", id, op, ct);
        return AdminApiFilter.Json(new ApiActionResult(true, op), AdminApiJsonContext.Default.ApiActionResult);
    }

    private static async Task<IResult> GetAuditAsync(int? limit, long? beforeId, string? actor, string? targetType, string? targetId,
        HttpContext http, DashboardStore store)
    {
        var size = Math.Clamp(limit ?? AuditEndpoints.PageSize, 1, 500);
        var rows = await store.ListAuditLogsAsync(
            size + 1,
            beforeId,
            string.IsNullOrWhiteSpace(actor) ? null : actor.Trim(),
            string.IsNullOrWhiteSpace(targetType) ? null : targetType.Trim(),
            string.IsNullOrWhiteSpace(targetId) ? null : targetId.Trim(),
            http.RequestAborted);
        long? next = null;
        if (rows.Count > size)
        {
            var trimmed = rows.Take(size).ToList();
            next = trimmed[^1].Id;
            rows = trimmed;
        }
        var context = DashboardContext.Of(http);
        var items = rows.Select(r => new ApiAuditEntryDto(
            r.Id, r.At, r.Actor, r.Action, r.TargetType, r.TargetId, r.ClientIp, r.TraceId,
            string.IsNullOrEmpty(r.Details) ? r.Details : JobCard.FormatException("*", r.Details, context))).ToList();
        return AdminApiFilter.Json(new ApiAuditListResponse(items, next), AdminApiJsonContext.Default.ApiAuditListResponse);
    }

    private static async Task<T?> ReadJsonAsync<T>(HttpContext http, JsonTypeInfo<T> typeInfo, CancellationToken ct)
    {
        if (http.Request.ContentLength is 0)
        {
            return default;
        }
        if (http.Request.ContentLength > MaxJsonBodyBytes)
        {
            throw new DashboardBadRequestException($"request body exceeds {MaxJsonBodyBytes} bytes");
        }
        try
        {
            using var ms = new MemoryStream();
            var buffer = new byte[4096];
            int total = 0;
            int read;
            while ((read = await http.Request.Body.ReadAsync(buffer, ct)) > 0)
            {
                total += read;
                if (total > MaxJsonBodyBytes)
                {
                    throw new DashboardBadRequestException($"request body exceeds {MaxJsonBodyBytes} bytes");
                }
                ms.Write(buffer, 0, read);
            }
            if (total == 0)
            {
                return default;
            }
            ms.Position = 0;
            return await JsonSerializer.DeserializeAsync(ms, typeInfo, ct);
        }
        catch (JsonException)
        {
            throw new DashboardBadRequestException("invalid JSON body");
        }
    }
}
