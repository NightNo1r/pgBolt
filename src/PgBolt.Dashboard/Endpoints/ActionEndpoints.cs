using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Security.Claims;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using PgBolt.Dashboard.Components.Pages;
using PgBolt.Dashboard.Components.Parts;
using PgBolt.Dashboard.Data;
using PgBolt.Dashboard.Views;
using PgBolt.Postgres.Client;

namespace PgBolt.Dashboard.Endpoints;

/// <summary>
/// Actions on jobs, batches, recurring schedules, and queue settings executed through the core APIs.
/// Access and CSRF checks run in the group filter. Responses return updated fragments with an HX-Trigger notification.
/// </summary>
internal static class ActionEndpoints
{
    private const int MaxSelected = 100;
    private const int MaxActionFormBytes = 64 * 1024;
    internal const int MaxFilterBulk = 500;
    internal const double MaxRescheduleSeconds = 3650d * 24 * 60 * 60;
    private const int BulkParallelism = 4;
    internal const string LogCategory = "PgBolt.Dashboard.Actions";

    private static readonly string[] OperatorClaimTypes =
        ["preferred_username", "email", ClaimTypes.NameIdentifier, "sub"];

    private enum JobView { Row, Card }

    private readonly record struct JobOutcome(bool Found, bool Done, string Message, JobInfo? Job = null);

    private readonly record struct AuditContext(string OperatorName, DashboardLanguage Lang, string ClientIp, string TraceId)
    {
        public static AuditContext From(HttpContext http) => new(
            ResolveOperator(http),
            LangOf(http),
            http.Connection.RemoteIpAddress?.ToString() ?? "unknown",
            Activity.Current?.TraceId.ToString() ?? http.TraceIdentifier);
    }

    public static void Map(RouteGroupBuilder g, ILogger logger)
    {
        DashboardRoutes.Post(g, "/actions/jobs/bulk-filter",
            (HttpContext http, DashboardStore store, IJobClient client) =>
                PostBulkFilterActionAsync(http, store, client, logger));
        DashboardRoutes.Post(g, "/actions/jobs/failed/purge",
            (HttpContext http, IJobClient client) =>
                PostPurgeFailedAsync(http, client, logger));
        DashboardRoutes.Post(g, "/actions/jobs/{id:guid}/{action}",
            (Guid id, string action, string? view, string? kind, HttpContext http, IJobClient client) =>
                PostJobActionAsync(id, action, view, kind, http, client, logger));
        DashboardRoutes.Post(g, "/actions/jobs/{action}",
            (string action, HttpContext http, IJobClient client) =>
                PostBulkJobActionAsync(action, http, client, logger));
        DashboardRoutes.Post(g, "/actions/batches/{id:guid}/cancel",
            (Guid id, HttpContext http, IJobClient client) =>
                PostBatchCancelAsync(id, http, client, logger));
        DashboardRoutes.Post(g, "/actions/recurring/{action}",
            (string action, string? id, string? view, HttpContext http, IRecurringJobManager manager, DashboardStore store) =>
                PostRecurringActionAsync(action, id, view, http, manager, store, logger));
        DashboardRoutes.Post(g, "/actions/queues/{setting}",
            (string setting, string? queue, HttpContext http, IQueueSettingsManager settings, DashboardStore store) =>
                PostQueueSettingAsync(setting, queue, http, settings, store, logger),
            DashboardCapability.QueueSettings);
        DashboardRoutes.Post(g, "/actions/queues/cache/reset",
            (HttpContext http, IQueueSettingsManager settings) =>
                PostQueueCacheResetAsync(http, settings, logger),
            DashboardCapability.QueueSettings);
    }

    private static int ActionFormLimit(HttpContext http)
    {
        var configured = http.RequestServices.GetService<PgBoltDashboardOptions>()?.MaxEnqueueBodyBytes ?? MaxActionFormBytes;
        return Math.Min(configured, MaxActionFormBytes);
    }

    private static async Task<IFormCollection?> ReadOptionalFormAsync(HttpContext http, DashboardLanguage lang, CancellationToken ct)
    {
        if (!http.Request.HasFormContentType)
        {
            return null;
        }
        return await EnqueueEndpoints.ReadBoundedFormAsync(http, ActionFormLimit(http), lang, ct);
    }

    private static async Task<IResult> PostJobActionAsync(Guid id, string action, string? view, string? kind,
        HttpContext http, IJobClient client, ILogger logger)
    {
        CheckJobAction(action);
        var jobView = ParseView(view);
        var tab = DashboardRoutes.OptionalEnum<JobState>(kind, "kind");
        var audit = AuditContext.From(http);
        var ct = http.RequestAborted;
        var form = await ReadOptionalFormAsync(http, audit.Lang, ct);

        if (action == "delete")
        {
            return await PostJobDeleteAsync(id, jobView, tab, audit, http, client, logger, ct);
        }

        if (action == "reschedule")
        {
            return await PostJobRescheduleAsync(id, jobView, tab, form, audit, http, client, logger, ct);
        }

        var customReason = action == "cancel" && form is not null ? CleanOptional(form, "reason") : null;
        var outcome = await RunJobAsync(client, action, id, audit, customReason, logger, logResult: true, ct);
        if (!outcome.Found)
        {
            throw new DashboardNotFoundException($"job {id} not found");
        }
        await DashboardActionLog.WriteAuditAsync(http, $"job.{action}", "job", id.ToString(), outcome.Message, ct);

        var job = outcome.Job ?? await JobEndpoints.GetJobAsync(client, id, ct);
        Notify(http, outcome.Message);
        return await RenderJobViewAsync(http, jobView, tab, job);
    }

    private static async Task<IResult> PostJobDeleteAsync(Guid id, JobView jobView, JobState? tab, AuditContext audit,
        HttpContext http, IJobClient client, ILogger logger, CancellationToken ct)
    {
        var deleted = await client.DeleteAsync(new JobId(id), ct);
        if (deleted)
        {
            var message = DashboardText.NotifDeleted(audit.Lang);
            Log(logger, audit, "delete", $"job {id}", message);
            await DashboardActionLog.WriteAuditAsync(http, "job.delete", "job", id.ToString(), message, ct);
            Notify(http, message);
            DashboardView.ApplySecurityHeaders(http);
            var html = jobView == JobView.Card
                ? $"<article class=\"pgbolt-card\"><p class=\"muted\">{System.Net.WebUtility.HtmlEncode(DashboardText.JobDeletedText(audit.Lang, id))}</p></article>"
                : "";
            return Results.Content(html, "text/html; charset=utf-8");
        }

        var existing = await client.GetAsync(new JobId(id), ct) ?? throw new DashboardNotFoundException($"job {id} not found");
        var notApplicable = DashboardText.NotifNotDeletable(audit.Lang);
        Log(logger, audit, "delete", $"job {id}", notApplicable);
        Notify(http, notApplicable);
        return await RenderJobViewAsync(http, jobView, tab, existing);
    }

    private static async Task<IResult> PostJobRescheduleAsync(Guid id, JobView jobView, JobState? tab, IFormCollection? form,
        AuditContext audit, HttpContext http, IJobClient client, ILogger logger, CancellationToken ct)
    {
        var raw = form is null ? null : CleanOptional(form, "runAt") ?? CleanOptional(form, "delay");
        if (raw is null)
        {
            throw new DashboardBadRequestException("runAt or delay is required");
        }

        bool ok;
        string targetDesc;
        if (double.TryParse(raw, NumberStyles.Float, CultureInfo.InvariantCulture, out var seconds) && seconds >= 0 && double.IsFinite(seconds))
        {
            if (seconds > MaxRescheduleSeconds)
            {
                throw new DashboardBadRequestException($"delay must be between 0 and {MaxRescheduleSeconds:0} seconds");
            }
            ok = await client.RescheduleAsync(new JobId(id), TimeSpan.FromSeconds(seconds), ct);
            targetDesc = $"delay={seconds}s";
        }
        else if (DateTimeOffset.TryParse(raw, CultureInfo.InvariantCulture,
                     DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var runAt))
        {
            ok = await client.RescheduleAsync(new JobId(id), runAt, ct);
            targetDesc = $"runAt={runAt:O}";
        }
        else
        {
            throw new DashboardBadRequestException("runAt must be an ISO 8601 UTC timestamp or non-negative seconds");
        }

        if (!ok)
        {
            var existing = await client.GetAsync(new JobId(id), ct) ?? throw new DashboardNotFoundException($"job {id} not found");
            var na = DashboardText.NotifNotReschedulable(audit.Lang);
            Log(logger, audit, "reschedule", $"job {id}", na, targetDesc);
            Notify(http, na);
            return await RenderJobViewAsync(http, jobView, tab, existing);
        }

        var message = DashboardText.NotifRescheduled(audit.Lang);
        Log(logger, audit, "reschedule", $"job {id}", message, targetDesc);
        await DashboardActionLog.WriteAuditAsync(http, "job.reschedule", "job", id.ToString(), targetDesc, ct);
        var updated = await JobEndpoints.GetJobAsync(client, id, ct);
        Notify(http, message);
        return await RenderJobViewAsync(http, jobView, tab, updated);
    }

    private static Task<IResult> RenderJobViewAsync(HttpContext http, JobView jobView, JobState? tab, JobInfo job)
    {
        var context = DashboardContext.Of(http);
        return jobView == JobView.Card
            ? DashboardView.PageAsync<JobCard>(http, "", new Dictionary<string, object?>
            {
                [nameof(JobCard.Job)] = job,
                [nameof(JobCard.Context)] = context,
            }, partial: true)
            : DashboardView.PageAsync<JobRow>(http, "", new Dictionary<string, object?>
            {
                [nameof(JobRow.Row)] = RowOf(job),
                [nameof(JobRow.Kind)] = tab ?? job.State,
                [nameof(JobRow.State)] = job.State,
                [nameof(JobRow.Context)] = context,
            }, partial: true);
    }

    private static async Task<IResult> PostBulkJobActionAsync(string action, HttpContext http, IJobClient client, ILogger logger)
    {
        if (action is not ("cancel" or "trigger" or "requeue"))
        {
            throw new DashboardNotFoundException($"unknown action: {action}");
        }
        var ct = http.RequestAborted;
        var form = await EnqueueEndpoints.ReadBoundedFormAsync(http, ActionFormLimit(http), Lang(http), ct);
        var ids = form["ids"].Select(v => Guid.TryParse(v, out var id) ? id : throw new DashboardBadRequestException($"invalid job id: {v}"))
            .Distinct().ToList();
        if (ids.Count > MaxSelected)
        {
            throw new DashboardBadRequestException($"at most {MaxSelected} jobs per request");
        }
        var customReason = action == "cancel" ? CleanOptional(form, "reason") : null;
        var (done, notApplicable) = await RunBulkIdsAsync(ids, action, customReason, http, client, logger);
        var details = $"count={ids.Count},done={done},na={notApplicable.Count},sampleIds={SampleIds(ids)}";
        Log(logger, http, $"bulk {action}", "jobs", $"done={done}, na={notApplicable.Count}", details);
        await DashboardActionLog.WriteAuditAsync(http, $"job.bulk_{action}", "jobs", null, details, ct);
        var context = DashboardContext.Of(http);
        return await DashboardView.PageAsync<ActionSummary>(http, "", new Dictionary<string, object?>
        {
            [nameof(ActionSummary.Done)] = done,
            [nameof(ActionSummary.NotApplicable)] = notApplicable,
            [nameof(ActionSummary.Context)] = context,
        }, partial: true);
    }

    private static async Task<IResult> PostPurgeFailedAsync(HttpContext http, IJobClient client, ILogger logger)
    {
        var ct = http.RequestAborted;
        var lang = Lang(http);
        var form = await ReadOptionalFormAsync(http, lang, ct);
        var queue = form is null ? null : CleanOptional(form, "queue");
        var type = form is null ? null : CleanOptional(form, "type");
        var from = form is null ? null : JobEndpoints.ParseOptionalUtc(CleanOptional(form, "from"), "from");
        var to = form is null ? null : JobEndpoints.ParseOptionalUtc(CleanOptional(form, "to"), "to");

        var purged = await client.PurgeFailedAsync(new FailedJobFilter(queue, type, from, to, MaxFilterBulk), MaxFilterBulk, ct);
        var message = DashboardText.NotifPurged(lang, purged);
        var details = $"queue={queue},type={type},from={from:O},to={to:O},purged={purged}";
        Log(logger, http, "purge", "jobs Failed", message, details);
        await DashboardActionLog.WriteAuditAsync(http, "job.purge_failed", "jobs", "Failed", details, ct);
        Notify(http, message);
        var context = DashboardContext.Of(http);
        return await DashboardView.PageAsync<ActionSummary>(http, "", new Dictionary<string, object?>
        {
            [nameof(ActionSummary.Done)] = purged,
            [nameof(ActionSummary.NotApplicable)] = Array.Empty<(Guid, string)>(),
            [nameof(ActionSummary.Context)] = context,
        }, partial: true);
    }

    private static async Task<IResult> PostBulkFilterActionAsync(HttpContext http, DashboardStore store, IJobClient client, ILogger logger)
    {
        var ct = http.RequestAborted;
        var form = await EnqueueEndpoints.ReadBoundedFormAsync(http, ActionFormLimit(http), Lang(http), ct);
        var action = form["action"].ToString();
        if (action is not ("cancel" or "requeue"))
        {
            throw new DashboardBadRequestException($"invalid bulk filter action: {action}");
        }
        var kind = DashboardRoutes.OptionalEnum<JobState>(form["kind"].ToString(), "kind")
            ?? throw new DashboardBadRequestException("kind is required");
        if (action == "requeue" && kind is not (JobState.Failed or JobState.Cancelled))
        {
            throw new DashboardBadRequestException("bulk requeue is allowed only for Failed or Cancelled jobs");
        }
        if (action == "cancel" && kind is not (JobState.Scheduled or JobState.Enqueued or JobState.Processing or JobState.Awaiting))
        {
            throw new DashboardBadRequestException("bulk cancel is allowed only for non-terminal jobs");
        }

        var queue = CleanOptional(form, "queue");
        var type = CleanOptional(form, "type");
        var q = CleanOptional(form, "q");
        var customReason = action == "cancel" ? CleanOptional(form, "reason") : null;
        var from = JobEndpoints.ParseOptionalUtc(CleanOptional(form, "from"), "from");
        var to = JobEndpoints.ParseOptionalUtc(CleanOptional(form, "to"), "to");
        var context = DashboardContext.Of(http);

        if (action == "requeue" && kind == JobState.Failed && q is null)
        {
            var bulk = await client.RequeueManyAsync(new FailedJobFilter(queue, type, from, to, MaxFilterBulk), ct);
            var bulkDetails = $"kind={kind},queue={queue},type={type},from={from:O},to={to:O},done={bulk.Requeued},na={bulk.Skipped}";
            Log(logger, http, $"bulk-filter {action}", $"jobs {kind}", $"done={bulk.Requeued}, na={bulk.Skipped}", bulkDetails);
            await DashboardActionLog.WriteAuditAsync(http, "job.bulk_filter_requeue", "jobs", kind.ToString(), bulkDetails, ct);
            return await DashboardView.PageAsync<ActionSummary>(http, "", new Dictionary<string, object?>
            {
                [nameof(ActionSummary.Done)] = bulk.Requeued,
                [nameof(ActionSummary.NotApplicable)] = Array.Empty<(Guid, string)>(),
                [nameof(ActionSummary.SkippedCount)] = bulk.Skipped,
                [nameof(ActionSummary.Context)] = context,
            }, partial: true);
        }

        var ids = await store.ListJobIdsForBulkAsync(kind, queue, type, q, from, to, MaxFilterBulk, ct);
        var (done, notApplicable) = await RunBulkIdsAsync(ids, action, customReason, http, client, logger);
        var details = $"kind={kind},queue={queue},type={type},q={q},from={from:O},to={to:O},count={ids.Count},done={done},na={notApplicable.Count},sampleIds={SampleIds(ids)}";
        Log(logger, http, $"bulk-filter {action}", $"jobs {kind}", $"done={done}, na={notApplicable.Count}", details);
        await DashboardActionLog.WriteAuditAsync(http, $"job.bulk_filter_{action}", "jobs", kind.ToString(), details, ct);
        return await DashboardView.PageAsync<ActionSummary>(http, "", new Dictionary<string, object?>
        {
            [nameof(ActionSummary.Done)] = done,
            [nameof(ActionSummary.NotApplicable)] = notApplicable,
            [nameof(ActionSummary.Context)] = context,
        }, partial: true);
    }

    private static string? CleanOptional(IFormCollection f, string key) =>
        f[key].ToString().Trim() is { Length: > 0 } value ? value : null;

    private static string SampleIds(IReadOnlyList<Guid> ids)
    {
        if (ids.Count == 0)
        {
            return "";
        }
        var take = Math.Min(ids.Count, 5);
        return string.Join(',', ids.Take(take));
    }

    private static async Task<(int Done, List<(Guid Id, string Message)> NotApplicable)> RunBulkIdsAsync(
        IReadOnlyList<Guid> ids, string action, string? customReason, HttpContext http, IJobClient client, ILogger logger)
    {
        // Resolve request-scoped audit metadata once before parallel execution so worker threads never touch HttpContext.
        var audit = AuditContext.From(http);
        var done = 0;
        var notApplicable = new ConcurrentBag<(Guid Id, string Message)>();
        var parallelOptions = new ParallelOptions
        {
            MaxDegreeOfParallelism = BulkParallelism,
            CancellationToken = http.RequestAborted,
        };
        await Parallel.ForEachAsync(ids, parallelOptions, async (id, ct) =>
        {
            var outcome = await RunJobAsync(client, action, id, audit, customReason, logger, logResult: false, ct);
            if (outcome.Done)
            {
                Interlocked.Increment(ref done);
            }
            else
            {
                notApplicable.Add((id, outcome.Message));
            }
        });
        return (done, [.. notApplicable]);
    }

    private static async Task<IResult> PostBatchCancelAsync(Guid id, HttpContext http, IJobClient client, ILogger logger)
    {
        var ct = http.RequestAborted;
        var lang = Lang(http);
        DashboardNotFoundException NotFound()
        {
            Log(logger, http, "cancel", $"batch {id}", DashboardText.NotifBatchNotFound(lang));
            return new($"batch {id} not found");
        }
        var before = await client.GetBatchAsync(new BatchId(id), ct) ?? throw NotFound();
        var by = $"dashboard: {User(http)}";
        var message = await client.CancelBatchAsync(new BatchId(id), by, ct) switch
        {
            BatchCancelResult.NotFound => throw NotFound(),
            BatchCancelResult.AlreadyFinished => DashboardText.NotifBatchAlreadyFinished(lang),
            _ => before.CancellationRequested ? DashboardText.NotifCancelAlreadyRequested(lang) : DashboardText.NotifCancelRequested(lang),
        };
        Log(logger, http, "cancel", $"batch {id}", message);
        await DashboardActionLog.WriteAuditAsync(http, "batch.cancel", "batch", id.ToString(), message, ct);
        var batch = await BatchEndpoints.GetBatchAsync(client, id, ct);
        Notify(http, message);
        return await DashboardView.PageAsync<BatchPage>(http, "", new Dictionary<string, object?>
        {
            [nameof(BatchPage.Batch)] = batch,
            [nameof(BatchPage.Context)] = DashboardContext.Of(http),
        }, partial: true);
    }

    private static async Task<IResult> PostRecurringActionAsync(string action, string? id, string? view,
        HttpContext http, IRecurringJobManager manager, DashboardStore store, ILogger logger)
    {
        if (action is not ("pause" or "resume" or "trigger" or "delete"))
        {
            throw new DashboardNotFoundException($"unknown action: {action}");
        }
        if (string.IsNullOrEmpty(id))
        {
            throw new DashboardBadRequestException("id is required");
        }
        var jobView = ParseView(view);
        var ct = http.RequestAborted;
        var lang = Lang(http);
        var by = $"dashboard: {User(http)}";
        DashboardNotFoundException NotFound()
        {
            Log(logger, http, action, $"recurring {id}", DashboardText.NotifRecurringNotFound(lang));
            return new($"recurring job {id} not found");
        }
        var removed = false;
        string message;
        switch (action)
        {
            case "pause":
                message = await manager.PauseAsync(id, by, ct) ? DashboardText.NotifPaused(lang) : throw NotFound();
                break;
            case "resume":
                message = await manager.ResumeAsync(id, by, ct) ? DashboardText.NotifResumed(lang) : throw NotFound();
                break;
            case "trigger":
                message = await TriggerRecurringAsync(manager, id, lang, ct) ?? throw NotFound();
                break;
            default:
                // Only delete needs pre-fetch to reject removing code-first schedules (owner != null).
                var recurring = await manager.GetAsync(id, ct) ?? throw NotFound();
                if (recurring.Owner is { } owner)
                {
                    message = DashboardText.NotifCodeOwnedSchedule(lang, owner);
                }
                else if (await manager.RemoveAsync(id, ct))
                {
                    (removed, message) = (true, DashboardText.ScheduleRemoved(lang));
                }
                else
                {
                    throw NotFound();
                }
                break;
        }
        Log(logger, http, action, $"recurring {id}", message);
        await DashboardActionLog.WriteAuditAsync(http, $"recurring.{action}", "recurring", id, message, ct);
        var context = DashboardContext.Of(http);
        if (removed)
        {
            Notify(http, message);
            return await DashboardView.PageAsync<RecurringRemoved>(http, "", new Dictionary<string, object?>
            {
                [nameof(RecurringRemoved.Card)] = jobView == JobView.Card,
                [nameof(RecurringRemoved.Context)] = context,
            }, partial: true);
        }
        var after = await manager.GetAsync(id, ct) ?? throw new DashboardNotFoundException($"recurring job {id} not found");
        Notify(http, message);
        return jobView == JobView.Card
            ? await DashboardView.PageAsync<RecurringPage>(http, "", new Dictionary<string, object?>
            {
                [nameof(RecurringPage.Recurring)] = after,
                [nameof(RecurringPage.Runs)] = await store.ListRecurringRunsAsync(id, null, ct),
                [nameof(RecurringPage.Context)] = context,
            }, partial: true)
            : await DashboardView.PageAsync<RecurringListRow>(http, "", new Dictionary<string, object?>
            {
                [nameof(RecurringListRow.Row)] = new RecurringRow(after.Id, after.JobName, after.Cron, after.TimeZone, after.Owner,
                    after.Paused, after.NextFireAt?.UtcDateTime, after.LastFireAt?.UtcDateTime, after.LastJobId?.Value, after.LastError),
                [nameof(RecurringListRow.Context)] = context,
            }, partial: true);
    }

    private static async Task<IResult> PostQueueSettingAsync(string setting, string? queue,
        HttpContext http, IQueueSettingsManager settings, DashboardStore store, ILogger logger)
    {
        if (setting is not ("limit" or "weight" or "pause" or "rate-limit"))
        {
            throw new DashboardNotFoundException($"unknown setting: {setting}");
        }
        if (string.IsNullOrWhiteSpace(queue))
        {
            throw new DashboardBadRequestException("queue is required");
        }
        var ct = http.RequestAborted;
        var lang = Lang(http);
        var form = await EnqueueEndpoints.ReadBoundedFormAsync(http, ActionFormLimit(http), lang, ct);
        var op = form["op"].ToString();
        var by = $"dashboard: {User(http)}";
        var previous = await settings.GetAsync(queue, ct);

        string message;
        string details;
        if (setting == "pause")
        {
            switch (op)
            {
                case "pause":
                    await settings.PauseQueueAsync(queue, ct);
                    message = DashboardText.NotifPaused(lang);
                    break;
                case "resume":
                    await settings.ResumeQueueAsync(queue, ct);
                    message = DashboardText.NotifQueueResumed(lang);
                    break;
                default:
                    throw new DashboardNotFoundException($"unknown op: {op}");
            }
            details = $"queue={queue},oldPaused={previous?.ExplicitlyPaused},newOp={op}";
        }
        else if (setting == "rate-limit")
        {
            switch (op)
            {
                case "set":
                    var rate = ParseRateLimit(form);
                    await settings.SetClusterRateLimitAsync(queue, rate, ct);
                    message = DashboardText.NotifRateLimitSet(lang, rate);
                    details = $"queue={queue},oldRate={previous?.ClusterMaxJobsPerSecond},newRate={rate}";
                    break;
                case "clear":
                    await settings.SetClusterRateLimitAsync(queue, null, ct);
                    message = DashboardText.NotifRateLimitCleared(lang);
                    details = $"queue={queue},oldRate={previous?.ClusterMaxJobsPerSecond},newRate=null";
                    break;
                default:
                    throw new DashboardNotFoundException($"unknown op: {op}");
            }
        }
        else
        {
            var value = op == "set" ? Value(form, setting == "limit" ? int.MaxValue : QueueSettingsManager.MaxWeight) : (int?)null;
            var (write, msg) = (setting, op) switch
            {
                ("limit", "set") => (settings.SetConcurrencyOverrideAsync(queue, value, by, ct), DashboardText.NotifLimitSet(lang, value)),
                ("limit", "unlimited") => (settings.SetConcurrencyOverrideAsync(queue, null, by, ct), DashboardText.NotifUnlimited(lang)),
                ("limit", "pause") => (settings.SetConcurrencyOverrideAsync(queue, 0, by, ct), DashboardText.NotifPaused(lang)),
                ("limit", "reset") => (settings.ResetConcurrencyOverrideAsync(queue, ct), DashboardText.NotifLimitFromCode(lang)),
                ("weight", "set") => (settings.SetWeightOverrideAsync(queue, value, by, ct), DashboardText.NotifWeightSet(lang, value)),
                ("weight", "none") => (settings.SetWeightOverrideAsync(queue, null, by, ct), DashboardText.NotifNoWeight(lang)),
                ("weight", "reset") => (settings.ResetWeightOverrideAsync(queue, ct), DashboardText.NotifWeightFromCode(lang)),
                _ => throw new DashboardNotFoundException($"unknown op: {op}"),
            };
            await write;
            message = msg;
            details = setting == "limit"
                ? $"queue={queue},oldLimit={previous?.EffectiveMaxConcurrency},newOp={op},newValue={value}"
                : $"queue={queue},oldWeight={previous?.EffectiveWeight},newOp={op},newValue={value}";
        }

        Log(logger, http, $"{setting} {op}", $"queue {queue}", message, details);
        await DashboardActionLog.WriteAuditAsync(http, $"queue.{setting}_{op}", "queue", queue, details, ct);
        Notify(http, message);
        var lines = await OverviewEndpoints.QueueLinesAsync(store, settings, queue, ct);
        if (lines.Count == 0)
        {
            DashboardView.ApplySecurityHeaders(http);
            return Results.Content("", "text/html; charset=utf-8");
        }
        return await DashboardView.PageAsync<QueueRows>(http, "", new Dictionary<string, object?>
        {
            [nameof(QueueRows.Queues)] = lines,
            [nameof(QueueRows.Context)] = DashboardContext.Of(http),
        }, partial: true);
    }

    private static async Task<IResult> PostQueueCacheResetAsync(HttpContext http, IQueueSettingsManager settings, ILogger logger)
    {
        settings.InvalidateCache();
        http.RequestServices.GetService<IQueueSettingsRefresher>()?.RefreshNow();
        var message = DashboardText.NotifCacheReset(Lang(http));
        Log(logger, http, "reset", "queue settings cache", message);
        await DashboardActionLog.WriteAuditAsync(http, "queue.cache_reset", "queue", null, message, http.RequestAborted);
        Notify(http, message);
        DashboardView.ApplySecurityHeaders(http);
        return Results.Content("", "text/html; charset=utf-8");
    }

    private static double ParseRateLimit(IFormCollection form) =>
        double.TryParse(form["value"], NumberStyles.Float, CultureInfo.InvariantCulture, out var rate) && rate > 0 && double.IsFinite(rate)
            ? rate
            : throw new DashboardBadRequestException("value must be a positive finite number");

    private static int Value(IFormCollection form, int max) =>
        int.TryParse(form["value"], NumberStyles.None, CultureInfo.InvariantCulture, out var value) && value >= 1 && value <= max
            ? value
            : throw new DashboardBadRequestException($"value must be an integer between 1 and {max}");

    private static async Task<JobOutcome> RunJobAsync(IJobClient client, string action, Guid id,
        AuditContext audit, string? customReason, ILogger logger, bool logResult, CancellationToken ct)
    {
        var lang = audit.Lang;
        var job = new JobId(id);
        var notFound = new JobOutcome(false, false, DashboardText.NotifJobNotFound(lang));
        var cancelReason = customReason ?? $"dashboard: {audit.OperatorName}";
        JobOutcome outcome = action switch
        {
            "cancel" => await client.CancelAsync(job, cancelReason, ct) switch
            {
                CancelResult.NotFound => notFound,
                CancelResult.AlreadyFinished => new(true, false, DashboardText.NotifAlreadyFinished(lang)),
                CancelResult.Cancelled => new(true, true, DashboardText.NotifCancelled(lang)),
                _ => new(true, true, DashboardText.NotifCancelRequested(lang)),
            },
            "trigger" => await client.TriggerAsync(job, ct) ? new(true, true, DashboardText.NotifTriggered(lang))
                : await client.GetAsync(job, ct) is { } info ? new(true, false, DashboardText.NotifNotScheduled(lang), info)
                : notFound,
            _ => await client.RequeueAsync(job, ct) switch
            {
                RequeueResult.NotFound => notFound,
                RequeueResult.NotTerminal => new(true, false, DashboardText.NotifNotTerminal(lang)),
                RequeueResult.Conflict => new(true, false, DashboardText.NotifUniqueKeyConflict(lang)),
                _ => new(true, true, DashboardText.NotifRequeued(lang)),
            },
        };
        if (logResult)
        {
            Log(logger, audit, action, $"job {id}", outcome.Message);
        }
        return outcome;
    }

    private static async Task<string?> TriggerRecurringAsync(IRecurringJobManager manager, string id, DashboardLanguage lang, CancellationToken ct)
    {
        try
        {
            return await manager.TriggerAsync(id, ct) switch
            {
                null => null,
                { Created: true, Id: var job } => DashboardText.NotifJobCreated(lang, job?.Value),
                { Id: { } job } => DashboardText.NotifJobConflict(lang, job.Value),
                _ => DashboardText.NotifJobNotCreated(lang),
            };
        }
        catch (UnknownJobException e)
        {
            return DashboardText.NotifTypeNotPublished(lang, e.JobName);
        }
    }

    private static void CheckJobAction(string action)
    {
        if (action is not ("cancel" or "trigger" or "requeue" or "reschedule" or "delete"))
        {
            throw new DashboardNotFoundException($"unknown action: {action}");
        }
    }

    private static JobView ParseView(string? view) => view switch
    {
        null or "row" => JobView.Row,
        "card" => JobView.Card,
        _ => throw new DashboardBadRequestException($"invalid view: {view}"),
    };

    private static JobListRow RowOf(JobInfo job)
    {
        var last = job.Events.FirstOrDefault();
        return new JobListRow(job.Id.Value, job.Name, job.Queue, job.Priority, job.Attempt, job.MaxAttempts, job.CreatedAt.UtcDateTime,
            job.RunAt?.UtcDateTime, job.StartedAt?.UtcDateTime, job.ServerId, job.FinishedAt?.UtcDateTime, job.CancellationRequested,
            last?.Kind, last?.Message);
    }

    private static DashboardLanguage Lang(HttpContext http) => LangOf(http);

    private static DashboardLanguage LangOf(HttpContext http) =>
        http.RequestServices.GetService<PgBoltDashboardOptions>()?.Language ?? DashboardLanguage.English;

    internal static string ResolveOperator(HttpContext http)
    {
        var resolver = http.RequestServices?.GetService<PgBoltDashboardOptions>()?.OperatorNameResolver;
        var resolved = resolver?.Invoke(http);
        if (!string.IsNullOrWhiteSpace(resolved))
        {
            return resolved;
        }
        if (!string.IsNullOrWhiteSpace(http.User.Identity?.Name))
        {
            return http.User.Identity!.Name!;
        }
        foreach (var claimType in OperatorClaimTypes)
        {
            var value = http.User.FindFirst(claimType)?.Value;
            if (!string.IsNullOrWhiteSpace(value))
            {
                return value;
            }
        }
        return "anonymous";
    }

    private static string User(HttpContext http) => ResolveOperator(http);

    private static void Notify(HttpContext http, string message) => http.Response.Headers["HX-Trigger"] = DashboardNotify.Header(message);

    internal static void Log(ILogger logger, HttpContext http, string action, string target, string result, string? details = null) =>
        Log(logger, AuditContext.From(http), action, target, result, details);

    private static void Log(ILogger logger, AuditContext audit, string action, string target, string result, string? details = null) =>
        DashboardActionLog.LogPerformed(logger, audit.OperatorName, action, target, result, audit.ClientIp, audit.TraceId, details);
}
