using System.Globalization;
using PgBolt.Postgres.Schema;
using PgBolt.Postgres.Storage;

namespace PgBolt.Cli;

internal static class CliApp
{
    internal const int ExitSuccess = 0;
    internal const int ExitError = 1;
    internal const int ExitUsage = 2;
    internal const string DefaultActor = "pgbolt-cli";

    internal static async Task<int> RunAsync(
        string[] args,
        TextWriter stdout,
        TextWriter stderr,
        Func<string, string?>? getEnv = null,
        CancellationToken ct = default)
    {
        var parsed = CliArgs.Parse(args, getEnv ?? Environment.GetEnvironmentVariable);
        if (parsed.Error is not null || parsed.Options is null)
        {
            await stderr.WriteLineAsync($"Error: {parsed.Error}");
            await stderr.WriteLineAsync("Run 'pgbolt --help' for usage.");
            return ExitUsage;
        }

        var options = parsed.Options;
        if (options.Command == CliCommandKind.Help)
        {
            await stdout.WriteLineAsync(CliArgs.UsageText);
            return ExitSuccess;
        }

        if (options.Command == CliCommandKind.Script)
        {
            await stdout.WriteAsync(PgBoltMigrations.GetScript(options.Schema, options.FromVersion));
            return ExitSuccess;
        }

        try
        {
            await using var dataSource = CliDb.CreateDataSource(options.ConnectionString!);
            var db = new CliDb(dataSource, options.Schema);
            var store = new PgBoltStore(dataSource, options.Schema, usePreparedStatements: false);
            var runner = new MigrationRunner(dataSource, options.Schema, options.LockTimeout);

            return options.Command switch
            {
                CliCommandKind.Migrate => await RunMigrateAsync(runner, options, stdout, ct),
                CliCommandKind.Status => await RunStatusAsync(runner, db, options, stdout, ct),
                CliCommandKind.DlqList => await RunDlqListAsync(store, options, stdout, ct),
                CliCommandKind.DlqRequeue => await RunDlqRequeueAsync(store, db, options, stdout, ct),
                CliCommandKind.DlqPurge => await RunDlqPurgeAsync(store, db, options, stdout, ct),
                CliCommandKind.QueueList => await RunQueueListAsync(db, stdout, ct),
                CliCommandKind.QueuePause => await RunQueuePausedAsync(store, db, options.Queue!, paused: true, stdout, ct),
                CliCommandKind.QueueResume => await RunQueuePausedAsync(store, db, options.Queue!, paused: false, stdout, ct),
                CliCommandKind.QueueLimit => await RunQueueLimitAsync(store, db, options, stdout, ct),
                CliCommandKind.QueueRateLimit => await RunRateLimitAsync(store, db, options, stdout, ct),
                CliCommandKind.RecurringList => await RunRecurringListAsync(db, stdout, ct),
                CliCommandKind.RecurringTrigger => await RunTriggerAsync(store, db, options, stdout, stderr, ct),
                CliCommandKind.RecurringPause => await RunRecPauseAsync(store, db, options, paused: true, stdout, stderr, ct),
                CliCommandKind.RecurringResume => await RunRecPauseAsync(store, db, options, paused: false, stdout, stderr, ct),
                CliCommandKind.AuditList => await RunAuditListAsync(store, options, stdout, ct),
                _ => ExitUsage,
            };
        }
        catch (OperationCanceledException)
        {
            await stderr.WriteLineAsync("Operation cancelled.");
            return ExitError;
        }
        catch (Exception ex)
        {
            await stderr.WriteLineAsync($"Error: {ex.Message}");
            return ExitError;
        }
    }

    private static async Task<int> RunMigrateAsync(MigrationRunner runner, CliOptions options, TextWriter stdout, CancellationToken ct)
    {
        var applied = await runner.MigrateAsync(ct);
        var version = await runner.GetCurrentVersionAsync(ct);
        await stdout.WriteLineAsync($"Schema: {options.Schema}");
        await stdout.WriteLineAsync($"Applied: {applied}");
        await stdout.WriteLineAsync($"Version: {FormatVersion(version)}");
        return ExitSuccess;
    }

    private static async Task<int> RunStatusAsync(
        MigrationRunner runner, CliDb db, CliOptions options, TextWriter stdout, CancellationToken ct)
    {
        var version = await runner.GetCurrentVersionAsync(ct);
        var status = await db.ReadStatusAsync(version, ct);

        await stdout.WriteLineAsync($"Schema: {options.Schema}");
        await stdout.WriteLineAsync($"Version: {FormatVersion(status.SchemaVersion)}");
        await stdout.WriteLineAsync($"Scheduled: {status.Scheduled}");
        await stdout.WriteLineAsync($"Enqueued: {status.Enqueued}");
        await stdout.WriteLineAsync($"Processing: {status.Processing}");
        await stdout.WriteLineAsync($"Awaiting: {status.Awaiting}");
        await stdout.WriteLineAsync($"Servers: {status.ActiveServers}");
        return ExitSuccess;
    }

    private static async Task<int> RunDlqListAsync(PgBoltStore store, CliOptions options, TextWriter stdout, CancellationToken ct)
    {
        var filter = new FailedJobFilter(Queue: options.Queue, Type: options.TypeFilter, Limit: options.Limit);
        var jobs = await store.ListFailedAsync(filter, ct);
        if (jobs.Count == 0)
        {
            await stdout.WriteLineAsync("No failed jobs.");
            return ExitSuccess;
        }

        await stdout.WriteLineAsync("ID\tTYPE\tQUEUE\tATTEMPTS\tFINISHED_AT");
        foreach (var job in jobs)
        {
            var finished = job.FinishedAt?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture) ?? "-";
            await stdout.WriteLineAsync($"{job.Id}\t{job.Name}\t{job.Queue}\t{job.Attempt}/{job.MaxAttempts}\t{finished}");
        }

        return ExitSuccess;
    }

    private static async Task<int> RunDlqRequeueAsync(
        PgBoltStore store, CliDb db, CliOptions options, TextWriter stdout, CancellationToken ct)
    {
        var filter = new FailedJobFilter(Queue: options.Queue, Type: options.TypeFilter, Limit: options.Limit);
        var (result, _) = await store.RequeueManyAsync(filter, ct);
        await db.TryWriteAuditAsync(
            store, DefaultActor, "dlq.requeue", "queue", options.Queue,
            $"requeued={result.Requeued} skipped={result.Skipped} type={options.TypeFilter ?? "*"}", ct);

        await stdout.WriteLineAsync($"Requeued: {result.Requeued}");
        await stdout.WriteLineAsync($"Skipped: {result.Skipped}");
        return ExitSuccess;
    }

    private static async Task<int> RunDlqPurgeAsync(
        PgBoltStore store, CliDb db, CliOptions options, TextWriter stdout, CancellationToken ct)
    {
        var filter = new FailedJobFilter(Queue: options.Queue, Type: options.TypeFilter, Limit: options.Limit);
        var purged = await db.PurgeFailedAsync(filter, options.Limit, ct);
        await db.TryWriteAuditAsync(
            store, DefaultActor, "dlq.purge", "queue", options.Queue,
            $"purged={purged} type={options.TypeFilter ?? "*"}", ct);

        await stdout.WriteLineAsync($"Purged: {purged}");
        return ExitSuccess;
    }

    private static async Task<int> RunQueueListAsync(CliDb db, TextWriter stdout, CancellationToken ct)
    {
        var queues = await db.ListQueuesAsync(ct);
        if (queues.Count == 0)
        {
            await stdout.WriteLineAsync("No queue settings.");
            return ExitSuccess;
        }

        await stdout.WriteLineAsync("QUEUE\tPAUSED\tEFFECTIVE_LIMIT\tOVERRIDE\tDEFAULT\tWEIGHT\tRATE_LIMIT");
        foreach (var q in queues)
        {
            var effective = q.EffectiveMaxConcurrency?.ToString(CultureInfo.InvariantCulture) ?? "unlimited";
            var overrideVal = q.OverrideConcurrencySet
                ? (q.OverrideMaxConcurrency?.ToString(CultureInfo.InvariantCulture) ?? "unlimited")
                : "-";
            var defaultVal = q.DefaultMaxConcurrency?.ToString(CultureInfo.InvariantCulture) ?? "-";
            var weightVal = q.DefaultWeight?.ToString(CultureInfo.InvariantCulture) ?? "-";
            var rateVal = q.MaxJobsPerSecond?.ToString(CultureInfo.InvariantCulture) ?? "-";
            await stdout.WriteLineAsync($"{q.Queue}\t{q.IsPaused}\t{effective}\t{overrideVal}\t{defaultVal}\t{weightVal}\t{rateVal}");
        }

        return ExitSuccess;
    }

    private static async Task<int> RunQueuePausedAsync(
        PgBoltStore store, CliDb db, string queue, bool paused, TextWriter stdout, CancellationToken ct)
    {
        await db.SetQueuePausedAsync(queue, paused, ct);
        var action = paused ? "queue.pause" : "queue.resume";
        await db.TryWriteAuditAsync(store, DefaultActor, action, "queue", queue, null, ct);

        await stdout.WriteLineAsync(paused ? $"Paused queue '{queue}'." : $"Resumed queue '{queue}'.");
        return ExitSuccess;
    }

    private static async Task<int> RunQueueLimitAsync(
        PgBoltStore store, CliDb db, CliOptions options, TextWriter stdout, CancellationToken ct)
    {
        var queue = options.Queue!;
        string message;
        string details;

        switch (options.LimitMode)
        {
            case QueueLimitMode.Reset:
                await db.ResetQueueLimitAsync(queue, ct);
                message = $"Reset concurrency limit override for queue '{queue}'.";
                details = "reset";
                break;
            case QueueLimitMode.Unlimited:
                await db.SetQueueLimitAsync(queue, maxConcurrency: null, DefaultActor, ct);
                message = $"Set concurrency limit for queue '{queue}' to unlimited.";
                details = "unlimited";
                break;
            default:
                await db.SetQueueLimitAsync(queue, options.MaxConcurrency, DefaultActor, ct);
                message = $"Set concurrency limit for queue '{queue}' to {options.MaxConcurrency!.Value.ToString(CultureInfo.InvariantCulture)}.";
                details = options.MaxConcurrency.Value.ToString(CultureInfo.InvariantCulture);
                break;
        }

        await db.TryWriteAuditAsync(store, DefaultActor, "queue.limit", "queue", queue, details, ct);
        await stdout.WriteLineAsync(message);
        return ExitSuccess;
    }

    private static async Task<int> RunRateLimitAsync(
        PgBoltStore store, CliDb db, CliOptions options, TextWriter stdout, CancellationToken ct)
    {
        var queue = options.Queue!;
        if (options.ClearRateLimit)
        {
            await db.SetRateLimitAsync(queue, null, ct);
            await db.TryWriteAuditAsync(store, DefaultActor, "queue.rate_limit", "queue", queue, "clear", ct);
            await stdout.WriteLineAsync($"Cleared rate limit for queue '{queue}'.");
            return ExitSuccess;
        }

        await db.SetRateLimitAsync(queue, options.RateLimit, ct);
        var rateText = options.RateLimit!.Value.ToString(CultureInfo.InvariantCulture);
        await db.TryWriteAuditAsync(store, DefaultActor, "queue.rate_limit", "queue", queue, rateText, ct);
        await stdout.WriteLineAsync($"Set rate limit for queue '{queue}' to {rateText} jobs/s.");
        return ExitSuccess;
    }

    private static async Task<int> RunRecurringListAsync(CliDb db, TextWriter stdout, CancellationToken ct)
    {
        var rows = await db.ListRecurringAsync(ct);
        if (rows.Count == 0)
        {
            await stdout.WriteLineAsync("No recurring jobs.");
            return ExitSuccess;
        }

        await stdout.WriteLineAsync("ID\tTYPE\tCRON\tTZ\tPAUSED\tNEXT_FIRE_AT\tOWNER");
        foreach (var r in rows)
        {
            var next = r.NextFireAt?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture) ?? "-";
            var owner = r.Owner ?? "-";
            await stdout.WriteLineAsync($"{r.Id}\t{r.JobName}\t{r.Cron}\t{r.TimeZone}\t{r.Paused}\t{next}\t{owner}");
        }

        return ExitSuccess;
    }

    private static async Task<int> RunTriggerAsync(
        PgBoltStore store, CliDb db, CliOptions options, TextWriter stdout, TextWriter stderr, CancellationToken ct)
    {
        var id = options.TargetId!;
        var outcome = await db.TriggerRecurringAsync(id, ct);

        switch (outcome.Kind)
        {
            case TriggerOutcomeKind.NotFound:
                await stderr.WriteLineAsync($"Recurring job '{id}' not found.");
                return ExitError;
            case TriggerOutcomeKind.UnknownJobType:
                await stderr.WriteLineAsync($"Recurring job '{id}' references unknown job type '{outcome.Detail}'.");
                return ExitError;
            case TriggerOutcomeKind.Duplicate:
                await db.TryWriteAuditAsync(store, DefaultActor, "recurring.trigger", "recurring", id, "duplicate", ct);
                await stdout.WriteLineAsync($"Skipped recurring job '{id}' (overlap active in queue '{outcome.Detail}').");
                return ExitSuccess;
            default:
                await db.TryWriteAuditAsync(store, DefaultActor, "recurring.trigger", "recurring", id, $"job={outcome.JobId}", ct);
                await stdout.WriteLineAsync($"Triggered recurring job '{id}' as job {outcome.JobId} in queue '{outcome.Detail}'.");
                return ExitSuccess;
        }
    }

    private static async Task<int> RunRecPauseAsync(
        PgBoltStore store, CliDb db, CliOptions options, bool paused, TextWriter stdout, TextWriter stderr, CancellationToken ct)
    {
        var id = options.TargetId!;
        var actor = options.Actor ?? DefaultActor;
        var updated = await db.SetRecurringPausedAsync(id, paused, actor, ct);
        if (!updated)
        {
            await stderr.WriteLineAsync($"Recurring job '{id}' not found.");
            return ExitError;
        }

        var action = paused ? "recurring.pause" : "recurring.resume";
        await db.TryWriteAuditAsync(store, actor, action, "recurring", id, null, ct);

        await stdout.WriteLineAsync(paused ? $"Paused recurring job '{id}'." : $"Resumed recurring job '{id}'.");
        return ExitSuccess;
    }

    private static async Task<int> RunAuditListAsync(PgBoltStore store, CliOptions options, TextWriter stdout, CancellationToken ct)
    {
        var entries = await store.ListAuditLogsAsync(limit: options.Limit, ct: ct);
        if (entries.Count == 0)
        {
            await stdout.WriteLineAsync("No audit entries.");
            return ExitSuccess;
        }

        await stdout.WriteLineAsync("ID\tAT\tACTOR\tACTION\tTARGET\tDETAILS");
        foreach (var e in entries)
        {
            var at = e.At.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture);
            var target = e.TargetId is null ? e.TargetType : $"{e.TargetType}:{e.TargetId}";
            var details = e.Details ?? "-";
            await stdout.WriteLineAsync($"{e.Id}\t{at}\t{e.Actor}\t{e.Action}\t{target}\t{details}");
        }

        return ExitSuccess;
    }

    private static string FormatVersion(int? version) =>
        version?.ToString(CultureInfo.InvariantCulture) ?? "none";
}
