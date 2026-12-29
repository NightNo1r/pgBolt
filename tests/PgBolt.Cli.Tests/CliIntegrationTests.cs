using PgBolt.Postgres.Schema;
using PgBolt.Testing;

namespace PgBolt.Cli.Tests;

public sealed class CliIntegrationTests(PostgresFixture pg)
{
    private CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task MigrateAndStatus_UnmigratedThenMigrated()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct, migrate: false);

        var (unmigratedCode, unmigratedOut, _) = await InvokeAsync(["status", "--connection", db.ConnectionString, "--schema", db.Schema]);
        Assert.Equal(CliApp.ExitSuccess, unmigratedCode);
        Assert.Contains("Version: none", unmigratedOut, StringComparison.Ordinal);

        var (migrateCode, migrateOut, migrateErr) = await InvokeAsync(
            ["migrate", "--schema", db.Schema, "--lock-timeout", "5"],
            env: name => name == CliArgs.ConnectionEnvVar ? db.ConnectionString : null);

        Assert.Equal(CliApp.ExitSuccess, migrateCode);
        Assert.Equal(string.Empty, migrateErr);
        Assert.Contains($"Applied: {PgBoltMigrations.LatestVersion}", migrateOut, StringComparison.Ordinal);
        Assert.Contains($"Version: {PgBoltMigrations.LatestVersion}", migrateOut, StringComparison.Ordinal);

        // Re-running migrate is idempotent.
        var (secondCode, secondOut, _) = await InvokeAsync(["migrate", "-c", db.ConnectionString, "--schema", db.Schema]);
        Assert.Equal(CliApp.ExitSuccess, secondCode);
        Assert.Contains("Applied: 0", secondOut, StringComparison.Ordinal);

        var (statusCode, statusOut, _) = await InvokeAsync(["status", "-c", db.ConnectionString, "--schema", db.Schema]);
        Assert.Equal(CliApp.ExitSuccess, statusCode);
        Assert.Contains($"Version: {PgBoltMigrations.LatestVersion}", statusOut, StringComparison.Ordinal);
        Assert.Contains("Scheduled: 0", statusOut, StringComparison.Ordinal);
        Assert.Contains("Enqueued: 0", statusOut, StringComparison.Ordinal);
        Assert.Contains("Processing: 0", statusOut, StringComparison.Ordinal);
        Assert.Contains("Awaiting: 0", statusOut, StringComparison.Ordinal);
        Assert.Contains("Servers: 0", statusOut, StringComparison.Ordinal);
    }

    [Fact]
    public async Task QueueCommands_RoundTripAndAudit()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct, migrate: true);

        Assert.Equal(0, (await InvokeAsync(["queue", "pause", "emails", "-c", db.ConnectionString, "--schema", db.Schema])).Code);
        Assert.Equal(0, (await InvokeAsync(["queue", "limit", "emails", "8", "-c", db.ConnectionString, "--schema", db.Schema])).Code);
        Assert.Equal(0, (await InvokeAsync(["queue", "rate-limit", "emails", "12.5", "-c", db.ConnectionString, "--schema", db.Schema])).Code);

        var (listCode, listOut, _) = await InvokeAsync(["queue", "list", "-c", db.ConnectionString, "--schema", db.Schema]);
        Assert.Equal(CliApp.ExitSuccess, listCode);
        Assert.Contains("emails\tTrue\t8\t8\t-\t-\t12.5", listOut, StringComparison.Ordinal);

        Assert.Equal(0, (await InvokeAsync(["queue", "resume", "emails", "-c", db.ConnectionString, "--schema", db.Schema])).Code);
        Assert.Equal(0, (await InvokeAsync(["queue", "limit", "emails", "unlimited", "-c", db.ConnectionString, "--schema", db.Schema])).Code);
        Assert.Equal(0, (await InvokeAsync(["queue", "rate-limit", "emails", "clear", "-c", db.ConnectionString, "--schema", db.Schema])).Code);

        var (_, list2Out, _) = await InvokeAsync(["queue", "list", "-c", db.ConnectionString, "--schema", db.Schema]);
        Assert.Contains("emails\tFalse\tunlimited\tunlimited\t-\t-\t-", list2Out, StringComparison.Ordinal);

        Assert.Equal(0, (await InvokeAsync(["queue", "limit", "emails", "reset", "-c", db.ConnectionString, "--schema", db.Schema])).Code);

        var (auditCode, auditOut, _) = await InvokeAsync(["audit", "list", "-c", db.ConnectionString, "--schema", db.Schema, "--limit", "20"]);
        Assert.Equal(CliApp.ExitSuccess, auditCode);
        Assert.Contains("queue.pause", auditOut, StringComparison.Ordinal);
        Assert.Contains("queue.resume", auditOut, StringComparison.Ordinal);
        Assert.Contains("queue.limit", auditOut, StringComparison.Ordinal);
        Assert.Contains("queue.rate_limit", auditOut, StringComparison.Ordinal);
    }

    [Fact]
    public async Task DlqCommands_ListRequeueAndPurge()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct, migrate: true);

        var jobA = await SeedFailedJobAsync(db, "emails", "send_email");
        var jobB = await SeedFailedJobAsync(db, "billing", "charge_card");

        var (listCode, listOut, _) = await InvokeAsync(
            ["dlq", "list", "-c", db.ConnectionString, "--schema", db.Schema, "--queue", "emails", "--limit", "10"]);
        Assert.Equal(CliApp.ExitSuccess, listCode);
        Assert.Contains(jobA.ToString(), listOut, StringComparison.Ordinal);
        Assert.DoesNotContain(jobB.ToString(), listOut, StringComparison.Ordinal);

        var (requeueCode, requeueOut, _) = await InvokeAsync(
            ["dlq", "requeue", "-c", db.ConnectionString, "--schema", db.Schema, "--queue", "emails", "--type", "send_email"]);
        Assert.Equal(CliApp.ExitSuccess, requeueCode);
        Assert.Contains("Requeued: 1", requeueOut, StringComparison.Ordinal);
        Assert.Equal(0, await db.ScalarAsync<short>("SELECT state FROM {schema}.jobs WHERE id = @id", ("id", jobA)));
        Assert.Equal(1L, await db.ScalarAsync<long>("SELECT count(*) FROM {schema}.queue WHERE job_id = @id", ("id", jobA)));

        var (purgeCode, purgeOut, _) = await InvokeAsync(
            ["dlq", "purge", "-c", db.ConnectionString, "--schema", db.Schema, "--queue", "billing", "--limit", "10"]);
        Assert.Equal(CliApp.ExitSuccess, purgeCode);
        Assert.Contains("Purged: 1", purgeOut, StringComparison.Ordinal);
        Assert.Equal(0L, await db.ScalarAsync<long>("SELECT count(*) FROM {schema}.jobs WHERE id = @id", ("id", jobB)));
    }

    [Fact]
    public async Task RecurringCommands_ListPauseResumeAndTrigger()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct, migrate: true);

        await db.ExecAsync("""
            INSERT INTO {schema}.job_types (name, args_schema, default_queue, default_max_attempts, default_priority, published_by, last_seen_at)
            VALUES ('cleanup', '{}'::jsonb, 'default', 3, 0, 'test', now());

            INSERT INTO {schema}.recurring_jobs
                (id, type, args, cron, time_zone, misfire, catch_up_window, overlap, created_at, updated_at)
            VALUES
                ('nightly', 'cleanup', '{"days":7}'::jsonb, '0 2 * * *', 'UTC', 0, interval '1 day', 0, now(), now());
            """);

        var (listCode, listOut, _) = await InvokeAsync(["recurring", "list", "-c", db.ConnectionString, "--schema", db.Schema]);
        Assert.Equal(CliApp.ExitSuccess, listCode);
        Assert.Contains("nightly\tcleanup\t0 2 * * *\tUTC\tFalse", listOut, StringComparison.Ordinal);

        var (pauseCode, _, _) = await InvokeAsync(
            ["recurring", "pause", "nightly", "--by", "oncall", "-c", db.ConnectionString, "--schema", db.Schema]);
        Assert.Equal(CliApp.ExitSuccess, pauseCode);
        Assert.True(await db.ScalarAsync<bool>("SELECT paused FROM {schema}.recurring_jobs WHERE id = 'nightly'"));
        Assert.Equal("oncall", await db.ScalarAsync<string>("SELECT paused_by FROM {schema}.recurring_jobs WHERE id = 'nightly'"));

        var (resumeCode, _, _) = await InvokeAsync(
            ["recurring", "resume", "nightly", "--by", "oncall", "-c", db.ConnectionString, "--schema", db.Schema]);
        Assert.Equal(CliApp.ExitSuccess, resumeCode);
        Assert.False(await db.ScalarAsync<bool>("SELECT paused FROM {schema}.recurring_jobs WHERE id = 'nightly'"));

        var (trigCode, trigOut, _) = await InvokeAsync(["recurring", "trigger", "nightly", "-c", db.ConnectionString, "--schema", db.Schema]);
        Assert.Equal(CliApp.ExitSuccess, trigCode);
        Assert.Contains("Triggered recurring job 'nightly'", trigOut, StringComparison.Ordinal);

        // Second trigger while active with OverlapPolicy.Skip reports duplicate without error.
        var (dupCode, dupOut, _) = await InvokeAsync(["recurring", "trigger", "nightly", "-c", db.ConnectionString, "--schema", db.Schema]);
        Assert.Equal(CliApp.ExitSuccess, dupCode);
        Assert.Contains("Skipped recurring job 'nightly'", dupOut, StringComparison.Ordinal);

        var (missingCode, _, missingErr) = await InvokeAsync(["recurring", "trigger", "missing", "-c", db.ConnectionString, "--schema", db.Schema]);
        Assert.Equal(CliApp.ExitError, missingCode);
        Assert.Contains("not found", missingErr, StringComparison.Ordinal);
    }

    private static async Task<Guid> SeedFailedJobAsync(TestDb db, string queue, string type)
    {
        var id = Guid.CreateVersion7();
        await db.ExecAsync("""
            INSERT INTO {schema}.jobs (id, type, queue, priority, args, state, attempt, max_attempts, created_at, finished_at)
            VALUES (@id, @type, @queue, 0, '{}'::jsonb, 3, 3, 3, now(), now());

            INSERT INTO {schema}.job_events (job_id, at, kind, attempt, message)
            VALUES (@id, now(), 2, 3, 'boom');
            """, ("id", id), ("type", type), ("queue", queue));
        return id;
    }

    private async Task<(int Code, string Stdout, string Stderr)> InvokeAsync(
        string[] args,
        Func<string, string?>? env = null)
    {
        using var stdout = new StringWriter();
        using var stderr = new StringWriter();
        var code = await CliApp.RunAsync(args, stdout, stderr, env ?? (_ => null), Ct);
        return (code, stdout.ToString(), stderr.ToString());
    }
}
