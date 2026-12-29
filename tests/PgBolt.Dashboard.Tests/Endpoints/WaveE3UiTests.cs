using System.Net;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using PgBolt.Dashboard.Tests.Support;
using PgBolt.Dashboard.Views;
using PgBolt.Postgres.Storage;
using PgBolt.Testing;

namespace PgBolt.Dashboard.Tests.Endpoints;

public sealed class WaveE3UiTests(PostgresFixture pg)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static PgBoltStore Core(DashboardHost host) => host.Services.GetRequiredService<PgBoltStore>();

    private static IJobClient Client(DashboardHost host) => host.Services.GetRequiredService<IJobClient>();

    [Fact]
    public async Task JobCard_redacts_cancel_reason_and_renders_progress_when_present()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await DashboardHost.StartAsync(
            db,
            dashboard: o => o.HideExceptionStackTraces = true,
            builder: b => b.Services.AddSingleton<IJobArgsRedactor>(new CancelRedactor()));

        await Core(host).PublishJobTypesAsync([new JobTypeRecord("ui.job", """{"type":"object"}""", "default", 3, 0, null)], "tests", Ct);
        var id = (await Client(host).EnqueueAsync("ui.job", JsonDocument.Parse("{}").RootElement,
            new EnqueueOptions { Delay = TimeSpan.FromHours(1) }, Ct)).Id!.Value.Value;
        await db.ExecAsync("UPDATE {schema}.jobs SET progress = 65, progress_message = 'secret-progress' WHERE id = @id", ("id", id));
        await Client(host).CancelAsync(new JobId(id), "super-secret-cancel", Ct);

        using var resp = await host.GetAsync($"/pgbolt/jobs/{id}");
        Assert.Equal(HttpStatusCode.OK, resp.StatusCode);
        var html = await resp.Content.ReadAsStringAsync(Ct);
        Assert.DoesNotContain("super-secret-cancel", html, StringComparison.Ordinal);
        Assert.DoesNotContain("secret-progress", html, StringComparison.Ordinal);
        Assert.Contains("<progress value=\"65\" max=\"100\"></progress> 65%", html, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Queues_pause_resume_preserves_concurrency_override_and_sets_cluster_rate_limit()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await db.ExecAsync("INSERT INTO {schema}.queue_stats VALUES ('work', 0, 0, 0, 0, now())");
        await using var host = await DashboardHost.StartAsync(db);
        var settings = host.Services.GetRequiredService<IQueueSettingsManager>();
        await settings.SetConcurrencyOverrideAsync("work", 7, "seed", Ct);

        using var pause = await host.PostAsync("/pgbolt/actions/queues/pause?queue=work", [new("op", "pause")]);
        Assert.Equal(HttpStatusCode.OK, pause.StatusCode);
        var afterPause = (await settings.GetAsync("work", Ct))!;
        Assert.True(afterPause.ExplicitlyPaused);
        Assert.Equal(7, afterPause.OverrideMaxConcurrency);
        Assert.True(afterPause.Paused);

        using var rate = await host.PostAsync("/pgbolt/actions/queues/rate-limit?queue=work", [new("op", "set"), new("value", "4.5")]);
        Assert.Equal(HttpStatusCode.OK, rate.StatusCode);
        var rateHtml = await rate.Content.ReadAsStringAsync(Ct);
        Assert.Contains("4.5/s", rateHtml, StringComparison.Ordinal);

        using var resume = await host.PostAsync("/pgbolt/actions/queues/pause?queue=work", [new("op", "resume")]);
        Assert.Equal(HttpStatusCode.OK, resume.StatusCode);
        var afterResume = (await settings.GetAsync("work", Ct))!;
        Assert.False(afterResume.ExplicitlyPaused);
        Assert.Equal(7, afterResume.OverrideMaxConcurrency);

        using var clear = await host.PostAsync("/pgbolt/actions/queues/rate-limit?queue=work", [new("op", "clear")]);
        Assert.Equal(HttpStatusCode.OK, clear.StatusCode);
        Assert.Null((await settings.GetAsync("work", Ct))!.ClusterMaxJobsPerSecond);
    }

    [Fact]
    public async Task Action_endpoints_reject_oversized_form_body()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await DashboardHost.StartAsync(db, o => o.MaxEnqueueBodyBytes = 1024);
        await Core(host).PublishJobTypesAsync([new JobTypeRecord("ui.big", """{"type":"object"}""", "default", 3, 0, null)], "tests", Ct);
        var id = (await Client(host).EnqueueAsync("ui.big", JsonDocument.Parse("{}").RootElement,
            new EnqueueOptions { Delay = TimeSpan.FromHours(1) }, Ct)).Id!.Value.Value;

        using var resp = await host.PostAsync($"/pgbolt/actions/jobs/{id}/cancel", [new("reason", new string('x', 2048))]);
        Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode);
    }

    [Fact]
    public async Task Action_endpoints_reschedule_delete_purge_and_audit_page_work()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await DashboardHost.StartAsync(db);
        await Core(host).PublishJobTypesAsync([new JobTypeRecord("ui.act", """{"type":"object"}""", "default", 1, 0, null)], "tests", Ct);

        var sched = (await Client(host).EnqueueAsync("ui.act", JsonDocument.Parse("{}").RootElement,
            new EnqueueOptions { Delay = TimeSpan.FromHours(2) }, Ct)).Id!.Value.Value;
        using var resched = await host.PostAsync($"/pgbolt/actions/jobs/{sched}/reschedule?view=card", [new("runAt", "600")]);
        Assert.Equal(HttpStatusCode.OK, resched.StatusCode);

        using var cancel = await host.PostAsync($"/pgbolt/actions/jobs/{sched}/cancel?view=row", []);
        Assert.Equal(HttpStatusCode.OK, cancel.StatusCode);

        using var del = await host.PostAsync($"/pgbolt/actions/jobs/{sched}/delete?view=row", []);
        Assert.Equal(HttpStatusCode.OK, del.StatusCode);
        Assert.Equal("", await del.Content.ReadAsStringAsync(Ct));
        Assert.Null(await Client(host).GetAsync(new JobId(sched), Ct));

        var failed = (await Client(host).EnqueueAsync("ui.act", JsonDocument.Parse("{}").RootElement, ct: Ct)).Id!.Value.Value;
        var leased = await new JobSeeder(db, Core(host)).LeaseAsync();
        Assert.Equal(failed, leased.Id);
        await Core(host).FailAsync(leased.Id, leased.LeaseId, Guid.NewGuid(), JobEventKind.Failed, "err", null, Ct);

        using var purge = await host.PostAsync("/pgbolt/actions/jobs/failed/purge", [new("type", "ui.act")]);
        Assert.Equal(HttpStatusCode.OK, purge.StatusCode);
        Assert.Null(await Client(host).GetAsync(new JobId(failed), Ct));

        using var auditPage = await host.GetAsync("/pgbolt/audit");
        Assert.Equal(HttpStatusCode.OK, auditPage.StatusCode);
        var html = await auditPage.Content.ReadAsStringAsync(Ct);
        Assert.Contains("href=\"audit\"", html, StringComparison.Ordinal);
        Assert.Contains("job.reschedule", html, StringComparison.Ordinal);
        Assert.Contains("job.delete", html, StringComparison.Ordinal);
        Assert.Contains("job.purge_failed", html, StringComparison.Ordinal);
    }

    [Fact]
    public async Task BatchState_Building_badge_renders_in_english_and_russian()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using (var enHost = await DashboardHost.StartAsync(db, o => o.Language = DashboardLanguage.English))
        {
            var batch = await Client(enHost).CreateOpenBatchAsync(ct: Ct);
            using var resp = await enHost.GetAsync($"/pgbolt/batches/{batch.Value}");
            Assert.Contains("Building", await resp.Content.ReadAsStringAsync(Ct), StringComparison.Ordinal);
        }

        await using (var ruHost = await DashboardHost.StartAsync(db, o => o.Language = DashboardLanguage.Russian))
        {
            var batch = await Client(ruHost).CreateOpenBatchAsync(ct: Ct);
            using var resp = await ruHost.GetAsync($"/pgbolt/batches/{batch.Value}");
            Assert.Contains("Сборка", await resp.Content.ReadAsStringAsync(Ct), StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Default_search_window_bounds_terminal_lists_and_recurring_runs()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await DashboardHost.StartAsync(db, o => o.DefaultSearchWindowDays = 7);
        var store = host.Services.GetRequiredService<PgBolt.Dashboard.Data.DashboardStore>();
        var sqls = new List<string>();
        store.OnStatement = (sql, _, _) =>
        {
            sqls.Add(sql);
            return Task.CompletedTask;
        };

        await store.ListJobsAsync(JobState.Failed, null, null, null, Ct);
        await store.ListRecurringRunsAsync("daily-report", null, Ct);

        Assert.Contains("@from::timestamptz IS NULL OR e.at >= @from", sqls[0], StringComparison.Ordinal);
        Assert.Contains("j.id >= @from_id", sqls[1], StringComparison.Ordinal);
    }

    [Fact]
    public async Task Rate_limiter_returns_429_on_dashboard_post_endpoints()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await DashboardHost.StartAsync(db, o => o.MaxMutationsPerMinute = 1);

        using var first = await host.PostAsync("/pgbolt/actions/queues/cache/reset", []);
        using var second = await host.PostAsync("/pgbolt/actions/queues/cache/reset", []);

        Assert.Equal(HttpStatusCode.OK, first.StatusCode);
        Assert.Equal(HttpStatusCode.TooManyRequests, second.StatusCode);
        Assert.NotNull(second.Headers.RetryAfter?.Delta);
    }

    [Fact]
    public async Task Audit_page_redacts_details_with_redactor_fail_closed()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await db.ExecAsync(
            "INSERT INTO {schema}.audit_log (actor, action, target_type, target_id, details) VALUES ('op', 'act', 'job', '1', 'super-secret-cancel')");

        await using (var host = await DashboardHost.StartAsync(db,
            builder: b => b.Services.AddSingleton<IJobArgsRedactor>(new CancelRedactor())))
        {
            using var resp = await host.GetAsync("/pgbolt/audit");
            Assert.Equal(HttpStatusCode.OK, resp.StatusCode);
            var html = await resp.Content.ReadAsStringAsync(Ct);
            Assert.DoesNotContain("super-secret-cancel", html, StringComparison.Ordinal);
            Assert.Contains("[MASKED]", html, StringComparison.Ordinal);
        }

        await using (var failingHost = await DashboardHost.StartAsync(db,
            builder: b => b.Services.AddSingleton<IJobArgsRedactor>(new ThrowingRedactor())))
        {
            using var resp = await failingHost.GetAsync("/pgbolt/audit");
            Assert.Equal(HttpStatusCode.OK, resp.StatusCode);
            var html = await resp.Content.ReadAsStringAsync(Ct);
            Assert.DoesNotContain("super-secret-cancel", html, StringComparison.Ordinal);
            Assert.Contains("[hidden]", html, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Action_reschedule_rejects_overflow_delay_with_400()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await DashboardHost.StartAsync(db);
        var id = Guid.CreateVersion7();

        using var resp = await host.PostAsync($"/pgbolt/actions/jobs/{id}/reschedule?view=card", [new("delay", "1e20")]);
        Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode);
    }

    private sealed class ThrowingRedactor : IJobArgsRedactor
    {
        public string RedactArgs(string jobType, string argsJson) => throw new InvalidOperationException("boom");
        public string RedactException(string jobType, string exceptionText) => throw new InvalidOperationException("boom");
    }

    private sealed class CancelRedactor : IJobArgsRedactor
    {
        public string RedactArgs(string jobType, string argsJson) => argsJson;
        public string RedactException(string jobType, string exceptionText) =>
            exceptionText.Replace("super-secret-cancel", "[MASKED]", StringComparison.Ordinal);
    }
}
