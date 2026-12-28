using System.Net;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using PgBolt.Dashboard.Tests.Support;
using PgBolt.Postgres;
using PgBolt.Postgres.Storage;
using PgBolt.Testing;

namespace PgBolt.Dashboard.Tests.Endpoints;

public sealed class AdminApiTests(PostgresFixture pg)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static PgBoltStore Core(DashboardHost host) => host.Services.GetRequiredService<PgBoltStore>();

    private static IJobClient Client(DashboardHost host) => host.Services.GetRequiredService<IJobClient>();

    private static Task<DashboardHost> StartApiAsync(
        TestDb db,
        Action<PgBoltDashboardOptions>? dashboard = null,
        Action<WebApplicationBuilder>? builder = null) =>
        DashboardHost.StartAsync(
            db,
            dashboard,
            builder,
            map: app =>
            {
                app.MapPgBoltDashboard();
                return app.MapPgBoltAdminApi();
            });

    private static async Task<JsonDocument> ReadJsonAsync(HttpResponseMessage response)
    {
        var text = await response.Content.ReadAsStringAsync(Ct);
        return JsonDocument.Parse(text);
    }

    private static StringContent JsonBody(string json) => new(json, Encoding.UTF8, "application/json");

    [Fact]
    public async Task Overview_and_queues_return_json_with_security_and_no_store_headers()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await db.ExecAsync("INSERT INTO {schema}.queue_stats VALUES ('alpha', 1, 2, 3, 4, now())");
        await using var host = await StartApiAsync(db);

        using var overview = await host.Client.GetAsync("/pgbolt/api/overview", Ct);
        Assert.Equal(HttpStatusCode.OK, overview.StatusCode);
        Assert.Equal("application/json", overview.Content.Headers.ContentType?.MediaType);
        Assert.True(overview.Headers.CacheControl?.NoStore);
        Assert.Equal("nosniff", overview.Headers.GetValues("X-Content-Type-Options").Single());
        Assert.Equal("DENY", overview.Headers.GetValues("X-Frame-Options").Single());

        using var ovDoc = await ReadJsonAsync(overview);
        Assert.Equal(1, ovDoc.RootElement.GetProperty("totals").GetProperty("scheduled").GetInt64());
        Assert.Equal(2, ovDoc.RootElement.GetProperty("totals").GetProperty("enqueued").GetInt64());

        using var queues = await host.Client.GetAsync("/pgbolt/api/queues", Ct);
        Assert.Equal(HttpStatusCode.OK, queues.StatusCode);
        using var qDoc = await ReadJsonAsync(queues);
        var q = Assert.Single(qDoc.RootElement.EnumerateArray());
        Assert.Equal("alpha", q.GetProperty("name").GetString());
    }

    [Fact]
    public async Task Queue_pause_resume_and_rate_limit_mutate_and_persist_audit_log()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await StartApiAsync(db);

        using var pause = await host.Client.PostAsync("/pgbolt/api/queues/emails/pause", content: null, Ct);
        Assert.Equal(HttpStatusCode.OK, pause.StatusCode);

        using var rate = await host.Client.PutAsync("/pgbolt/api/queues/emails/rate-limit", JsonBody("""{"maxJobsPerSecond":12.5}"""), Ct);
        Assert.Equal(HttpStatusCode.OK, rate.StatusCode);

        var settings = await host.Services.GetRequiredService<IQueueSettingsManager>().GetAsync("emails", Ct);
        Assert.NotNull(settings);
        Assert.True(settings.ExplicitlyPaused);
        Assert.Equal(12.5, settings.ClusterMaxJobsPerSecond);

        using var resume = await host.Client.PostAsync("/pgbolt/api/queues/emails/resume", content: null, Ct);
        Assert.Equal(HttpStatusCode.OK, resume.StatusCode);
        settings = await host.Services.GetRequiredService<IQueueSettingsManager>().GetAsync("emails", Ct);
        Assert.False(settings!.ExplicitlyPaused);

        using var audit = await host.Client.GetAsync("/pgbolt/api/audit?targetType=queue&targetId=emails", Ct);
        Assert.Equal(HttpStatusCode.OK, audit.StatusCode);
        using var auditDoc = await ReadJsonAsync(audit);
        var actions = auditDoc.RootElement.GetProperty("items").EnumerateArray()
            .Select(e => e.GetProperty("action").GetString())
            .ToList();
        Assert.Contains("api.queue.pause", actions);
        Assert.Contains("api.queue.rate_limit", actions);
        Assert.Contains("api.queue.resume", actions);
    }

    [Fact]
    public async Task Job_get_redacts_args_headers_cancel_reason_progress_message_and_events()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await StartApiAsync(
            db,
            dashboard: o =>
            {
                o.HideJobArgs = true;
                o.HideExceptionStackTraces = true;
            },
            builder: b => b.Services.AddSingleton<IJobArgsRedactor>(new TokenRedactor()));

        await Core(host).PublishJobTypesAsync([new JobTypeRecord("api.secret", """{"type":"object"}""", "default", 3, 0, null)], "tests", Ct);
        var enqueued = await Client(host).EnqueueAsync(
            "api.secret",
            JsonDocument.Parse("""{"token":"secret-arg"}""").RootElement,
            new EnqueueOptions { Delay = TimeSpan.FromHours(1), Headers = new Dictionary<string, string> { ["auth"] = "bearer-secret" } },
            Ct);
        var id = enqueued.Id!.Value.Value;
        await db.ExecAsync("UPDATE {schema}.jobs SET progress = 42, progress_message = 'secret-progress' WHERE id = @id", ("id", id));
        await Client(host).CancelAsync(new JobId(id), "secret-cancel-reason", Ct);

        using var resp = await host.Client.GetAsync($"/pgbolt/api/jobs/{id}", Ct);
        Assert.Equal(HttpStatusCode.OK, resp.StatusCode);
        var body = await resp.Content.ReadAsStringAsync(Ct);
        Assert.DoesNotContain("secret-arg", body, StringComparison.Ordinal);
        Assert.DoesNotContain("bearer-secret", body, StringComparison.Ordinal);
        Assert.DoesNotContain("secret-progress", body, StringComparison.Ordinal);
        Assert.DoesNotContain("secret-cancel-reason", body, StringComparison.Ordinal);
        Assert.Contains("[hidden]", body, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Job_lifecycle_requeue_cancel_reschedule_delete_and_purge_failed()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await StartApiAsync(db);
        await Core(host).PublishJobTypesAsync([new JobTypeRecord("api.job", """{"type":"object"}""", "default", 1, 0, null)], "tests", Ct);

        var sched = (await Client(host).EnqueueAsync("api.job", JsonDocument.Parse("{}").RootElement,
            new EnqueueOptions { Delay = TimeSpan.FromHours(2) }, Ct)).Id!.Value.Value;

        using var reschedule = await host.Client.PostAsync($"/pgbolt/api/jobs/{sched}/reschedule",
            JsonBody("""{"delaySeconds":300}"""), Ct);
        Assert.Equal(HttpStatusCode.OK, reschedule.StatusCode);

        using var cancel = await host.Client.PostAsync($"/pgbolt/api/jobs/{sched}/cancel",
            JsonBody("""{"reason":"operator stop"}"""), Ct);
        Assert.Equal(HttpStatusCode.OK, cancel.StatusCode);

        using var requeue = await host.Client.PostAsync($"/pgbolt/api/jobs/{sched}/requeue", content: null, Ct);
        Assert.Equal(HttpStatusCode.OK, requeue.StatusCode);

        // Lease and fail the job, then test purge failed and delete.
        var leased = await new JobSeeder(db, Core(host)).LeaseAsync();
        await Core(host).FailAsync(leased.Id, leased.LeaseId, Guid.NewGuid(), JobEventKind.Failed, "boom", null, Ct);

        using var failedList = await host.Client.GetAsync("/pgbolt/api/jobs/failed?limit=10", Ct);
        Assert.Equal(HttpStatusCode.OK, failedList.StatusCode);
        using var failedDoc = await ReadJsonAsync(failedList);
        Assert.Single(failedDoc.RootElement.GetProperty("items").EnumerateArray());

        using var purge = await host.Client.PostAsync("/pgbolt/api/jobs/failed/purge", JsonBody("""{"type":"api.job","limit":10}"""), Ct);
        Assert.Equal(HttpStatusCode.OK, purge.StatusCode);
        using var purgeDoc = await ReadJsonAsync(purge);
        Assert.Equal(1, purgeDoc.RootElement.GetProperty("count").GetInt32());

        var cancelled = (await Client(host).EnqueueAsync("api.job", JsonDocument.Parse("{}").RootElement,
            new EnqueueOptions { Delay = TimeSpan.FromHours(1) }, Ct)).Id!.Value.Value;
        await Client(host).CancelAsync(new JobId(cancelled), "gone", Ct);

        using var del = await host.Client.DeleteAsync($"/pgbolt/api/jobs/{cancelled}", Ct);
        Assert.Equal(HttpStatusCode.OK, del.StatusCode);
        Assert.Null(await Client(host).GetAsync(new JobId(cancelled), Ct));
    }

    [Fact]
    public async Task Failed_jobs_list_supports_batch_id_filter()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await StartApiAsync(db);
        var batchId = Guid.CreateVersion7();
        var otherBatchId = Guid.CreateVersion7();
        var inBatch = (await new JobSeeder(db, Core(host)).SeedJobsAsync(1, "api.job", "default", 3, "none"))[0];
        var other = (await new JobSeeder(db, Core(host)).SeedJobsAsync(1, "api.job", "default", 3, "none"))[0];
        await db.ExecAsync("UPDATE {schema}.jobs SET batch_id = @b WHERE id = @id", ("b", batchId), ("id", inBatch));
        await db.ExecAsync("UPDATE {schema}.jobs SET batch_id = @b WHERE id = @id", ("b", otherBatchId), ("id", other));

        using var resp = await host.Client.GetAsync($"/pgbolt/api/jobs/failed?batchId={batchId}", Ct);
        Assert.Equal(HttpStatusCode.OK, resp.StatusCode);
        using var doc = await ReadJsonAsync(resp);
        var item = Assert.Single(doc.RootElement.GetProperty("items").EnumerateArray());
        Assert.Equal(inBatch, item.GetProperty("id").GetGuid());
    }

    [Fact]
    public async Task Batch_get_and_recurring_endpoints_work()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await StartApiAsync(db);
        await Core(host).PublishJobTypesAsync([new JobTypeRecord("api.rec", """{"type":"object"}""", "default", 3, 0, null)], "tests", Ct);

        var batchId = await Client(host).CreateOpenBatchAsync(ct: Ct);
        using var batchResp = await host.Client.GetAsync($"/pgbolt/api/batches/{batchId.Value}", Ct);
        Assert.Equal(HttpStatusCode.OK, batchResp.StatusCode);
        using var batchDoc = await ReadJsonAsync(batchResp);
        Assert.Equal("Building", batchDoc.RootElement.GetProperty("state").GetString());

        await host.Services.GetRequiredService<IRecurringJobManager>().AddOrUpdateAsync(
            "rec-1", "api.rec", "*/5 * * * *", JsonDocument.Parse("{}").RootElement, ct: Ct);

        using var list = await host.Client.GetAsync("/pgbolt/api/recurring", Ct);
        Assert.Equal(HttpStatusCode.OK, list.StatusCode);
        using var listDoc = await ReadJsonAsync(list);
        Assert.Single(listDoc.RootElement.GetProperty("items").EnumerateArray());

        using var pause = await host.Client.PostAsync("/pgbolt/api/recurring/rec-1/pause", null, Ct);
        Assert.Equal(HttpStatusCode.OK, pause.StatusCode);
        using var resume = await host.Client.PostAsync("/pgbolt/api/recurring/rec-1/resume", null, Ct);
        Assert.Equal(HttpStatusCode.OK, resume.StatusCode);
        using var trigger = await host.Client.PostAsync("/pgbolt/api/recurring/rec-1/trigger", null, Ct);
        Assert.Equal(HttpStatusCode.OK, trigger.StatusCode);
    }

    [Fact]
    public async Task Cookie_request_enforces_same_origin_csrf_while_bearer_request_does_not()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await StartApiAsync(db);

        // Non-cookie request without HX-Request or Origin succeeds.
        using var bearerReq = new HttpRequestMessage(HttpMethod.Post, "/pgbolt/api/queues/q1/pause");
        bearerReq.Headers.Add("Authorization", "Bearer test-token");
        using var bearerResp = await host.Client.SendAsync(bearerReq, Ct);
        Assert.Equal(HttpStatusCode.OK, bearerResp.StatusCode);

        // Cookie request without Origin/Sec-Fetch-Site is rejected with 403.
        using var cookieBad = new HttpRequestMessage(HttpMethod.Post, "/pgbolt/api/queues/q1/pause");
        cookieBad.Headers.Add("Cookie", "session=abc");
        using var cookieBadResp = await host.Client.SendAsync(cookieBad, Ct);
        Assert.Equal(HttpStatusCode.Forbidden, cookieBadResp.StatusCode);

        // Cookie request with cross-site Sec-Fetch-Site is rejected with 403.
        using var cookieCross = new HttpRequestMessage(HttpMethod.Post, "/pgbolt/api/queues/q1/pause");
        cookieCross.Headers.Add("Cookie", "session=abc");
        cookieCross.Headers.Add("Sec-Fetch-Site", "cross-site");
        using var cookieCrossResp = await host.Client.SendAsync(cookieCross, Ct);
        Assert.Equal(HttpStatusCode.Forbidden, cookieCrossResp.StatusCode);

        // Cookie request with same-origin Sec-Fetch-Site succeeds.
        using var cookieGood = new HttpRequestMessage(HttpMethod.Post, "/pgbolt/api/queues/q1/pause");
        cookieGood.Headers.Add("Cookie", "session=abc");
        cookieGood.Headers.Add("Sec-Fetch-Site", "same-origin");
        using var cookieGoodResp = await host.Client.SendAsync(cookieGood, Ct);
        Assert.Equal(HttpStatusCode.OK, cookieGoodResp.StatusCode);
    }

    [Fact]
    public async Task Rbac_policy_returns_403_json_for_unauthorized_operator()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await StartApiAsync(
            db,
            dashboard: o => o.QueueSettingsPolicy = "QueueAdmins",
            builder: b => TestAuthentication.Add(b.Services, a => a.AddPolicy("QueueAdmins", p => p.RequireRole("admin"))));

        using var denied = new HttpRequestMessage(HttpMethod.Post, "/pgbolt/api/queues/q1/pause");
        denied.Headers.Add(TestAuthentication.UserHeader, "viewer");
        using var deniedResp = await host.Client.SendAsync(denied, Ct);
        Assert.Equal(HttpStatusCode.Forbidden, deniedResp.StatusCode);
        Assert.Equal("application/json", deniedResp.Content.Headers.ContentType?.MediaType);

        using var allowed = new HttpRequestMessage(HttpMethod.Post, "/pgbolt/api/queues/q1/pause");
        allowed.Headers.Add(TestAuthentication.UserHeader, "admin-user");
        allowed.Headers.Add(TestAuthentication.RolesHeader, "admin");
        using var allowedResp = await host.Client.SendAsync(allowed, Ct);
        Assert.Equal(HttpStatusCode.OK, allowedResp.StatusCode);
    }

    [Fact]
    public async Task Rate_limit_returns_429_with_retry_after_header()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await StartApiAsync(db, o => o.MaxMutationsPerMinute = 2);

        using var r1 = await host.Client.PostAsync("/pgbolt/api/queues/q1/pause", null, Ct);
        using var r2 = await host.Client.PostAsync("/pgbolt/api/queues/q1/resume", null, Ct);
        using var r3 = await host.Client.PostAsync("/pgbolt/api/queues/q1/pause", null, Ct);

        Assert.Equal(HttpStatusCode.OK, r1.StatusCode);
        Assert.Equal(HttpStatusCode.OK, r2.StatusCode);
        Assert.Equal(HttpStatusCode.TooManyRequests, r3.StatusCode);
        Assert.NotNull(r3.Headers.RetryAfter?.Delta);
    }

    [Fact]
    public async Task Recurring_and_audit_redact_secrets_when_configured()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using (var host = await StartApiAsync(
            db,
            builder: b => b.Services.AddSingleton<IJobArgsRedactor>(new TokenRedactor())))
        {
            await Core(host).PublishJobTypesAsync([new JobTypeRecord("api.rec", """{"type":"object"}""", "default", 3, 0, null)], "tests", Ct);
            await host.Services.GetRequiredService<IRecurringJobManager>().AddOrUpdateAsync(
                "rec-secret", "api.rec", "*/5 * * * *", JsonDocument.Parse("{}").RootElement, ct: Ct);
            await db.ExecAsync("UPDATE {schema}.recurring_jobs SET last_error = 'boom secret-cancel-reason' WHERE id = 'rec-secret'");
            await db.ExecAsync(
                "INSERT INTO {schema}.audit_log (actor, action, target_type, target_id, details) VALUES ('op', 'act', 'job', '1', 'has secret-cancel-reason')");

            using var rec = await host.Client.GetAsync("/pgbolt/api/recurring", Ct);
            Assert.Equal(HttpStatusCode.OK, rec.StatusCode);
            var recBody = await rec.Content.ReadAsStringAsync(Ct);
            Assert.DoesNotContain("secret-cancel-reason", recBody, StringComparison.Ordinal);
            Assert.Contains("[MASKED]", recBody, StringComparison.Ordinal);

            using var audit = await host.Client.GetAsync("/pgbolt/api/audit", Ct);
            Assert.Equal(HttpStatusCode.OK, audit.StatusCode);
            var auditBody = await audit.Content.ReadAsStringAsync(Ct);
            Assert.DoesNotContain("secret-cancel-reason", auditBody, StringComparison.Ordinal);
            Assert.Contains("[MASKED]", auditBody, StringComparison.Ordinal);
        }

        await using (var hiddenHost = await StartApiAsync(db, dashboard: o => o.HideExceptionStackTraces = true))
        {
            using var recHidden = await hiddenHost.Client.GetAsync("/pgbolt/api/recurring", Ct);
            Assert.Equal(HttpStatusCode.OK, recHidden.StatusCode);
            var recHiddenBody = await recHidden.Content.ReadAsStringAsync(Ct);
            Assert.DoesNotContain("secret-cancel-reason", recHiddenBody, StringComparison.Ordinal);
            Assert.Contains("[hidden]", recHiddenBody, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Reschedule_rejects_overflow_delay_seconds_with_400()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await StartApiAsync(db);
        var id = Guid.CreateVersion7();

        using var resp = await host.Client.PostAsync($"/pgbolt/api/jobs/{id}/reschedule",
            JsonBody("""{"delaySeconds":1e20}"""), Ct);

        Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode);
        Assert.Equal("application/json", resp.Content.Headers.ContentType?.MediaType);
        using var doc = await ReadJsonAsync(resp);
        Assert.False(string.IsNullOrEmpty(doc.RootElement.GetProperty("error").GetString()));
    }

    [Fact]
    public async Task Error_filter_maps_bad_data_npgsql_and_unexpected_errors_to_json()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        var id = Guid.CreateVersion7();

        await using (var badDataHost = await StartApiAsync(db,
            builder: b => DelegatingJobClient.Replace(b, inner => new ThrowingJobClient(inner, new InvalidDataException("bad payload")))))
        {
            using var resp = await badDataHost.Client.GetAsync($"/pgbolt/api/jobs/{id}", Ct);
            Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode);
            Assert.Equal("application/json", resp.Content.Headers.ContentType?.MediaType);
            using var doc = await ReadJsonAsync(resp);
            Assert.Equal("bad payload", doc.RootElement.GetProperty("error").GetString());
        }

        await using (var jsonHost = await StartApiAsync(db,
            builder: b => DelegatingJobClient.Replace(b, inner => new ThrowingJobClient(inner, new JsonException("syntax secret")))))
        {
            using var resp = await jsonHost.Client.GetAsync($"/pgbolt/api/jobs/{id}", Ct);
            Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode);
            Assert.Equal("application/json", resp.Content.Headers.ContentType?.MediaType);
            var body = await resp.Content.ReadAsStringAsync(Ct);
            Assert.DoesNotContain("syntax secret", body, StringComparison.Ordinal);
        }

        await using (var npgsqlHost = await StartApiAsync(db,
            builder: b => DelegatingJobClient.Replace(b, inner => new ThrowingJobClient(inner, new Npgsql.NpgsqlException("conn dropped")))))
        {
            using var resp = await npgsqlHost.Client.GetAsync($"/pgbolt/api/jobs/{id}", Ct);
            Assert.Equal(HttpStatusCode.ServiceUnavailable, resp.StatusCode);
            Assert.Equal("application/json", resp.Content.Headers.ContentType?.MediaType);
        }

        await using (var boomHost = await StartApiAsync(db,
            builder: b => DelegatingJobClient.Replace(b, inner => new ThrowingJobClient(inner, new InvalidOperationException("internal-secret")))))
        {
            using var resp = await boomHost.Client.GetAsync($"/pgbolt/api/jobs/{id}", Ct);
            Assert.Equal(HttpStatusCode.InternalServerError, resp.StatusCode);
            Assert.Equal("application/json", resp.Content.Headers.ContentType?.MediaType);
            var body = await resp.Content.ReadAsStringAsync(Ct);
            Assert.DoesNotContain("internal-secret", body, StringComparison.Ordinal);
        }
    }

    private sealed class ThrowingJobClient(IJobClient inner, Exception exception) : DelegatingJobClient(inner)
    {
        public override ValueTask<JobInfo?> GetAsync(JobId id, CancellationToken ct = default) =>
            ValueTask.FromException<JobInfo?>(exception);
    }

    private sealed class TokenRedactor : IJobArgsRedactor
    {
        public string RedactArgs(string jobType, string argsJson) => argsJson.Replace("secret-arg", "[MASKED]", StringComparison.Ordinal);
        public string RedactException(string jobType, string exceptionText) =>
            exceptionText.Replace("secret-cancel-reason", "[MASKED]", StringComparison.Ordinal);
    }
}
