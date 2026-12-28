using System.Net;
using System.Security.Claims;
using System.Text.Encodings.Web;
using System.Text.Json;
using Microsoft.AspNetCore.Authentication;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using PgBolt.Dashboard.Endpoints;
using PgBolt.Dashboard.Tests.Support;
using PgBolt.Postgres.Storage;
using PgBolt.Testing;

namespace PgBolt.Dashboard.Tests.Endpoints;

public sealed class SecurityAndUxTests(PostgresFixture pg)
{
    private static readonly JsonElement SecretArgs = JsonDocument.Parse("""{"user":"alice","token":"super-secret-value"}""").RootElement;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static PgBoltStore Core(DashboardHost host) => host.Services.GetRequiredService<PgBoltStore>();

    private static IJobClient Client(DashboardHost host) => host.Services.GetRequiredService<IJobClient>();

    private static Task PublishAsync(DashboardHost host, string name = "sec.job", string queue = "default") =>
        Core(host).PublishJobTypesAsync([new JobTypeRecord(name, """{"type":"object"}""", queue, 3, 0, null)], "tests", Ct);

    [Fact]
    public async Task Html_responses_emit_security_headers_and_allow_csp_override()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using (var host = await DashboardHost.StartAsync(db))
        {
            using var response = await host.GetAsync("/pgbolt/");
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal(PgBoltDashboardOptions.DefaultContentSecurityPolicy,
                response.Headers.GetValues("Content-Security-Policy").Single());
            Assert.Equal("DENY", response.Headers.GetValues("X-Frame-Options").Single());
            Assert.Equal("nosniff", response.Headers.GetValues("X-Content-Type-Options").Single());
            Assert.Equal("no-referrer", response.Headers.GetValues("Referrer-Policy").Single());
        }

        await using (var disabled = await DashboardHost.StartAsync(db, o => o.ContentSecurityPolicy = null))
        {
            using var response = await disabled.GetAsync("/pgbolt/");
            Assert.False(response.Headers.Contains("Content-Security-Policy"));
            Assert.Equal("DENY", response.Headers.GetValues("X-Frame-Options").Single());
        }
    }

    [Fact]
    public async Task Static_assets_emit_etag_nosniff_304_and_private_cache()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await DashboardHost.StartAsync(db, o => o.PrivateAssetCache = true);
        var assets = host.Services.GetRequiredService<DashboardAssets>();
        var cssUrl = "/pgbolt/" + assets.RelativeUrl("pgbolt.css");

        using var first = await host.GetAsync(cssUrl);
        Assert.Equal(HttpStatusCode.OK, first.StatusCode);
        Assert.Equal("nosniff", first.Headers.GetValues("X-Content-Type-Options").Single());
        var cacheControl = first.Headers.CacheControl;
        Assert.NotNull(cacheControl);
        Assert.True(cacheControl.Private);
        Assert.False(cacheControl.Public);
        Assert.Equal(TimeSpan.FromSeconds(31536000), cacheControl.MaxAge);
        Assert.Contains(cacheControl.Extensions, e => e.Name == "immutable");
        var etag = first.Headers.ETag?.Tag;
        Assert.NotNull(etag);

        using var req = new HttpRequestMessage(HttpMethod.Get, cssUrl);
        req.Headers.TryAddWithoutValidation("If-None-Match", etag);
        using var notModified = await host.Client.SendAsync(req, Ct);
        Assert.Equal(HttpStatusCode.NotModified, notModified.StatusCode);
    }

    [Fact]
    public async Task Forwarded_prefix_is_respected_only_when_trusted()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using (var untrusted = await DashboardHost.StartAsync(db, o => o.TrustForwardedPrefix = false))
        {
            using var req = new HttpRequestMessage(HttpMethod.Get, "/pgbolt/");
            req.Headers.Add("X-Forwarded-Prefix", "/proxy/");
            using var resp = await untrusted.Client.SendAsync(req, Ct);
            var body = await resp.Content.ReadAsStringAsync(Ct);
            Assert.Contains("<base href=\"/pgbolt/\"", body, StringComparison.Ordinal);
        }

        await using (var trusted = await DashboardHost.StartAsync(db, o => o.TrustForwardedPrefix = true))
        {
            using var req = new HttpRequestMessage(HttpMethod.Get, "/pgbolt/");
            req.Headers.Add("X-Forwarded-Prefix", "/proxy/");
            using var resp = await trusted.Client.SendAsync(req, Ct);
            var body = await resp.Content.ReadAsStringAsync(Ct);
            Assert.Contains("<base href=\"/proxy/pgbolt/\"", body, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Operator_resolution_supports_oidc_claims_and_custom_resolver()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        var logs = new StructuredListLogger();
        await using var host = await DashboardHost.StartAsync(db, builder: b =>
        {
            b.Logging.AddProvider(logs);
            ClaimsTestAuth.Add(b.Services);
        });
        var id = (await new JobSeeder(db, Core(host)).SeedJobsAsync(1, "sec.job", "default", 0, "scheduled"))[0];

        using var req = new HttpRequestMessage(HttpMethod.Post, $"/pgbolt/actions/jobs/{id}/trigger")
        {
            Content = new FormUrlEncodedContent([]),
        };
        req.Headers.Add("HX-Request", "true");
        req.Headers.Add("Sec-Fetch-Site", "same-origin");
        req.Headers.Add("X-Claim-Type", "preferred_username");
        req.Headers.Add("X-Claim-Value", "oidc-alice");
        using var resp = await host.Client.SendAsync(req, Ct);
        Assert.Equal(HttpStatusCode.OK, resp.StatusCode);

        var entry = Assert.Single(logs.Entries, e => e.EventId.Id == 7100);
        Assert.Equal("DashboardActionPerformed", entry.EventId.Name);
        Assert.Equal(LogLevel.Information, entry.Level);
        Assert.Equal("oidc-alice", entry.Properties["User"]);
        Assert.Equal("127.0.0.1", entry.Properties["ClientIp"]);
        Assert.False(string.IsNullOrWhiteSpace(entry.Properties["TraceId"]?.ToString()));

        await using var custom = await DashboardHost.StartAsync(db,
            o => o.OperatorNameResolver = _ => "custom-operator");
        var id2 = (await new JobSeeder(db, Core(custom)).SeedJobsAsync(1, "sec.job", "default", 0, "scheduled"))[0];
        using var cancelResp = await custom.PostAsync($"/pgbolt/actions/jobs/{id2}/cancel", []);
        Assert.Equal(HttpStatusCode.OK, cancelResp.StatusCode);
        var job = (await Client(custom).GetAsync(new JobId(id2), Ct))!;
        Assert.Contains(job.Events, e => e.Message == "dashboard: custom-operator");
    }

    [Theory]
    [InlineData("sub", "user-sub-123")]
    [InlineData("email", "ops@example.com")]
    public async Task Operator_resolution_falls_back_through_oidc_claims(string claimType, string claimValue)
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        var logs = new StructuredListLogger();
        await using var host = await DashboardHost.StartAsync(db, builder: b =>
        {
            b.Logging.AddProvider(logs);
            ClaimsTestAuth.Add(b.Services);
        });
        var id = (await new JobSeeder(db, Core(host)).SeedJobsAsync(1, "sec.job", "default", 0, "scheduled"))[0];

        using var req = new HttpRequestMessage(HttpMethod.Post, $"/pgbolt/actions/jobs/{id}/trigger")
        {
            Content = new FormUrlEncodedContent([]),
        };
        req.Headers.Add("HX-Request", "true");
        req.Headers.Add("Sec-Fetch-Site", "same-origin");
        req.Headers.Add("X-Claim-Type", claimType);
        req.Headers.Add("X-Claim-Value", claimValue);
        using var resp = await host.Client.SendAsync(req, Ct);
        Assert.Equal(HttpStatusCode.OK, resp.StatusCode);

        var entry = Assert.Single(logs.Entries, e => e.EventId.Id == 7100);
        Assert.Equal(claimValue, entry.Properties["User"]);
    }

    [Fact]
    public async Task Granular_rbac_separates_queue_settings_and_enqueue_policies()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await db.ExecAsync("INSERT INTO {schema}.queue_stats VALUES ('a', 0, 0, 0, 0, now())");
        await using var host = await DashboardHost.StartAsync(db,
            o =>
            {
                o.ActionsPolicy = "Ops";
                o.QueueSettingsPolicy = "QueueAdmins";
                o.EnqueuePolicy = "Submitters";
            },
            builder: b => TestAuthentication.Add(b.Services, auth =>
            {
                auth.AddPolicy("Ops", p => p.RequireRole("Ops"));
                auth.AddPolicy("QueueAdmins", p => p.RequireRole("QueueAdmins"));
                auth.AddPolicy("Submitters", p => p.RequireRole("Submitters"));
            }));
        await PublishAsync(host);
        var id = (await new JobSeeder(db, Core(host)).SeedJobsAsync(1, "sec.job", "default", 0, "scheduled"))[0];

        host.Client.DefaultRequestHeaders.Add(TestAuthentication.UserHeader, "bob");
        host.Client.DefaultRequestHeaders.Add(TestAuthentication.RolesHeader, "QueueAdmins");

        using (var queueAllowed = await host.PostAsync("/pgbolt/actions/queues/limit?queue=a", [new("op", "pause")]))
            Assert.Equal(HttpStatusCode.OK, queueAllowed.StatusCode);
        using (var jobDenied = await host.PostAsync($"/pgbolt/actions/jobs/{id}/trigger", []))
            Assert.Equal(HttpStatusCode.Forbidden, jobDenied.StatusCode);
        using (var enqueueDenied = await host.PostAsync("/pgbolt/actions/types/enqueue?name=sec.job", [new("json", "{}")]))
            Assert.Equal(HttpStatusCode.Forbidden, enqueueDenied.StatusCode);
        var typesHtml = await (await host.GetAsync("/pgbolt/types")).Content.ReadAsStringAsync(Ct);
        Assert.DoesNotContain("types/enqueue", typesHtml, StringComparison.Ordinal);

        host.Client.DefaultRequestHeaders.Remove(TestAuthentication.RolesHeader);
        host.Client.DefaultRequestHeaders.Add(TestAuthentication.RolesHeader, "Submitters");
        using (var enqueueAllowed = await host.PostAsync("/pgbolt/actions/types/enqueue?name=sec.job", [new("json", "{}")]))
            Assert.Equal(HttpStatusCode.OK, enqueueAllowed.StatusCode);
        using (var queueDenied = await host.PostAsync("/pgbolt/actions/queues/limit?queue=a", [new("op", "unlimited")]))
        {
            Assert.Equal(HttpStatusCode.Forbidden, queueDenied.StatusCode);
            var body = await queueDenied.Content.ReadAsStringAsync(Ct);
            Assert.Contains("QueueSettingsPolicy", body, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Pii_redaction_hides_args_stack_traces_and_runs_redactor()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using (var hidden = await DashboardHost.StartAsync(db, o =>
        {
            o.HideJobArgs = true;
            o.HideExceptionStackTraces = true;
        }))
        {
            await PublishAsync(hidden);
            var id = (await Client(hidden).EnqueueAsync("sec.job", SecretArgs, ct: Ct)).Id!.Value.Value;
            var leased = await new JobSeeder(db, Core(hidden)).LeaseAsync();
            await Core(hidden).FailAsync(id, leased.LeaseId, Guid.CreateVersion7(), JobEventKind.Failed, "secret-msg", "System.Exception: stack", Ct);

            var card = await (await hidden.GetAsync($"/pgbolt/jobs/{id}")).Content.ReadAsStringAsync(Ct);
            var list = await (await hidden.GetAsync("/pgbolt/jobs/failed")).Content.ReadAsStringAsync(Ct);
            var oracle = await (await hidden.GetAsync("/pgbolt/jobs/failed?q=secret-msg")).Content.ReadAsStringAsync(Ct);
            Assert.DoesNotContain("super-secret-value", card, StringComparison.Ordinal);
            Assert.DoesNotContain("System.Exception: stack", card, StringComparison.Ordinal);
            Assert.DoesNotContain("secret-msg", card, StringComparison.Ordinal);
            Assert.Contains("[hidden]", card, StringComparison.Ordinal);
            Assert.DoesNotContain("secret-msg", list, StringComparison.Ordinal);
            Assert.Contains("[hidden]", list, StringComparison.Ordinal);
            Assert.DoesNotContain(id.ToString(), oracle, StringComparison.Ordinal);

            await db.ExecAsync("""
                INSERT INTO {schema}.maintenance_tasks (name, next_run_at, last_run_at, last_error)
                VALUES ('stats', now() + interval '8 seconds', now(), 'secret-stats-error')
                """);
            var overview = await (await hidden.GetAsync("/pgbolt/")).Content.ReadAsStringAsync(Ct);
            Assert.DoesNotContain("secret-stats-error", overview, StringComparison.Ordinal);
            Assert.Contains("[hidden]", overview, StringComparison.Ordinal);
        }

        await using (var redacted = await DashboardHost.StartAsync(db, o =>
            o.ArgsRedactor = (type, json) => type == "sec.job" ? json.Replace("super-secret-value", "***", StringComparison.Ordinal) : json))
        {
            await PublishAsync(redacted);
            var id = (await Client(redacted).EnqueueAsync("sec.job", SecretArgs, ct: Ct)).Id!.Value.Value;
            var card = await (await redacted.GetAsync($"/pgbolt/jobs/{id}")).Content.ReadAsStringAsync(Ct);
            Assert.DoesNotContain("super-secret-value", card, StringComparison.Ordinal);
            Assert.Contains("***", card, StringComparison.Ordinal);
            Assert.Contains("alice", card, StringComparison.Ordinal);
        }

        await using (var diDb = await TestDb.CreateAsync(pg, ConnectionMode.Direct))
        await using (var diRedacted = await DashboardHost.StartAsync(diDb,
            builder: b => b.Services.AddSingleton<IJobArgsRedactor, TestArgsRedactor>()))
        {
            await PublishAsync(diRedacted);
            var id = (await Client(diRedacted).EnqueueAsync("sec.job", SecretArgs, ct: Ct)).Id!.Value.Value;
            var leased = await new JobSeeder(diDb, Core(diRedacted)).LeaseAsync();
            await Core(diRedacted).FailAsync(id, leased.LeaseId, Guid.CreateVersion7(), JobEventKind.Failed, "secret-msg", "secret-stack", Ct);
            var card = await (await diRedacted.GetAsync($"/pgbolt/jobs/{id}")).Content.ReadAsStringAsync(Ct);
            var oracle = await (await diRedacted.GetAsync("/pgbolt/jobs/failed?q=secret-msg")).Content.ReadAsStringAsync(Ct);
            Assert.DoesNotContain("super-secret-value", card, StringComparison.Ordinal);
            Assert.Contains("[di-redacted-args]", card, StringComparison.Ordinal);
            Assert.DoesNotContain("secret-msg", card, StringComparison.Ordinal);
            Assert.DoesNotContain("secret-stack", card, StringComparison.Ordinal);
            Assert.Contains("[di-redacted-ex]", card, StringComparison.Ordinal);
            Assert.DoesNotContain(id.ToString(), oracle, StringComparison.Ordinal);

            await diDb.ExecAsync("""
                INSERT INTO {schema}.maintenance_tasks (name, next_run_at, last_run_at, last_error)
                VALUES ('stats', now() + interval '8 seconds', now(), 'secret-stats-error')
                """);
            var overview = await (await diRedacted.GetAsync("/pgbolt/")).Content.ReadAsStringAsync(Ct);
            var servers = await (await diRedacted.GetAsync("/pgbolt/servers")).Content.ReadAsStringAsync(Ct);
            Assert.DoesNotContain("secret-stats-error", overview, StringComparison.Ordinal);
            Assert.Contains("[di-redacted-ex]", overview, StringComparison.Ordinal);
            Assert.DoesNotContain("secret-stats-error", servers, StringComparison.Ordinal);
            Assert.Contains("[di-redacted-ex]", servers, StringComparison.Ordinal);
        }

        await using (var nullRedactor = await DashboardHost.StartAsync(db, o => o.ArgsRedactor = (_, _) => null!))
        {
            await PublishAsync(nullRedactor);
            var id = (await Client(nullRedactor).EnqueueAsync("sec.job", SecretArgs, ct: Ct)).Id!.Value.Value;
            var card = await (await nullRedactor.GetAsync($"/pgbolt/jobs/{id}")).Content.ReadAsStringAsync(Ct);
            Assert.DoesNotContain("super-secret-value", card, StringComparison.Ordinal);
            Assert.Contains("[hidden]", card, StringComparison.Ordinal);
        }

        await using (var throwingRedactor = await DashboardHost.StartAsync(db,
            o => o.ArgsRedactor = (_, _) => throw new InvalidOperationException("boom")))
        {
            await PublishAsync(throwingRedactor);
            var id = (await Client(throwingRedactor).EnqueueAsync("sec.job", SecretArgs, ct: Ct)).Id!.Value.Value;
            var card = await (await throwingRedactor.GetAsync($"/pgbolt/jobs/{id}")).Content.ReadAsStringAsync(Ct);
            Assert.DoesNotContain("super-secret-value", card, StringComparison.Ordinal);
            Assert.Contains("[hidden]", card, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Destructive_actions_include_hx_confirm()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await db.ExecAsync("INSERT INTO {schema}.queue_stats VALUES ('q1', 0, 0, 0, 0, now())");
        await using var host = await DashboardHost.StartAsync(db);
        await PublishAsync(host);
        var wf = Client(host).Workflow();
        var batch = wf.StartBatch(b => b.Enqueue("sec.job", SecretArgs));
        await wf.SubmitAsync(Ct);
        await host.Services.GetRequiredService<IRecurringJobManager>()
            .AddOrUpdateAsync("rec1", "sec.job", "0 0 * * *", SecretArgs, ct: Ct);

        var queues = await (await host.GetAsync("/pgbolt/queues")).Content.ReadAsStringAsync(Ct);
        var recurring = await (await host.GetAsync("/pgbolt/recurring")).Content.ReadAsStringAsync(Ct);
        var batchCard = await (await host.GetAsync($"/pgbolt/batches/{batch.Id.Value}")).Content.ReadAsStringAsync(Ct);
        var jobs = await (await host.GetAsync("/pgbolt/jobs/scheduled")).Content.ReadAsStringAsync(Ct);

        Assert.Contains("value=\"pause\" hx-confirm=", queues, StringComparison.Ordinal);
        Assert.Contains("value=\"unlimited\" hx-confirm=", queues, StringComparison.Ordinal);
        Assert.Contains("actions/recurring/delete", recurring, StringComparison.Ordinal);
        Assert.Contains("hx-confirm=", recurring, StringComparison.Ordinal);
        Assert.Contains("hx-confirm=", batchCard, StringComparison.Ordinal);
        Assert.Contains("actions/jobs/cancel\" hx-target=\"#bulk-result\" hx-swap=\"innerHTML\" hx-confirm=", jobs, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Enqueue_enforces_max_body_bytes()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await DashboardHost.StartAsync(db, o => o.MaxEnqueueBodyBytes = 64);
        await PublishAsync(host);

        var hugeJson = "{\"data\":\"" + new string('a', 200) + "\"}";
        using var resp = await host.PostAsync("/pgbolt/actions/types/enqueue?name=sec.job", [new("json", hugeJson)]);
        Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode);

        // Chunked / unknown ContentLength body must still be rejected by the bounded reader.
        var encoded = System.Text.Encoding.UTF8.GetBytes("json=" + Uri.EscapeDataString(hugeJson));
        using var chunked = new HttpRequestMessage(HttpMethod.Post, "/pgbolt/actions/types/enqueue?name=sec.job")
        {
            Content = new ChunkedStreamContent(encoded),
        };
        chunked.Headers.Add("HX-Request", "true");
        chunked.Headers.Add("Sec-Fetch-Site", "same-origin");
        Assert.Null(chunked.Content.Headers.ContentLength);
        using var chunkedResp = await host.Client.SendAsync(chunked, Ct);
        Assert.Equal(HttpStatusCode.BadRequest, chunkedResp.StatusCode);

        using var jsonResp = await host.PostAsync("/pgbolt/actions/types/json?name=sec.job", [new("json", hugeJson)]);
        Assert.Equal(HttpStatusCode.BadRequest, jsonResp.StatusCode);
        Assert.Equal(0, await db.ScalarAsync<long>("SELECT count(*) FROM {schema}.jobs"));
    }

    [Fact]
    public void LimitPage_honors_custom_page_size()
    {
        var items = Enumerable.Range(0, 60).Select(_ => Guid.CreateVersion7()).ToList();
        var page = PgBolt.Dashboard.Data.DashboardStore.LimitPage(
            items, static id => new PgBolt.Dashboard.Data.ListKey(id), PgBolt.Dashboard.Data.CursorShape.Id, pageSize: 60);
        Assert.Equal(60, page.Rows.Count);
        Assert.Null(page.Next);
    }

    [Fact]
    public void ResolveOperator_prefers_human_readable_oidc_claims()
    {
        var http = new Microsoft.AspNetCore.Http.DefaultHttpContext
        {
            User = new ClaimsPrincipal(new ClaimsIdentity(
            [
                new Claim(ClaimTypes.NameIdentifier, "opaque-nameid"),
                new Claim("sub", "opaque-sub"),
                new Claim("email", "ops@example.com"),
                new Claim("preferred_username", "alice.ops"),
            ])),
        };
        Assert.Equal("alice.ops", ActionEndpoints.ResolveOperator(http));

        var emailOnly = new Microsoft.AspNetCore.Http.DefaultHttpContext
        {
            User = new ClaimsPrincipal(new ClaimsIdentity(
            [
                new Claim(ClaimTypes.NameIdentifier, "opaque-nameid"),
                new Claim("sub", "opaque-sub"),
                new Claim("email", "ops@example.com"),
            ])),
        };
        Assert.Equal("ops@example.com", ActionEndpoints.ResolveOperator(emailOnly));
    }

    [Fact]
    public async Task Empty_queue_action_response_emits_security_headers()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await DashboardHost.StartAsync(db);

        using var resp = await host.PostAsync("/pgbolt/actions/queues/cache/reset", []);
        Assert.Equal(HttpStatusCode.OK, resp.StatusCode);
        Assert.Equal("DENY", resp.Headers.GetValues("X-Frame-Options").Single());
        Assert.Equal("nosniff", resp.Headers.GetValues("X-Content-Type-Options").Single());
        Assert.Equal("no-referrer", resp.Headers.GetValues("Referrer-Policy").Single());
        Assert.True(resp.Headers.Contains("Content-Security-Policy"));
    }

    [Fact]
    public async Task Search_supports_guid_redirect_key_prefix_error_substring_and_bulk_filter()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await DashboardHost.StartAsync(db);
        await PublishAsync(host);
        var order1 = (await Client(host).EnqueueAsync("sec.job", SecretArgs, new EnqueueOptions { UniqueKey = "order:1001" }, Ct)).Id!.Value.Value;
        var order2 = (await Client(host).EnqueueAsync("sec.job", SecretArgs, new EnqueueOptions { UniqueKey = "invoice:2002" }, Ct)).Id!.Value.Value;

        using var noRedirectClient = host.Client;
        using var guidResp = await noRedirectClient.GetAsync($"/pgbolt/jobs/enqueued?queue=default&q={order1}", Ct);
        Assert.Equal(HttpStatusCode.Redirect, guidResp.StatusCode);
        Assert.Equal($"/pgbolt/jobs/{order1}", guidResp.Headers.Location?.ToString());
        Assert.Equal("DENY", guidResp.Headers.GetValues("X-Frame-Options").Single());
        Assert.Equal("nosniff", guidResp.Headers.GetValues("X-Content-Type-Options").Single());
        Assert.Equal("no-store", guidResp.Headers.CacheControl?.ToString());

        var byKey = await (await host.GetAsync("/pgbolt/jobs/enqueued?queue=default&q=order:")).Content.ReadAsStringAsync(Ct);
        Assert.Contains(order1.ToString(), byKey, StringComparison.Ordinal);
        Assert.DoesNotContain(order2.ToString(), byKey, StringComparison.Ordinal);

        var seeder = new JobSeeder(db, Core(host));
        var leased1 = await seeder.LeaseAsync();
        var leased2 = await seeder.LeaseAsync();
        await Core(host).FailAsync(leased1.Id, leased1.LeaseId, Guid.CreateVersion7(), JobEventKind.Failed, "timeout connecting db", null, Ct);
        await Core(host).FailAsync(leased2.Id, leased2.LeaseId, Guid.CreateVersion7(), JobEventKind.Failed, "invalid payload", null, Ct);

        var byError = await (await host.GetAsync("/pgbolt/jobs/failed?q=TIMEOUT")).Content.ReadAsStringAsync(Ct);
        Assert.Contains(leased1.Id.ToString(), byError, StringComparison.Ordinal);
        Assert.DoesNotContain(leased2.Id.ToString(), byError, StringComparison.Ordinal);

        using var bulkRequeue = await host.PostAsync("/pgbolt/actions/jobs/bulk-filter",
        [
            new("action", "requeue"),
            new("kind", "failed"),
            new("q", "timeout"),
        ]);
        var bulkHtml = await bulkRequeue.Content.ReadAsStringAsync(Ct);
        Assert.Equal(HttpStatusCode.OK, bulkRequeue.StatusCode);
        Assert.Contains("Applied 1, not applicable 0", bulkHtml, StringComparison.Ordinal);
        Assert.Equal(JobState.Enqueued, (await Client(host).GetAsync(new JobId(leased1.Id), Ct))!.State);
        Assert.Equal(JobState.Failed, (await Client(host).GetAsync(new JobId(leased2.Id), Ct))!.State);

        var typesFiltered = await (await host.GetAsync("/pgbolt/types?q=SEC")).Content.ReadAsStringAsync(Ct);
        Assert.Contains("sec.job", typesFiltered, StringComparison.Ordinal);
        var typesEmpty = await (await host.GetAsync("/pgbolt/types?q=nonexistent")).Content.ReadAsStringAsync(Ct);
        Assert.DoesNotContain("sec.job", typesEmpty, StringComparison.Ordinal);

        await host.Services.GetRequiredService<IRecurringJobManager>()
            .AddOrUpdateAsync("billing-nightly", "sec.job", "0 0 * * *", SecretArgs, ct: Ct);
        await host.Services.GetRequiredService<IRecurringJobManager>()
            .AddOrUpdateAsync("cleanup-weekly", "sec.job", "0 0 * * 0", SecretArgs, ct: Ct);
        var recFiltered = await (await host.GetAsync("/pgbolt/recurring?q=BILLING")).Content.ReadAsStringAsync(Ct);
        Assert.Contains("billing-nightly", recFiltered, StringComparison.Ordinal);
        Assert.DoesNotContain("cleanup-weekly", recFiltered, StringComparison.Ordinal);

        var future = Uri.EscapeDataString(DateTimeOffset.UtcNow.AddDays(1).ToString("O"));
        var byDate = await (await host.GetAsync($"/pgbolt/jobs/enqueued?queue=default&from={future}")).Content.ReadAsStringAsync(Ct);
        Assert.DoesNotContain(order1.ToString(), byDate, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Default_english_language_renders_english_shell_pages_and_notifications()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await DashboardHost.StartAsync(db);
        await PublishAsync(host);
        var id = (await new JobSeeder(db, Core(host)).SeedJobsAsync(1, "sec.job", "default", 0, "scheduled"))[0];

        var overview = await (await host.GetAsync("/pgbolt/")).Content.ReadAsStringAsync(Ct);
        Assert.Contains("<html lang=\"en\">", overview, StringComparison.Ordinal);
        Assert.Contains("<title>Overview · PgBolt</title>", overview, StringComparison.Ordinal);
        Assert.Contains(">Queues<", overview, StringComparison.Ordinal);
        Assert.Contains(">Jobs<", overview, StringComparison.Ordinal);
        Assert.Contains(">Servers<", overview, StringComparison.Ordinal);
        Assert.Contains(">Job types<", overview, StringComparison.Ordinal);

        var jobs = await (await host.GetAsync("/pgbolt/jobs/scheduled")).Content.ReadAsStringAsync(Ct);
        Assert.Contains("<h1>Jobs</h1>", jobs, StringComparison.Ordinal);
        Assert.Contains("Cancel selected", jobs, StringComparison.Ordinal);

        using var trig = await host.PostAsync($"/pgbolt/actions/jobs/{id}/trigger", []);
        Assert.Equal(HttpStatusCode.OK, trig.StatusCode);
        using var payload = JsonDocument.Parse(trig.Headers.GetValues("HX-Trigger").Single());
        Assert.Equal("triggered", payload.RootElement.GetProperty("pgbolt:notify").GetString());
    }

    [Fact]
    public async Task Russian_language_renders_russian_shell_pages_and_notifications()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await DashboardHost.StartAsync(db, o => o.Language = DashboardLanguage.Russian);
        await PublishAsync(host);
        var id = (await new JobSeeder(db, Core(host)).SeedJobsAsync(1, "sec.job", "default", 0, "scheduled"))[0];

        var overview = await (await host.GetAsync("/pgbolt/")).Content.ReadAsStringAsync(Ct);
        Assert.Contains("<html lang=\"ru\">", overview, StringComparison.Ordinal);
        Assert.Contains("<title>Обзор · PgBolt</title>", overview, StringComparison.Ordinal);
        Assert.Contains(">Очереди<", overview, StringComparison.Ordinal);
        Assert.Contains(">Задачи<", overview, StringComparison.Ordinal);
        Assert.Contains(">Серверы<", overview, StringComparison.Ordinal);
        Assert.Contains(">Типы задач<", overview, StringComparison.Ordinal);

        var jobs = await (await host.GetAsync("/pgbolt/jobs/scheduled")).Content.ReadAsStringAsync(Ct);
        Assert.Contains("<h1>Задачи</h1>", jobs, StringComparison.Ordinal);
        Assert.Contains("отменить выбранные", jobs, StringComparison.Ordinal);

        using var trig = await host.PostAsync($"/pgbolt/actions/jobs/{id}/trigger", []);
        Assert.Equal(HttpStatusCode.OK, trig.StatusCode);
        using var payload = JsonDocument.Parse(trig.Headers.GetValues("HX-Trigger").Single());
        Assert.Equal("запущена", payload.RootElement.GetProperty("pgbolt:notify").GetString());

        var batches = await (await host.GetAsync("/pgbolt/batches")).Content.ReadAsStringAsync(Ct);
        var recurring = await (await host.GetAsync("/pgbolt/recurring")).Content.ReadAsStringAsync(Ct);
        var servers = await (await host.GetAsync("/pgbolt/servers")).Content.ReadAsStringAsync(Ct);
        var typesEmpty = await (await host.GetAsync("/pgbolt/types?q=nonexistent")).Content.ReadAsStringAsync(Ct);
        Assert.Contains("<h1>Пакеты</h1>", batches, StringComparison.Ordinal);
        Assert.Contains("<h1>Расписания</h1>", recurring, StringComparison.Ordinal);
        Assert.Contains("серверов нет", servers, StringComparison.Ordinal);
        Assert.Contains("типов задач нет", typesEmpty, StringComparison.Ordinal);
    }

    [Fact]
    public async Task MaxConcurrentQueries_returns_503_when_saturated()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var host = await DashboardHost.StartAsync(db, o => o.MaxConcurrentQueries = 1);
        var store = host.Services.GetRequiredService<PgBolt.Dashboard.Data.DashboardStore>();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        store.OnStatement = async (_, _, _) =>
        {
            entered.TrySetResult();
            await release.Task;
        };

        var first = host.GetAsync("/pgbolt/");
        await entered.Task.WaitAsync(Ct);
        using var second = await host.GetAsync("/pgbolt/");
        Assert.Equal(HttpStatusCode.ServiceUnavailable, second.StatusCode);

        release.SetResult();
        using var firstResp = await first;
        Assert.Equal(HttpStatusCode.OK, firstResp.StatusCode);
    }

    private sealed class TestArgsRedactor : IJobArgsRedactor
    {
        public string RedactArgs(string jobType, string argsJson) =>
            argsJson.Replace("super-secret-value", "[di-redacted-args]", StringComparison.Ordinal);

        public string RedactException(string jobType, string messageOrStackTrace) => "[di-redacted-ex]";
    }

    private sealed class ChunkedStreamContent : HttpContent
    {
        private readonly byte[] _data;

        public ChunkedStreamContent(byte[] data)
        {
            _data = data;
            Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue("application/x-www-form-urlencoded");
        }

        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context) =>
            stream.WriteAsync(_data, 0, _data.Length);

        protected override bool TryComputeLength(out long length)
        {
            length = 0;
            return false;
        }
    }

    private sealed class ClaimsTestAuth(IOptionsMonitor<AuthenticationSchemeOptions> options, ILoggerFactory logger, UrlEncoder encoder)
        : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        public static void Add(IServiceCollection services)
        {
            services.AddAuthentication("ClaimsTest").AddScheme<AuthenticationSchemeOptions, ClaimsTestAuth>("ClaimsTest", null);
            services.AddAuthorization();
        }

        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            var type = Request.Headers["X-Claim-Type"].ToString();
            var value = Request.Headers["X-Claim-Value"].ToString();
            if (type.Length == 0)
                return Task.FromResult(AuthenticateResult.NoResult());
            var identity = new ClaimsIdentity([new Claim(type, value)], Scheme.Name);
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(identity), Scheme.Name)));
        }
    }

    private sealed class StructuredListLogger : ILoggerProvider, ILogger
    {
        public System.Collections.Concurrent.ConcurrentQueue<(EventId EventId, LogLevel Level, string Message, Dictionary<string, object?> Properties)> Entries { get; } = [];

        public ILogger CreateLogger(string categoryName) => this;
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var props = new Dictionary<string, object?>(StringComparer.Ordinal);
            if (state is IReadOnlyList<KeyValuePair<string, object?>> list)
            {
                foreach (var kv in list)
                    props[kv.Key] = kv.Value;
            }
            Entries.Enqueue((eventId, logLevel, formatter(state, exception), props));
        }

        public void Dispose() { }
    }
}
