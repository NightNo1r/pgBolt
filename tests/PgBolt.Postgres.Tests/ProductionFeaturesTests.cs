using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using PgBolt.Postgres.Client;
using PgBolt.Postgres.Diagnostics;
using PgBolt.Postgres.Hosting;
using PgBolt.Postgres.Jobs;
using PgBolt.Postgres.Recurring;
using PgBolt.Postgres.Schema;
using PgBolt.Postgres.Storage;
using PgBolt.Testing;

namespace PgBolt.Postgres.Tests;

[Job("prod.test", Queue = "prod", MaxAttempts = 3)]
public sealed record ProdTestArgs(string Value);

public sealed class ProdTestJob : IJob<ProdTestArgs>
{
    public static ProdTestArgs? LastArgs { get; set; }
    public Task ExecuteAsync(ProdTestArgs args, JobContext context, CancellationToken ct)
    {
        LastArgs = args;
        return Task.CompletedTask;
    }
}

[JsonSerializable(typeof(ProdTestArgs))]
internal sealed partial class ProdTestJson : JsonSerializerContext;

public sealed class ProductionFeaturesUnitTests
{
    [Fact]
    public void TextSanitizer_replaces_lone_surrogates_and_truncates_utf8()
    {
        var input = "ok-\0-\uD800-mid-\uDC00-pair-\uD83D\uDE00";
        var sanitized = TextSanitizer.SanitizeAndTruncate(input);
        Assert.Equal("ok-\uFFFD-\uFFFD-mid-\uFFFD-pair-\uD83D\uDE00", sanitized);

        var longText = new string('a', 10_000);
        var truncated = TextSanitizer.SanitizeAndTruncate(longText, 100);
        Assert.NotNull(truncated);
        Assert.Equal(100, Encoding.UTF8.GetByteCount(truncated));

        // Do not split surrogate pair at byte boundary.
        var emoji = "\uD83D\uDE00\uD83D\uDE00";
        var cut = TextSanitizer.SanitizeAndTruncate(emoji, 6);
        Assert.Equal("\uD83D\uDE00", cut);
    }

    [Fact]
    public void IsTransientStartupError_classifies_known_errors()
    {
        Assert.True(PgBoltInitializer.IsTransientStartupError(new TimeoutException()));
        Assert.True(PgBoltInitializer.IsTransientStartupError(new PostgresException("starting", "FATAL", "FATAL", "57P03")));
        Assert.True(PgBoltInitializer.IsTransientStartupError(new PostgresException("conn limit", "FATAL", "FATAL", "53300")));
        Assert.True(PgBoltInitializer.IsTransientStartupError(new PostgresException("conn fail", "ERROR", "ERROR", "08006")));
        Assert.False(PgBoltInitializer.IsTransientStartupError(new PostgresException("missing table", "ERROR", "ERROR", "42P01")));
        Assert.False(PgBoltInitializer.IsTransientStartupError(new InvalidOperationException("bad")));
    }

    [Fact]
    public void Options_validation_enforces_new_bounds()
    {
        var opts = new PgBoltOptions { ConnectionString = "Host=localhost" };
        opts.Validate();

        opts.FailedJobsRetention = TimeSpan.FromDays(1);
        opts.JobsRetention = TimeSpan.FromDays(7);
        Assert.Throws<InvalidOperationException>(() => opts.Validate());

        opts.FailedJobsRetention = TimeSpan.FromDays(14);
        opts.Validate();

        opts.MaxArgsBytes = 0;
        Assert.Throws<InvalidOperationException>(() => opts.Validate());
        opts.MaxArgsBytes = 1024;

        opts.MaxBatchSize = 0;
        Assert.Throws<InvalidOperationException>(() => opts.Validate());
        opts.MaxBatchSize = 100;

        opts.SweeperRetryDelay = TimeSpan.FromSeconds(-1);
        Assert.Throws<InvalidOperationException>(() => opts.Validate());
        opts.SweeperRetryDelay = TimeSpan.FromSeconds(5);
        opts.Validate();
    }

    [Fact]
    public void RecurringDefinition_validate_honors_time_provider()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero));
        RecurringDefinition.Validate("r1", "*/5 * * * *", null, fakeTime);

        // Past the last possible occurrence before DateTime.MaxValue -> throws with TimeProvider, succeeds in 2030.
        var farFuture = new FakeTimeProvider(new DateTimeOffset(9999, 12, 31, 23, 59, 0, TimeSpan.Zero));
        RecurringDefinition.Validate("r2", "0 0 1 1 *", null, fakeTime);
        Assert.Throws<ArgumentException>(() => RecurringDefinition.Validate("r2", "0 0 1 1 *", null, farFuture));
    }

    [Fact]
    public void InProcessCancelSignal_notifies_and_unsubscribes()
    {
        var signal = new InProcessCancelSignal();
        var id = Guid.CreateVersion7();
        string? received = null;
        var calls = 0;

        using (signal.Subscribe(id, reason => { received = reason; calls++; }))
        {
            signal.Signal(id, "operator stop");
            Assert.Equal(1, calls);
            Assert.Equal("operator stop", received);
        }

        signal.Signal(id, "after dispose");
        Assert.Equal(1, calls);
    }

    [Fact]
    public void JobRegistry_resolves_aliases_without_duplicating_all_or_job_types()
    {
        var registry = new JobRegistry();
        var descriptor = new JobDescriptor("prod.test", "prod", 3, 0, null) { Aliases = ["prod.old", "prod.v1"] };
        var reg = new JobExecutorRegistration(descriptor, typeof(ProdTestArgs), typeof(ProdTestJob),
            ProdTestJson.Default.ProdTestArgs, (_, _, _, _) => Task.CompletedTask);

        Assert.True(registry.TryAdd(reg));
        Assert.Single(registry.All);
        Assert.Single(registry.ToJobTypeRecords());
        Assert.True(registry.TryGet("prod.test", out var byName));
        Assert.True(registry.TryGet("prod.old", out var byAlias1));
        Assert.True(registry.TryGet("prod.v1", out var byAlias2));
        Assert.Same(byName, byAlias1);
        Assert.Same(byName, byAlias2);
    }

    [Fact]
    public void JobRegistry_rejects_conflicting_alias()
    {
        var registry = new JobRegistry();
        var d1 = new JobDescriptor("job.a", "q", 3, 0, null) { Aliases = ["shared.alias"] };
        var d2 = new JobDescriptor("job.b", "q", 3, 0, null) { Aliases = ["shared.alias"] };
        registry.TryAdd(new JobExecutorRegistration(d1, typeof(ProdTestArgs), typeof(ProdTestJob),
            ProdTestJson.Default.ProdTestArgs, (_, _, _, _) => Task.CompletedTask));

        Assert.Throws<InvalidOperationException>(() =>
            registry.TryAdd(new JobExecutorRegistration(d2, typeof(ProdTestArgs), typeof(OtherJob),
                ProdTestJson.Default.ProdTestArgs, (_, _, _, _) => Task.CompletedTask)));
    }

    [Fact]
    public async Task JobsBuilder_applies_upcaster_before_deserialization()
    {
        var services = new ServiceCollection();
        services.AddSingleton<IJobArgsUpcaster, PrefixUpcaster>();
        var registry = new JobRegistry();
        var builder = new JobsBuilder(services, registry);
        var descriptor = new JobDescriptor("prod.test", "prod", 3, 0, null);
        builder.AddExecutor<ProdTestArgs, ProdTestJob>(descriptor, ProdTestJson.Default.ProdTestArgs);

        await using var sp = services.BuildServiceProvider();
        Assert.True(registry.TryGet("prod.test", out var reg));
        ProdTestJob.LastArgs = null;
        var ctx = new JobContext(new JobId(Guid.CreateVersion7()), "prod.test", 1, 3, null, null,
            Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
        await reg.Invoke(sp, Encoding.UTF8.GetBytes("""{"old":true}"""), ctx, CancellationToken.None);
        Assert.Equal("upcasted", ProdTestJob.LastArgs?.Value);
    }

    [Fact]
    public async Task AddPgBolt_binds_configuration_and_registers_health_check_and_notifier()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ConnectionString"] = "Host=localhost;Database=test",
                ["Schema"] = "custom_bolt",
                ["EnsurePartitionsOnStartup"] = "false",
                ["StartupRetryAttempts"] = "5",
                ["MaxArgsBytes"] = "4096",
                ["MaxBatchSize"] = "250",
                ["SweeperRetryDelay"] = "00:00:15",
            })
            .Build();

        var services = new ServiceCollection();
        services.AddPgBolt(config);
        services.AddHealthChecks().AddPgBoltDatabaseHealthCheck();
        await using var sp = services.BuildServiceProvider();

        var opts = sp.GetRequiredService<PgBoltOptions>();
        Assert.Equal("custom_bolt", opts.Schema);
        Assert.False(opts.EnsurePartitionsOnStartup);
        Assert.Equal(5, opts.StartupRetryAttempts);
        Assert.Equal(4096, opts.MaxArgsBytes);
        Assert.Equal(250, opts.MaxBatchSize);
        Assert.Equal(TimeSpan.FromSeconds(15), opts.SweeperRetryDelay);

        var wakeup = sp.GetRequiredService<IWakeupSignal>();
        var notifier = sp.GetRequiredService<IPgBoltWakeupNotifier>();
        var notified = false;
        using var sub = wakeup.Subscribe("orders", () => notified = true);
        notifier.NotifyEnqueued("orders");
        Assert.True(notified);

        Assert.NotNull(sp.GetRequiredService<ICancelSignal>());
        Assert.NotNull(sp.GetRequiredService<PgBoltDatabaseHealthCheck>());
    }

    [Fact]
    public async Task DbRetry_invokes_onRetry_callback()
    {
        var retries = new List<string>();
        var calls = 0;
        var result = await DbRetry.RunAsync(_ =>
        {
            calls++;
            if (calls == 1)
            {
                throw new PostgresException("deadlock", "ERROR", "ERROR", PostgresErrorCodes.DeadlockDetected);
            }

            return Task.FromResult(42);
        }, CancellationToken.None, sqlState => retries.Add(sqlState));

        Assert.Equal(42, result);
        Assert.Equal([PostgresErrorCodes.DeadlockDetected], retries);
    }

    [Fact]
    public void PgBoltClientMetrics_records_retries_errors_and_enqueue_duration()
    {
        var recorded = new List<string>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (inst, l) =>
            {
                if (inst.Meter.Name == PgBoltDiagnostics.MeterName)
                {
                    l.EnableMeasurementEvents(inst);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((inst, val, tags, _) => recorded.Add($"{inst.Name}:{val}"));
        listener.SetMeasurementEventCallback<double>((inst, val, tags, _) => recorded.Add($"{inst.Name}:double"));
        listener.Start();

        using var instrumentation = new PgBoltInstrumentation(null, TimeProvider.System, null);
        var metrics = new PgBoltClientMetrics(instrumentation);
        metrics.StorageRetry("40P01");
        metrics.ClientError("enqueue", new InvalidOperationException("boom"));
        metrics.EnqueueDuration("default", "prod.test", 0.012);

        Assert.Contains($"{PgBoltDiagnostics.Instruments.StorageRetries}:1", recorded);
        Assert.Contains($"{PgBoltDiagnostics.Instruments.ClientErrors}:1", recorded);
        Assert.Contains($"{PgBoltDiagnostics.Instruments.ClientEnqueueDuration}:double", recorded);
    }

    [Fact]
    public void ProducerSpan_captures_tracestate_and_baggage()
    {
        using var sourceListener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == PgBoltDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(sourceListener);

        using var parent = new Activity("http").SetIdFormat(ActivityIdFormat.W3C);
        parent.TraceStateString = "congo=t61rcWkgMzE";
        parent.AddBaggage("tenant", "acme");
        parent.Start();

        using var instrumentation = new PgBoltInstrumentation(null, TimeProvider.System, null);
        using var span = ProducerSpan.StartEnqueue(instrumentation, "prod.test", 1);

        Assert.NotNull(span.TraceParent);
        Assert.Equal("congo=t61rcWkgMzE", span.TraceState);
        Assert.Equal("tenant=acme", span.Baggage);
    }

    [Fact]
    public void SplitStatements_handles_quotes_dollar_quotes_double_quotes_and_nested_comments()
    {
        const string sql = """
            -- pgbolt: no-transaction
            /* outer /* nested; */ still comment; */
            CREATE INDEX CONCURRENTLY "idx;a" ON s.t (a);
            DO $fn$
            BEGIN
                EXECUTE 'SELECT 1; -- inside';
            END;
            $fn$;
            INSERT INTO s.t (a) VALUES ($$semi;colon$$), ('single;quote''esc');
            """;

        var parts = MigrationRunner.SplitStatements(sql);
        Assert.Equal(3, parts.Count);
        Assert.Contains("\"idx;a\"", parts[0]);
        Assert.Contains("$fn$", parts[1]);
        Assert.Contains("$$semi;colon$$", parts[2]);
    }

    private sealed class OtherJob : IJob<ProdTestArgs>
    {
        public Task ExecuteAsync(ProdTestArgs args, JobContext context, CancellationToken ct) => Task.CompletedTask;
    }

    private sealed class PrefixUpcaster : IJobArgsUpcaster
    {
        public bool CanUpcast(string jobType) => jobType == "prod.test";
        public ReadOnlyMemory<byte> Upcast(string jobType, ReadOnlyMemory<byte> argsUtf8) =>
            Encoding.UTF8.GetBytes("""{"Value":"upcasted"}""");
    }
}

public sealed class ProductionFeaturesIntegrationTests(PostgresFixture pg) : IAsyncLifetime
{
    private TestDb _db = null!;
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => _db = await TestDb.CreateAsync(pg, ConnectionMode.Direct, partitionDaysAhead: 2);
    public async ValueTask DisposeAsync() => await _db.DisposeAsync();

    private ServiceProvider BuildProvider(Action<PgBoltOptions>? configure = null, Action<IServiceCollection>? servicesConfig = null)
    {
        var services = new ServiceCollection();
        servicesConfig?.Invoke(services);
        services.AddPgBolt(o =>
        {
            o.ConnectionString = _db.ConnectionString;
            o.Schema = _db.Schema;
            o.AddJobs(b => b.AddExecutor<ProdTestArgs, ProdTestJob>(
                new JobDescriptor("prod.test", "prod", 3, 0, null), ProdTestJson.Default.ProdTestArgs));
            configure?.Invoke(o);
        });
        return services.BuildServiceProvider();
    }

    [Fact]
    public async Task Non_transactional_migration_runs_concurrent_index_creation()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct, migrate: false);
        var runner = new MigrationRunner(db.DataSource, db.Schema, TimeSpan.FromSeconds(5));
        var migrations = new[]
        {
            PgBoltMigrations.All[0],
            new Migration(2, "add_concurrent_idx",
                "-- pgbolt: no-transaction\nCREATE INDEX CONCURRENTLY idx_servers_name ON {schema}.servers (name);"),
        };

        Assert.Equal(2, await runner.MigrateCoreAsync(migrations, Ct));
        Assert.Equal(0, await runner.MigrateCoreAsync(migrations, Ct));
        Assert.Equal(2, await runner.GetCurrentVersionAsync(Ct));
        Assert.True(await db.ScalarAsync<bool>("SELECT to_regclass(@i) IS NOT NULL", ("i", $"{db.Schema}.idx_servers_name")));
    }

    [Fact]
    public async Task EnsurePartitionsOnStartup_false_skips_partition_creation()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct, migrate: true, partitionDaysAhead: -1);
        var services = new ServiceCollection();
        services.AddPgBolt(o =>
        {
            o.ConnectionString = db.ConnectionString;
            o.Schema = db.Schema;
            o.AutoMigrate = false;
            o.EnsurePartitionsOnStartup = false;
        });
        await using var sp = services.BuildServiceProvider();
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);

        Assert.Equal(0L, await db.ScalarAsync<long>("SELECT count(*) FROM pg_inherits WHERE inhparent = to_regclass(@t)", ("t", $"{db.Schema}.jobs")));
    }

    [Fact]
    public async Task HealthCheck_reports_degraded_healthy_and_unhealthy()
    {
        await using var sp = BuildProvider();
        var hc = sp.GetRequiredService<PgBoltDatabaseHealthCheck>();
        var before = await hc.CheckHealthAsync(new HealthCheckContext(), Ct);
        Assert.Equal(HealthStatus.Degraded, before.Status);

        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var healthy = await hc.CheckHealthAsync(new HealthCheckContext(), Ct);
        Assert.Equal(HealthStatus.Healthy, healthy.Status);

        // Faulted initializer reports Unhealthy.
        var badServices = new ServiceCollection();
        badServices.AddPgBolt(o =>
        {
            o.ConnectionString = _db.ConnectionString;
            o.Schema = "nonexistent_schema_hc";
            o.AutoMigrate = false;
        });
        await using var badSp = badServices.BuildServiceProvider();
        var badInit = badSp.GetRequiredService<PgBoltInitializer>();
        await Assert.ThrowsAsync<InvalidOperationException>(() => badInit.StartAsync(Ct));
        var unhealthy = await badSp.GetRequiredService<PgBoltDatabaseHealthCheck>().CheckHealthAsync(new HealthCheckContext(), Ct);
        Assert.Equal(HealthStatus.Unhealthy, unhealthy.Status);
    }

    [Fact]
    public async Task AddPgBolt_with_service_provider_resolves_registry_even_before_options()
    {
        var services = new ServiceCollection();
        services.AddSingleton(_db.DataSource);
        services.AddPgBolt((sp, o) =>
        {
            o.Schema = _db.Schema;
            o.AutoMigrate = false;
            o.EnsurePartitionsOnStartup = false;
            o.AddJobs(b => b.AddExecutor<ProdTestArgs, ProdTestJob>(
                new JobDescriptor("prod.test", "prod", 3, 0, null), ProdTestJson.Default.ProdTestArgs));
        });
        await using var sp = services.BuildServiceProvider();
        // Resolve JobRegistry BEFORE PgBoltOptions: factory forces options callback to run first.
        var registry = sp.GetRequiredService<JobRegistry>();
        Assert.True(registry.TryGet("prod.test", out _));
        Assert.Same(_db.DataSource, sp.GetRequiredService<PgBoltOptions>().DataSource);
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);

        // Registering DI services inside (sp, o) callback throws cleanly.
        var badServices = new ServiceCollection();
        badServices.AddSingleton(_db.DataSource);
        badServices.AddPgBolt((sp, o) => o.AddEnqueueFilter<TagHeaderFilter>());
        await using var badSp = badServices.BuildServiceProvider();
        Assert.Throws<InvalidOperationException>(() => badSp.GetRequiredService<PgBoltOptions>());
    }

    [Fact]
    public async Task Headers_tracestate_baggage_and_filters_round_trip_through_store()
    {
        await using var sp = BuildProvider(o => o.AddEnqueueFilter<TagHeaderFilter>());
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);

        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == PgBoltDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(listener);
        using var parent = new Activity("api").SetIdFormat(ActivityIdFormat.W3C);
        parent.TraceStateString = "vendor=1";
        parent.AddBaggage("org", "pgbolt");
        parent.Start();

        var client = sp.GetRequiredService<IJobClient>();
        var res = await client.EnqueueAsync(new ProdTestArgs("hello"), new EnqueueOptions
        {
            Headers = new Dictionary<string, string> { ["x-tenant"] = "t1" },
        }, Ct);
        Assert.True(res.Created);

        var store = sp.GetRequiredService<PgBoltStore>();
        var jobs = await store.DequeueAsync("prod", 1, Guid.CreateVersion7(), TimeSpan.FromMinutes(1), Ct);
        var leased = Assert.Single(jobs);
        Assert.Equal("vendor=1", leased.TraceState);
        Assert.Equal("org=pgbolt", leased.Baggage);
        Assert.NotNull(leased.Headers);
        Assert.Equal("t1", leased.Headers["x-tenant"]);
        Assert.Equal("filtered", leased.Headers["x-filter"]);
    }

    [Fact]
    public async Task UniqueConflict_replace_updates_pending_job_and_skips_leased_job()
    {
        await using var sp = BuildProvider();
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();

        var first = await client.EnqueueAsync(new ProdTestArgs("v1"), new EnqueueOptions
        {
            UniqueKey = "uk-replace",
            Priority = 1,
            Headers = new Dictionary<string, string> { ["ver"] = "1" },
        }, Ct);
        Assert.True(first.Created);

        var replaced = await client.EnqueueAsync(new ProdTestArgs("v2"), new EnqueueOptions
        {
            UniqueKey = "uk-replace",
            Priority = 9,
            UniqueConflict = UniqueConflictPolicy.Replace,
            Headers = new Dictionary<string, string> { ["ver"] = "2" },
        }, Ct);
        Assert.False(replaced.Created);
        Assert.Equal(first.Id, replaced.Id);

        var leased = Assert.Single(await store.DequeueAsync("prod", 1, Guid.CreateVersion7(), TimeSpan.FromMinutes(1), Ct));
        Assert.Contains("v2", leased.ArgsJson);
        Assert.Equal("2", leased.Headers?["ver"]);

        // Once leased, Replace must NOT overwrite the running job.
        await client.EnqueueAsync(new ProdTestArgs("v3"), new EnqueueOptions
        {
            UniqueKey = "uk-replace",
            UniqueConflict = UniqueConflictPolicy.Replace,
        }, Ct);
        var after = await client.GetAsync(first.Id!.Value, Ct);
        Assert.Equal("v2", after!.Args.GetProperty("Value").GetString());

        // Replace must NOT overwrite a job of a different type sharing the unique key.
        var store2 = sp.GetRequiredService<PgBoltStore>();
        await store2.PublishJobTypesAsync(
            [new JobTypeRecord("other.type", "{}", "prod", 3, 0, null)], "test-host", Ct);
        var pending = await client.EnqueueAsync(new ProdTestArgs("keep-me"), new EnqueueOptions
        {
            UniqueKey = "uk-cross-type",
        }, Ct);
        Assert.True(pending.Created);
        using var otherArgs = JsonDocument.Parse("""{"Value":"wrong-type"}""");
        var cross = await client.EnqueueAsync("other.type", otherArgs.RootElement, new EnqueueOptions
        {
            UniqueKey = "uk-cross-type",
            UniqueConflict = UniqueConflictPolicy.Replace,
        }, Ct);
        Assert.False(cross.Created);
        Assert.Equal("keep-me", (await client.GetAsync(pending.Id!.Value, Ct))!.Args.GetProperty("Value").GetString());

        // Replace with queue change updates both queue and jobs; EnqueueMany rejects UniqueCooldown; AddToBatch rejects UniqueKey.
        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.EnqueueManyAsync([new ProdTestArgs("x")], new EnqueueOptions { UniqueCooldown = TimeSpan.FromMinutes(1) }, ct: Ct).AsTask());
        var wf = await client.Workflow().StartBatch(b => b.Enqueue(new ProdTestArgs("m"))).SubmitAsync(Ct);
        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.AddToBatchAsync(Assert.Single(wf.Batches), new ProdTestArgs("dup"), new EnqueueOptions { UniqueKey = "k" }, Ct).AsTask());
    }

    [Fact]
    public async Task UniqueCooldown_suppresses_reenqueue_after_ack_and_retention_cleans_expired()
    {
        await using var sp = BuildProvider();
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();

        var r1 = await client.EnqueueAsync(new ProdTestArgs("cd1"), new EnqueueOptions
        {
            UniqueKey = "uk-cd",
            UniqueCooldown = TimeSpan.FromMinutes(5),
        }, Ct);
        Assert.True(r1.Created);

        var server = Guid.CreateVersion7();
        var job = Assert.Single(await store.DequeueAsync("prod", 1, server, TimeSpan.FromMinutes(1), Ct));
        await store.AckAsync(server, [new LeaseRef(job.Id, job.LeaseId)], Ct);

        // Suppressed during cooldown.
        var r2 = await client.EnqueueAsync(new ProdTestArgs("cd2"), new EnqueueOptions
        {
            UniqueKey = "uk-cd",
            UniqueCooldown = TimeSpan.FromMinutes(5),
        }, Ct);
        Assert.False(r2.Created);
        Assert.Null(r2.Id);

        // Expire row and run retention cleanup.
        await _db.ExecAsync("UPDATE {schema}.unique_cooldowns SET expires_at = now() - interval '1 second'");
        await sp.GetRequiredService<IPgBoltMaintenance>().ApplyRetentionAsync(Ct);
        Assert.Equal(0L, await _db.ScalarAsync<long>("SELECT count(*) FROM {schema}.unique_cooldowns"));

        var r3 = await client.EnqueueAsync(new ProdTestArgs("cd3"), new EnqueueOptions
        {
            UniqueKey = "uk-cd",
            UniqueCooldown = TimeSpan.FromMinutes(5),
        }, Ct);
        Assert.True(r3.Created);
    }

    [Fact]
    public async Task Cancel_persists_reason_signals_local_and_exposes_on_heartbeat()
    {
        await using var sp = BuildProvider();
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();
        var cancelSignal = sp.GetRequiredService<ICancelSignal>();

        var enq = await client.EnqueueAsync(new ProdTestArgs("run"), ct: Ct);
        var server = Guid.CreateVersion7();
        await store.RegisterServerAsync(server, "s1", "h1", ["prod"], 4, Ct);
        var job = Assert.Single(await store.DequeueAsync("prod", 1, server, TimeSpan.FromMinutes(1), Ct));

        string? signaledReason = null;
        using var sub = cancelSignal.Subscribe(job.Id, r => signaledReason = r);
        var cancelResult = await client.CancelAsync(enq.Id!.Value, "abort-\uD800-now", Ct);
        Assert.Equal(CancelResult.CancellationRequested, cancelResult);
        Assert.Equal("abort-\uFFFD-now", signaledReason);

        var hb = await store.HeartbeatAsync(server, [new LeaseRef(job.Id, job.LeaseId)], TimeSpan.FromMinutes(1), Ct);
        var hbLease = Assert.Single(hb.Leases);
        Assert.True(hbLease.CancelRequested);
        Assert.Equal("abort-\uFFFD-now", hbLease.CancelReason);
    }

    [Fact]
    public async Task Limits_max_args_bytes_batch_size_and_workflow_limits_are_enforced()
    {
        await using var sp = BuildProvider(o =>
        {
            o.MaxArgsBytes = 32;
            o.MaxBatchSize = 2;
            o.MaxWorkflowNodes = 2;
            o.MaxWorkflowDepth = 2;
        });
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();

        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.EnqueueAsync(new ProdTestArgs(new string('x', 64)), ct: Ct).AsTask());

        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.EnqueueManyAsync([new ProdTestArgs("1"), new ProdTestArgs("2"), new ProdTestArgs("3")], ct: Ct).AsTask());

        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.Workflow()
                .Enqueue(new ProdTestArgs("1"))
                .ContinueWith(new ProdTestArgs("2"))
                .ContinueWith(new ProdTestArgs("3"))
                .SubmitAsync(Ct).AsTask());
    }

    [Fact]
    public async Task Dlq_list_failed_requeue_many_and_batch_expand_work()
    {
        await using var sp = BuildProvider();
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();

        var j1 = await client.EnqueueAsync(new ProdTestArgs("fail1"), ct: Ct);
        var j2 = await client.EnqueueAsync(new ProdTestArgs("fail2"), ct: Ct);
        var server = Guid.CreateVersion7();
        var leased = await store.DequeueAsync("prod", 2, server, TimeSpan.FromMinutes(1), Ct);
        foreach (var l in leased)
        {
            await store.FailAsync(l.Id, l.LeaseId, server, JobEventKind.Failed, "boom", null, Ct);
        }

        var failed = await client.ListFailedAsync(new FailedJobFilter(Queue: "prod", Type: "prod.test"), Ct);
        Assert.Equal(2, failed.Count);

        var bulk = await client.RequeueManyAsync(new FailedJobFilter(Queue: "prod", Type: "prod.test", Limit: 10), Ct);
        Assert.Equal(2, bulk.Requeued);
        Assert.Empty(await client.ListFailedAsync(new FailedJobFilter(Queue: "prod"), Ct));

        // Batch expansion & listing
        var wf = await client.Workflow()
            .StartBatch(b => b.Enqueue(new ProdTestArgs("b1")))
            .SubmitAsync(Ct);
        var batchId = Assert.Single(wf.Batches);
        var added = await client.AddToBatchAsync(batchId, new ProdTestArgs("b2"), ct: Ct);
        Assert.True(added.Created);

        var info = await client.GetBatchAsync(batchId, Ct);
        Assert.Equal(2, info!.Total);
        var members = await client.ListBatchJobsAsync(batchId, limit: 10, ct: Ct);
        Assert.Equal(2, members.Count);
        var page2 = await client.ListBatchJobsAsync(batchId, limit: 1, after: members[0].Id, ct: Ct);
        Assert.Single(page2);
        Assert.Equal(members[1].Id, page2[0].Id);
    }

    [Fact]
    public async Task Workflow_OnFailed_and_OnCancelled_continuations_fire_correctly()
    {
        await using var sp = BuildProvider();
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();

        // OnFailed flow
        var wfFail = client.Workflow();
        var pFail = wfFail.Enqueue(new ProdTestArgs("parent-fail"));
        var onFail = pFail.ContinueWith(new ProdTestArgs("on-fail"), ContinuationCondition.OnFailed);
        var onOk = pFail.ContinueWith(new ProdTestArgs("on-ok"), ContinuationCondition.OnSuccess);
        var onCancel = pFail.ContinueWith(new ProdTestArgs("on-cancel"), ContinuationCondition.OnCancelled);
        await wfFail.SubmitAsync(Ct);

        var server = Guid.CreateVersion7();
        var leasedFail = Assert.Single(await store.DequeueAsync("prod", 1, server, TimeSpan.FromMinutes(1), Ct));
        Assert.Equal(pFail.Id.Value, leasedFail.Id);
        await store.FailAsync(leasedFail.Id, leasedFail.LeaseId, server, JobEventKind.Failed, "err", null, Ct);
        await store.CountCompletionsAsync(100, Ct);
        await store.ResolveAsync(100, 1000, TimeSpan.FromSeconds(5), Ct);

        Assert.Equal(JobState.Enqueued, (await client.GetAsync(onFail.Id, Ct))!.State);
        Assert.Equal(JobState.Awaiting, (await client.GetAsync(onOk.Id, Ct))!.State);
        Assert.Equal(JobState.Awaiting, (await client.GetAsync(onCancel.Id, Ct))!.State);

        // Drain onFail so queue is clean for next part.
        var drained = Assert.Single(await store.DequeueAsync("prod", 1, server, TimeSpan.FromMinutes(1), Ct));
        await store.AckAsync(server, [new LeaseRef(drained.Id, drained.LeaseId)], Ct);

        // OnCancelled flow
        var wfCancel = client.Workflow();
        var pCancel = wfCancel.Enqueue(new ProdTestArgs("parent-cancel"));
        var cOnCancel = pCancel.ContinueWith(new ProdTestArgs("c-on-cancel"), ContinuationCondition.OnCancelled);
        var cOnSuccess = pCancel.ContinueWith(new ProdTestArgs("c-on-success"), ContinuationCondition.OnSuccess);
        var cOnFailed = pCancel.ContinueWith(new ProdTestArgs("c-on-failed"), ContinuationCondition.OnFailed);
        await wfCancel.SubmitAsync(Ct);

        await client.CancelAsync(pCancel.Id, "stop", Ct);
        await store.CountCompletionsAsync(100, Ct);
        await store.ResolveAsync(100, 1000, TimeSpan.FromSeconds(5), Ct);

        Assert.Equal(JobState.Enqueued, (await client.GetAsync(cOnCancel.Id, Ct))!.State);
        Assert.Equal(JobState.Cancelled, (await client.GetAsync(cOnSuccess.Id, Ct))!.State);
        Assert.Equal(JobState.Cancelled, (await client.GetAsync(cOnFailed.Id, Ct))!.State);

        // Drain cOnCancel before next sub-case.
        var drainedCancel = Assert.Single(await store.DequeueAsync("prod", 1, server, TimeSpan.FromMinutes(1), Ct));
        await store.AckAsync(server, [new LeaseRef(drainedCancel.Id, drainedCancel.LeaseId)], Ct);

        // Succeeded parent cascade-cancels OnFailed & OnCancelled children and completes their enclosing batch.
        var wfOk = client.Workflow();
        var rootOk = wfOk.Enqueue(new ProdTestArgs("root-ok"));
        var childOk = rootOk.ContinueWith(new ProdTestArgs("run-ok"), ContinuationCondition.OnSuccess);
        IJobStep childFail = null!;
        IJobStep childCancel = null!;
        var deadBranchBatch = rootOk.ContinueWithBatch(b =>
        {
            childFail = b.Enqueue(new ProdTestArgs("never-fail"));
        }, ContinuationCondition.OnFailed);
        var cancelBranchBatch = rootOk.ContinueWithBatch(b =>
        {
            childCancel = b.Enqueue(new ProdTestArgs("never-cancel"));
        }, ContinuationCondition.OnCancelled);
        var directFail = rootOk.ContinueWith(new ProdTestArgs("direct-fail"), ContinuationCondition.OnFailed);
        var directCancel = rootOk.ContinueWith(new ProdTestArgs("direct-cancel"), ContinuationCondition.OnCancelled);
        await wfOk.SubmitAsync(Ct);

        var leasedOk = Assert.Single(await store.DequeueAsync("prod", 1, server, TimeSpan.FromMinutes(1), Ct));
        Assert.Equal(rootOk.Id.Value, leasedOk.Id);
        await store.AckAsync(server, [new LeaseRef(leasedOk.Id, leasedOk.LeaseId)], Ct);
        // Drain resolver passes: T1/T2 cascade-cancel direct children & mark dead batches CancelMembers, CancelMembers cancels members, T1 finishes batches.
        for (var pass = 0; pass < 4; pass++)
        {
            await store.CountCompletionsAsync(100, Ct);
            await store.ResolveAsync(100, 1000, TimeSpan.FromSeconds(5), Ct);
            await store.CancelMembersAsync(100, 1000, 10, TimeSpan.FromSeconds(5), Ct);
        }

        Assert.Equal(JobState.Enqueued, (await client.GetAsync(childOk.Id, Ct))!.State);
        Assert.Equal(JobState.Cancelled, (await client.GetAsync(directFail.Id, Ct))!.State);
        Assert.Equal(JobState.Cancelled, (await client.GetAsync(directCancel.Id, Ct))!.State);
        Assert.Equal(JobState.Cancelled, (await client.GetAsync(childFail.Id, Ct))!.State);
        Assert.Equal(JobState.Cancelled, (await client.GetAsync(childCancel.Id, Ct))!.State);
        Assert.Equal(BatchState.Cancelled, (await client.GetBatchAsync(deadBranchBatch.Id, Ct))!.State);
        Assert.Equal(BatchState.Cancelled, (await client.GetBatchAsync(cancelBranchBatch.Id, Ct))!.State);
    }

    [Fact]
    public async Task Recurring_list_trigger_override_and_pause_audit_work()
    {
        await using var sp = BuildProvider();
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var recurring = sp.GetRequiredService<IRecurringJobManager>();
        var client = sp.GetRequiredService<IJobClient>();

        await recurring.AddOrUpdateAsync("rec-1", "*/5 * * * *", new ProdTestArgs("orig"), ct: Ct);
        var list = await recurring.ListAsync(Ct);
        Assert.Single(list);

        Assert.True(await recurring.PauseAsync("rec-1", "alice", Ct));
        var paused = await recurring.GetAsync("rec-1", Ct);
        Assert.True(paused!.Paused);
        Assert.NotNull(paused.PausedAt);
        Assert.Equal("alice", paused.PausedBy);

        Assert.True(await recurring.ResumeAsync("rec-1", "bob", Ct));
        var resumed = await recurring.GetAsync("rec-1", Ct);
        Assert.False(resumed!.Paused);
        Assert.Null(resumed.PausedAt);
        Assert.Null(resumed.PausedBy);

        var store = sp.GetRequiredService<PgBoltStore>();
        await store.PublishJobTypesAsync(sp.GetRequiredService<JobRegistry>().ToJobTypeRecords(), "test-host", Ct);
        using var overrideDoc = JsonDocument.Parse("""{"Value":"override"}""");
        var triggered = await recurring.TriggerAsync("rec-1", overrideDoc.RootElement, "alt-q", 7, Ct);
        Assert.NotNull(triggered);
        Assert.True(triggered!.Value.Created);
        var job = await client.GetAsync(triggered.Value.Id!.Value, Ct);
        Assert.Equal("override", job!.Args.GetProperty("Value").GetString());
        Assert.Equal("alt-q", job.Queue);
        Assert.Equal(7, job.Priority);
    }

    [Fact]
    public async Task Sweeper_retry_delay_schedules_job_instead_of_immediate_retry()
    {
        await using var sp = BuildProvider();
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();

        var enq = await client.EnqueueAsync(new ProdTestArgs("crash"), ct: Ct);
        var job = Assert.Single(await store.DequeueAsync("prod", 1, Guid.CreateVersion7(), TimeSpan.FromMinutes(1), Ct));
        await _db.ExecAsync("UPDATE {schema}.queue SET lease_until = now() - interval '1 second' WHERE job_id = @id", ("id", job.Id));

        Assert.Equal(1, await store.SweepExpiredLeasesAsync(100, TimeSpan.FromSeconds(30), Ct));
        var state = await client.GetAsync(enq.Id!.Value, Ct);
        Assert.Equal(JobState.Scheduled, state!.State);
    }

    [Fact]
    public async Task FailedJobsRetention_pins_failed_jobs_longer_than_JobsRetention()
    {
        var today = await _db.ScalarAsync<DateOnly>("SELECT (now() AT TIME ZONE 'UTC')::date");
        var failedDay = today.AddDays(-5);
        var succeededDay = today.AddDays(-6);
        var opts = new PgBoltOptions
        {
            ConnectionString = _db.ConnectionString,
            Schema = _db.Schema,
            JobsRetention = TimeSpan.FromDays(2),
            FailedJobsRetention = TimeSpan.FromDays(10),
        };
        var runner = new RetentionRunner(_db.DataSource, opts, RetentionTuning.Default);
        foreach (var day in new[] { failedDay, succeededDay })
        {
            var suffix = day.ToString("yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture);
            await _db.ExecAsync($"""
                CREATE TABLE {_db.Schema}.jobs_{suffix} (LIKE {_db.Schema}.jobs INCLUDING DEFAULTS INCLUDING CONSTRAINTS);
                ALTER TABLE {_db.Schema}.jobs ATTACH PARTITION {_db.Schema}.jobs_{suffix}
                    FOR VALUES FROM ('{UuidV7.LowerBound(day)}') TO ('{UuidV7.LowerBound(day.AddDays(1))}');
                """);
        }

        await _db.ExecAsync("""
            INSERT INTO {schema}.jobs (id, type, queue, priority, args, state, max_attempts, created_at, finished_at)
            VALUES (@f, 'prod.test', 'prod', 0, '{}', 3, 1, now(), now()),
                   (@s, 'prod.test', 'prod', 0, '{}', 2, 1, now(), now())
            """,
            ("f", Guid.CreateVersion7(new DateTimeOffset(failedDay.ToDateTime(new TimeOnly(12, 0)), TimeSpan.Zero))),
            ("s", Guid.CreateVersion7(new DateTimeOffset(succeededDay.ToDateTime(new TimeOnly(12, 0)), TimeSpan.Zero))));

        var result = await runner.ApplyAsync(Ct);
        Assert.Contains(succeededDay, result.DroppedJobsPartitions);
        Assert.DoesNotContain(failedDay, result.DroppedJobsPartitions);
        Assert.Contains(result.Pinned, p => p.Day == failedDay);
    }

    private sealed class TagHeaderFilter : IEnqueueFilter
    {
        public ValueTask<EnqueueResult> InvokeAsync(JobEnqueuingContext context, JobEnqueueDelegate next)
        {
            context.Headers["x-filter"] = "filtered";
            return next();
        }
    }
}
