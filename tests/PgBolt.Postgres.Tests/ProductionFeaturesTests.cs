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
[JsonSerializable(typeof(AliasTestArgs))]
[JsonSerializable(typeof(CustomOptsArgs))]
[JsonSerializable(typeof(ScopedUpcastArgs))]
internal sealed partial class ProdTestJson : JsonSerializerContext;

public sealed record ScopedUpcastArgs(string Value);

public sealed class ScopedUpcastJob : IJob<ScopedUpcastArgs>
{
    public Task ExecuteAsync(ScopedUpcastArgs args, JobContext context, CancellationToken ct) => Task.CompletedTask;
}

public sealed record CustomOptsArgs(string SomeValue);

public sealed class CustomOptsJob : IJob<CustomOptsArgs>
{
    public Task ExecuteAsync(CustomOptsArgs args, JobContext context, CancellationToken ct) => Task.CompletedTask;
}

public sealed record AliasTestArgs(string Value);

public sealed class AliasTestJob : IJob<AliasTestArgs>
{
    public static AliasTestArgs? LastArgs { get; set; }
    public Task ExecuteAsync(AliasTestArgs args, JobContext context, CancellationToken ct)
    {
        LastArgs = args;
        return Task.CompletedTask;
    }
}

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

    [Fact]
    public void InProcessCancelSignal_subscribe_all_notifies_and_unsubscribes()
    {
        var signal = new InProcessCancelSignal();
        var id1 = Guid.CreateVersion7();
        var id2 = Guid.CreateVersion7();
        var events = new List<(Guid Id, string? Reason)>();

        using (signal.SubscribeAll((_, _) => throw new InvalidOperationException("faulty")))
        using (signal.SubscribeAll((id, reason) => events.Add((id, reason))))
        {
            signal.Signal(id1, "r1");
            signal.Signal(id2, null);
        }

        signal.Signal(id1, "after dispose");
        Assert.Equal([(id1, "r1"), (id2, null)], events);
    }

    [Fact]
    public async Task JobsBuilder_upcaster_receives_persisted_alias_and_wraps_json_exception()
    {
        var services = new ServiceCollection();
        var upcaster = new RecordingUpcaster();
        services.AddSingleton<IJobArgsUpcaster>(upcaster);
        var registry = new JobRegistry();
        var builder = new JobsBuilder(services, registry);
        var descriptor = new JobDescriptor("alias.test", "prod", 3, 0, null) { Aliases = ["prod.legacy"] };
        builder.AddExecutor<AliasTestArgs, AliasTestJob>(descriptor, ProdTestJson.Default.AliasTestArgs);

        await using var sp = services.BuildServiceProvider();
        Assert.True(registry.TryGet("prod.legacy", out var reg));
        AliasTestJob.LastArgs = null;
        var aliasCtx = new JobContext(new JobId(Guid.CreateVersion7()), "prod.legacy", 1, 3, null, null,
            Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
        await reg.Invoke(sp, Encoding.UTF8.GetBytes("""{"old":true}"""), aliasCtx, CancellationToken.None);
        Assert.Equal("prod.legacy", upcaster.LastJobType);
        Assert.Equal("from-alias", AliasTestJob.LastArgs?.Value);

        upcaster.ThrowJsonError = true;
        await Assert.ThrowsAsync<JobArgumentsException>(() =>
            reg.Invoke(sp, Encoding.UTF8.GetBytes("""{"old":true}"""), aliasCtx, CancellationToken.None));
    }

    [Fact]
    public async Task JobsBuilder_scoped_upcaster_gets_fresh_instance_per_scope_and_is_not_reused_after_dispose()
    {
        var services = new ServiceCollection();
        services.AddScoped<IJobArgsUpcaster, ScopedDisposableUpcaster>();
        var registry = new JobRegistry();
        var builder = new JobsBuilder(services, registry);
        var descriptor = new JobDescriptor("scoped.upcast", "prod", 3, 0, null);
        builder.AddExecutor<ScopedUpcastArgs, ScopedUpcastJob>(descriptor, ProdTestJson.Default.ScopedUpcastArgs);

        await using var sp = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        Assert.True(registry.TryGet("scoped.upcast", out var reg));
        var ctx = new JobContext(new JobId(Guid.CreateVersion7()), "scoped.upcast", 1, 3, null, null,
            Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
        var ids = new List<int>();
        ScopedDisposableUpcaster.OnUpcast = id => ids.Add(id);
        try
        {
            await using (var s1 = sp.CreateAsyncScope())
            {
                await reg.Invoke(s1.ServiceProvider, Encoding.UTF8.GetBytes("""{"Value":"a"}"""), ctx, CancellationToken.None);
            }

            await using (var s2 = sp.CreateAsyncScope())
            {
                await reg.Invoke(s2.ServiceProvider, Encoding.UTF8.GetBytes("""{"Value":"b"}"""), ctx, CancellationToken.None);
            }
        }
        finally
        {
            ScopedDisposableUpcaster.OnUpcast = null;
        }

        Assert.Equal(2, ids.Count);
        Assert.NotEqual(ids[0], ids[1]);
    }

    [Fact]
    public void JobsBuilder_custom_JsonSerializerOptions_does_not_mutate_static_JobMetadata()
    {
        var services = new ServiceCollection();
        var registry = new JobRegistry();
        var options = new PgBoltOptions
        {
            ConnectionString = "Host=localhost",
            JsonSerializerOptions = new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase },
        };
        var builder = new JobsBuilder(services, registry, options);
        var descriptor = new JobDescriptor("custom.opts", "prod", 3, 0, null);
        var originalTypeInfo = ProdTestJson.Default.CustomOptsArgs;

        builder.AddExecutor<CustomOptsArgs, CustomOptsJob>(descriptor, originalTypeInfo);

        Assert.Same(originalTypeInfo, JobMetadata<CustomOptsArgs>.TypeInfo);
        Assert.True(registry.TryGet("custom.opts", out var reg));
        Assert.NotSame(originalTypeInfo, reg.ArgsTypeInfo);
        Assert.Equal(JsonNamingPolicy.CamelCase, reg.ArgsTypeInfo.Options.PropertyNamingPolicy);
    }

    private sealed class ScopedDisposableUpcaster : IJobArgsUpcaster, IDisposable
    {
        private static int _nextId;
        public static Action<int>? OnUpcast { get; set; }

        private readonly int _id = Interlocked.Increment(ref _nextId);
        private bool _disposed;

        public bool CanUpcast(string jobType)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return jobType == "scoped.upcast";
        }

        public ReadOnlyMemory<byte> Upcast(string jobType, ReadOnlyMemory<byte> argsUtf8)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            OnUpcast?.Invoke(_id);
            return argsUtf8;
        }

        public void Dispose() => _disposed = true;
    }

    private sealed class RecordingUpcaster : IJobArgsUpcaster
    {
        public string? LastJobType { get; private set; }
        public bool ThrowJsonError { get; set; }

        public bool CanUpcast(string jobType) => jobType == "prod.legacy";

        public ReadOnlyMemory<byte> Upcast(string jobType, ReadOnlyMemory<byte> argsUtf8)
        {
            LastJobType = jobType;
            if (ThrowJsonError)
            {
                throw new JsonException("bad legacy payload");
            }

            return Encoding.UTF8.GetBytes("""{"Value":"from-alias"}""");
        }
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
    public async Task HealthCheck_reports_unhealthy_healthy_and_custom_failure_status()
    {
        await using var sp = BuildProvider();
        var hc = sp.GetRequiredService<PgBoltDatabaseHealthCheck>();
        var before = await hc.CheckHealthAsync(new HealthCheckContext(), Ct);
        Assert.Equal(HealthStatus.Unhealthy, before.Status);

        var customReg = new HealthCheckRegistration("pgbolt-db", _ => hc, HealthStatus.Degraded, null);
        var beforeCustom = await hc.CheckHealthAsync(new HealthCheckContext { Registration = customReg }, Ct);
        Assert.Equal(HealthStatus.Degraded, beforeCustom.Status);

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
        Assert.True(job.HasCooldown);
        Assert.DoesNotContain("unique_cooldowns", store.AckSql, StringComparison.Ordinal);
        Assert.Contains("unique_cooldowns", store.AckWithCooldownSql, StringComparison.Ordinal);
        await store.AckAsync(server, [new LeaseRef(job.Id, job.LeaseId, job.HasCooldown)], Ct);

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

public sealed class WaveF2ATests(PostgresFixture pg) : IAsyncLifetime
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
    public async Task Custom_JsonSerializerOptions_matches_between_client_and_worker()
    {
        var customJson = new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };
        await using var sp = BuildProvider(o => o.JsonSerializerOptions = customJson);
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);

        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();
        var registry = sp.GetRequiredService<JobRegistry>();

        var enq = await client.EnqueueAsync(new ProdTestArgs("camel"), ct: Ct);
        Assert.True(enq.Created);

        var leased = Assert.Single(await store.DequeueAsync("prod", 1, Guid.CreateVersion7(), TimeSpan.FromMinutes(1), Ct));
        Assert.Contains("\"value\": \"camel\"", leased.ArgsJson);

        Assert.True(registry.TryGet("prod.test", out var reg));
        ProdTestJob.LastArgs = null;
        var ctx = new JobContext(new JobId(leased.Id), leased.Type, leased.Attempt, leased.MaxAttempts, null, null,
            Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
        await reg.Invoke(sp, leased.ArgsUtf8, ctx, Ct);
        Assert.Equal("camel", ProdTestJob.LastArgs?.Value);
    }

    [Theory]
    [InlineData(ConnectionMode.Direct)]
    [InlineData(ConnectionMode.Bouncer)]
    public async Task HotPathLockTimeout_aborts_blocked_lock_without_25P01_warning(ConnectionMode mode)
    {
        await using var db = await TestDb.CreateAsync(pg, mode, partitionDaysAhead: 1);
        var notices = new List<string>();
        var dsBuilder = new NpgsqlDataSourceBuilder(db.ConnectionString);
        await using var ds = dsBuilder.Build();
        await using var probeConn = await ds.OpenConnectionAsync(Ct);
        probeConn.Notice += (_, args) => notices.Add(args.Notice.SqlState);

        var store = new PgBoltStore(ds, db.Schema, usePreparedStatements: mode == ConnectionMode.Direct)
        {
            HotPathLockTimeout = TimeSpan.FromMilliseconds(150),
        };
        var server = Guid.CreateVersion7();
        var id = Guid.CreateVersion7();
        await store.EnqueueSingleAsync(id, "prod.test", "prod", 0, 3, null, null, TimeSpan.Zero,
            "{}"u8.ToArray(), null, null, null, Ct);
        var leased = Assert.Single(await store.DequeueAsync("prod", 1, server, TimeSpan.FromMinutes(1), Ct));

        await using var holderConn = await db.Admin.OpenConnectionAsync(Ct);
        await using var holderTx = await holderConn.BeginTransactionAsync(Ct);
        await using (var lockCmd = new NpgsqlCommand($"SELECT job_id FROM {db.Schema}.queue WHERE job_id = @id FOR UPDATE", holderConn, holderTx))
        {
            lockCmd.Parameters.AddWithValue("id", leased.Id);
            await lockCmd.ExecuteScalarAsync(Ct);
        }

        // Heartbeat uses set_config('lock_timeout', ...) and aborts with 55P03 without WARNING 25P01.
        var ex = await Assert.ThrowsAsync<PostgresException>(() =>
            store.HeartbeatAsync(server, [new LeaseRef(leased.Id, leased.LeaseId)], TimeSpan.FromMinutes(1), Ct));
        Assert.Equal(PostgresErrorCodes.LockNotAvailable, ex.SqlState);
        Assert.DoesNotContain("25P01", notices);

        // EnqueueMany / EnqueueSingle with HotPathLockTimeout succeeds cleanly with no 25P01 notice.
        var batchResult = await store.EnqueueAsync(new EnqueueBatch("prod.test", "prod", 0, 3, null, null, TimeSpan.Zero,
            [Guid.CreateVersion7()], ["{}"], [null], [null]), null, Ct);
        Assert.True(Assert.Single(batchResult).Created);
        await holderTx.RollbackAsync(Ct);
    }

    [Fact]
    public async Task DeleteExpiredCooldownsAsync_drains_multiple_batches()
    {
        for (var i = 0; i < 25; i++)
        {
            await _db.ExecAsync(
                "INSERT INTO {schema}.unique_cooldowns (unique_key, expires_at) VALUES (@k, now() - interval '1 minute')",
                ("k", $"exp-{i}"));
        }

        await _db.ExecAsync(
            "INSERT INTO {schema}.unique_cooldowns (unique_key, expires_at) VALUES ('live-1', now() + interval '10 minutes')");

        var opts = new PgBoltOptions { ConnectionString = _db.ConnectionString, Schema = _db.Schema };
        var runner = new RetentionRunner(_db.DataSource, opts, RetentionTuning.Default);
        var deleted = await runner.DeleteExpiredCooldownsAsync(Ct, batchSize: 10, maxBatches: 10);

        Assert.Equal(25, deleted);
        Assert.Equal(1L, await _db.ScalarAsync<long>("SELECT count(*) FROM {schema}.unique_cooldowns"));
    }

    [Fact]
    public async Task WorkflowOptions_timeout_and_CancelBatchAsync_reason_work()
    {
        await using var sp = BuildProvider();
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();

        Assert.Throws<ArgumentOutOfRangeException>(() => client.Workflow(new WorkflowOptions { Timeout = TimeSpan.Zero }));
        Assert.Throws<ArgumentOutOfRangeException>(() => client.Workflow(new WorkflowOptions { Timeout = TimeSpan.FromSeconds(-1) }));

        var wfTimeout = await client.Workflow(new WorkflowOptions { Timeout = TimeSpan.FromSeconds(30) })
            .StartBatch(b => b.Enqueue(new ProdTestArgs("slow")))
            .SubmitAsync(Ct);
        var timedBatchId = Assert.Single(wfTimeout.Batches);
        Assert.True(await _db.ScalarAsync<bool>(
            "SELECT deadline_at IS NOT NULL FROM {schema}.batches WHERE id = @id", ("id", timedBatchId.Value)));

        // Move deadline into the past and cancel expired batches.
        await _db.ExecAsync(
            "UPDATE {schema}.batches SET deadline_at = now() - interval '1 second' WHERE id = @id",
            ("id", timedBatchId.Value));
        Assert.Equal(1, await store.CancelExpiredBatchesAsync(10, Ct));
        Assert.Equal("workflow timeout", await _db.ScalarAsync<string>(
            "SELECT cancel_reason FROM {schema}.batches WHERE id = @id", ("id", timedBatchId.Value)));

        await store.CancelMembersAsync(100, 1000, 10, TimeSpan.FromSeconds(5), Ct);
        var timedJob = Assert.Single(await client.ListBatchJobsAsync(timedBatchId, ct: Ct));
        var timedJobInfo = await client.GetAsync(timedJob.Id, Ct);
        Assert.Equal(JobState.Cancelled, timedJobInfo!.State);
        Assert.Contains(timedJobInfo.Events, e => e.Kind == JobEventKind.Cancelled && e.Message == "workflow timeout");

        // CancelBatchAsync(id, reason) persists and propagates custom reason.
        var wfCancel = await client.Workflow()
            .StartBatch(b => b.Enqueue(new ProdTestArgs("manual")))
            .SubmitAsync(Ct);
        var manualBatchId = Assert.Single(wfCancel.Batches);
        Assert.Equal(BatchCancelResult.CancellationRequested, await client.CancelBatchAsync(manualBatchId, "operator abort", Ct));
        await store.CancelMembersAsync(100, 1000, 10, TimeSpan.FromSeconds(5), Ct);
        var manualJob = Assert.Single(await client.ListBatchJobsAsync(manualBatchId, ct: Ct));
        var manualInfo = await client.GetAsync(manualJob.Id, Ct);
        Assert.Equal(JobState.Cancelled, manualInfo!.State);
        Assert.Contains(manualInfo.Events, e => e.Kind == JobEventKind.Cancelled && e.Message == "operator abort");
    }

    [Fact]
    public async Task EnqueueMany_rejects_replace_applies_filters_and_AddToBatch_applies_filters()
    {
        await using var sp = BuildProvider(o => o.AddEnqueueFilter<WaveFilter>());
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();

        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.EnqueueManyAsync([new ProdTestArgs("a")],
                new EnqueueOptions { UniqueConflict = UniqueConflictPolicy.Replace }, ct: Ct).AsTask());

        var many = await client.EnqueueManyAsync([new ProdTestArgs("m1"), new ProdTestArgs("m2")], ct: Ct);
        Assert.Equal(2, many.Count);
        foreach (var r in many)
        {
            Assert.True(r.Created);
            var info = await client.GetAsync(r.Id!.Value, Ct);
            Assert.NotNull(info?.Headers);
            Assert.Equal("wave-f2a", info.Headers["x-wave"]);
        }

        var wf = await client.Workflow().StartBatch(b => b.Enqueue(new ProdTestArgs("b0"))).SubmitAsync(Ct);
        var batchId = Assert.Single(wf.Batches);
        var added = await client.AddToBatchAsync(batchId, new ProdTestArgs("b1"), ct: Ct);
        var addedInfo = await client.GetAsync(added.Id!.Value, Ct);
        Assert.NotNull(addedInfo?.Headers);
        Assert.Equal("wave-f2a", addedInfo.Headers["x-wave"]);

        var batchMembers = await client.ListBatchJobsAsync(batchId, ct: Ct);
        Assert.Contains(batchMembers, j => j.Id == added.Id && j.Headers?["x-wave"] == "wave-f2a");
    }

    [Fact]
    public async Task ListFailed_deduplicates_requeued_failures_hydrates_headers_and_batches_requeue_many()
    {
        await using var sp = BuildProvider();
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();
        var server = Guid.CreateVersion7();

        // Fail -> requeue -> fail again: must appear ONCE in ListFailedAsync with headers populated.
        var dup = await client.EnqueueAsync(new ProdTestArgs("dup"), new EnqueueOptions
        {
            Headers = new Dictionary<string, string> { ["x-k"] = "v1" },
        }, Ct);
        var leased1 = Assert.Single(await store.DequeueAsync("prod", 1, server, TimeSpan.FromMinutes(1), Ct));
        await store.FailAsync(leased1.Id, leased1.LeaseId, server, JobEventKind.Failed, "err1", null, Ct);
        Assert.Equal(RequeueResult.Requeued, await client.RequeueAsync(dup.Id!.Value, Ct));
        var leased2 = Assert.Single(await store.DequeueAsync("prod", 1, server, TimeSpan.FromMinutes(1), Ct));
        await store.FailAsync(leased2.Id, leased2.LeaseId, server, JobEventKind.Failed, "err2", null, Ct);

        var failed = await client.ListFailedAsync(new FailedJobFilter(Queue: "prod", Type: "prod.test"), Ct);
        var single = Assert.Single(failed);
        Assert.Equal(dup.Id.Value, single.Id);
        Assert.Equal("v1", single.Headers?["x-k"]);

        // RequeueMany across multiple 50-item chunks (>50 jobs).
        var bulkArgs = Enumerable.Range(0, 65).Select(i => new ProdTestArgs($"b{i}")).ToList();
        await client.EnqueueManyAsync(bulkArgs, ct: Ct);
        var allLeased = await store.DequeueAsync("prod", 65, server, TimeSpan.FromMinutes(1), Ct);
        foreach (var l in allLeased)
        {
            await store.FailAsync(l.Id, l.LeaseId, server, JobEventKind.Failed, "bulk", null, Ct);
        }

        var bulkRes = await client.RequeueManyAsync(new FailedJobFilter(Queue: "prod", Limit: 100), Ct);
        Assert.Equal(66, bulkRes.Requeued);
        Assert.Equal(0, bulkRes.Skipped);
        Assert.Empty(await client.ListFailedAsync(new FailedJobFilter(Queue: "prod"), Ct));
    }

    [Fact]
    public async Task JobInfo_hydrates_cancel_reason_on_GetAsync_and_ListBatchJobsAsync()
    {
        await using var sp = BuildProvider();
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();

        var wf = await client.Workflow().StartBatch(b => b.Enqueue(new ProdTestArgs("c1"))).SubmitAsync(Ct);
        var batchId = Assert.Single(wf.Batches);
        var leased = Assert.Single(await store.DequeueAsync("prod", 1, Guid.CreateVersion7(), TimeSpan.FromMinutes(1), Ct));
        Assert.Equal(CancelResult.CancellationRequested, await client.CancelAsync(new JobId(leased.Id), "stop-now", Ct));

        var info = await client.GetAsync(new JobId(leased.Id), Ct);
        Assert.True(info!.CancellationRequested);
        Assert.Equal("stop-now", info.CancelReason);

        var member = Assert.Single(await client.ListBatchJobsAsync(batchId, ct: Ct));
        Assert.Equal("stop-now", member.CancelReason);
    }

    [Fact]
    public async Task Upgrade_from_V003_with_existing_partitions_runs_V005_online_and_preserves_read_jobs()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct, migrate: false);
        var runner = new MigrationRunner(db.DataSource, db.Schema, TimeSpan.FromSeconds(5));
        await runner.MigrateCoreAsync(PgBoltMigrations.All.Take(3).ToList(), Ct);

        // Create a real jobs partition BEFORE applying V004 + V005.
        await new PartitionManager(db.Admin, db.Schema, 80, TimeSpan.FromSeconds(5)).EnsureAsync(1, Ct);
        var partCount = await db.ScalarAsync<long>(
            "SELECT count(*) FROM pg_inherits WHERE inhparent = to_regclass(@t)", ("t", $"{db.Schema}.jobs"));
        Assert.Equal(3L, partCount);

        var applied = await runner.MigrateAsync(Ct);
        Assert.Equal(4, applied); // V004 + V005 + V006 + V007

        Assert.True(await db.ScalarAsync<bool>("SELECT to_regprocedure('{schema}.read_jobs(uuid[])') IS NOT NULL"));
        Assert.True(await db.ScalarAsync<bool>("SELECT to_regprocedure('{schema}.read_jobs_v2(uuid[])') IS NOT NULL"));
        Assert.True(await db.ScalarAsync<bool>("SELECT to_regprocedure('{schema}.read_jobs_v3(uuid[])') IS NOT NULL"));
        Assert.True(await db.ScalarAsync<bool>("SELECT to_regclass('{schema}.batches_deadline') IS NOT NULL"));
        Assert.True(await db.ScalarAsync<bool>("SELECT to_regclass('{schema}.queue_deadline') IS NOT NULL"));
        Assert.True(await db.ScalarAsync<bool>("SELECT pg_get_indexdef(to_regclass('{schema}.jobs_parent')) LIKE '%ARRAY[1, 2, 3, 4, 6, 7, 8, 9]%'"));

        // Every child partition has a valid attached jobs_parent index.
        Assert.Equal(0L, await db.ScalarAsync<long>("""
            SELECT count(*) FROM pg_inherits i
            WHERE i.inhparent = to_regclass(@t)
              AND NOT EXISTS (
                  SELECT 1 FROM pg_index x
                  JOIN pg_inherits p ON p.inhrelid = x.indexrelid
                  WHERE x.indrelid = i.inhrelid AND p.inhparent = to_regclass(@idx) AND x.indisvalid
              )
            """, ("t", $"{db.Schema}.jobs"), ("idx", $"{db.Schema}.jobs_parent")));

        // Verify HOT fillfactors on stats_minutes & batches, and NO fillfactor on queue.
        Assert.Contains("fillfactor=80", await db.ScalarAsync<string[]>("SELECT coalesce(reloptions, ARRAY[]::text[]) FROM pg_class WHERE oid = to_regclass('{schema}.stats_minutes')"));
        Assert.Contains("fillfactor=80", await db.ScalarAsync<string[]>("SELECT coalesce(reloptions, ARRAY[]::text[]) FROM pg_class WHERE oid = to_regclass('{schema}.batches')"));
        Assert.DoesNotContain("fillfactor=80", await db.ScalarAsync<string[]>("SELECT coalesce(reloptions, ARRAY[]::text[]) FROM pg_class WHERE oid = to_regclass('{schema}.queue')"));
    }

    [Fact]
    public async Task NonTx_concurrent_index_does_not_abort_on_short_lock_timeout_with_unrelated_open_tx()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct, migrate: true);
        var runner = new MigrationRunner(db.DataSource, db.Schema, TimeSpan.FromMilliseconds(100));

        // Hold an unrelated transaction open longer than lockTimeout (100ms) while CONCURRENTLY runs.
        await using var blockerConn = await db.Admin.OpenConnectionAsync(Ct);
        await using var blockerTx = await blockerConn.BeginTransactionAsync(Ct);
        await using (var probe = new NpgsqlCommand("SELECT 1", blockerConn, blockerTx))
        {
            await probe.ExecuteScalarAsync(Ct);
        }

        var releaseTask = Task.Run(async () =>
        {
            await Task.Delay(300, Ct);
            await blockerTx.CommitAsync(Ct);
        }, Ct);

        var migrations = new List<Migration>(PgBoltMigrations.All)
        {
            new(PgBoltMigrations.LatestVersion + 1, "concurrent_probe",
                "-- pgbolt: no-transaction\nCREATE INDEX CONCURRENTLY IF NOT EXISTS idx_servers_started ON {schema}.servers (started_at);"),
        };

        Assert.Equal(1, await runner.MigrateCoreAsync(migrations, Ct));
        await releaseTask;
        Assert.True(await db.ScalarAsync<bool>("SELECT to_regclass('{schema}.idx_servers_started') IS NOT NULL"));
    }

    [Fact]
    public async Task EnqueueMany_short_circuit_filter_returns_filter_result_and_skips_db()
    {
        var sentinelAll = new EnqueueResult(new JobId(Guid.CreateVersion7()), Created: false);
        var sentinelMix = new EnqueueResult(new JobId(Guid.CreateVersion7()), Created: false);

        // (a) 1-item short-circuit must NOT open a DB connection at all.
        await using (var spNoDb = BuildProvider(o =>
                     {
                         o.ConnectionString = "Host=127.0.0.1;Port=1;Timeout=1;Command Timeout=1";
                         o.AddEnqueueFilter<ShortCircuitFilter>();
                     }, s => s.AddSingleton(new ShortCircuitRule(_ => true, sentinelAll))))
        {
            var clientNoDb = spNoDb.GetRequiredService<IJobClient>();
            var allRes = await clientNoDb.EnqueueManyAsync([new ProdTestArgs("skip")], ct: Ct);
            Assert.Equal([sentinelAll], allRes);
        }

        // (b1) Mixed: item 0 passes, item 1 short-circuits.
        await using (var sp1 = BuildProvider(o => o.AddEnqueueFilter<ShortCircuitFilter>(),
                         s => s.AddSingleton(new ShortCircuitRule(i => i == 1, sentinelMix))))
        {
            await sp1.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
            var client = sp1.GetRequiredService<IJobClient>();
            var res = await client.EnqueueManyAsync([new ProdTestArgs("keep"), new ProdTestArgs("skip")], ct: Ct);
            Assert.Equal(2, res.Count);
            Assert.True(res[0].Created);
            Assert.NotNull(res[0].Id);
            Assert.Equal(sentinelMix, res[1]);
            Assert.NotNull(await client.GetAsync(res[0].Id!.Value, Ct));
            Assert.Null(await client.GetAsync(sentinelMix.Id!.Value, Ct));
        }

        // (b2) Mixed: item 0 short-circuits, item 1 passes.
        await using (var sp2 = BuildProvider(o => o.AddEnqueueFilter<ShortCircuitFilter>(),
                         s => s.AddSingleton(new ShortCircuitRule(i => i == 0, sentinelMix))))
        {
            await sp2.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
            var client = sp2.GetRequiredService<IJobClient>();
            var res = await client.EnqueueManyAsync([new ProdTestArgs("skip"), new ProdTestArgs("keep")], ct: Ct);
            Assert.Equal(2, res.Count);
            Assert.Equal(sentinelMix, res[0]);
            Assert.True(res[1].Created);
            Assert.NotNull(res[1].Id);
            Assert.Null(await client.GetAsync(sentinelMix.Id!.Value, Ct));
            Assert.NotNull(await client.GetAsync(res[1].Id!.Value, Ct));
        }
    }

    [Fact]
    public async Task AddToBatchAsync_throws_when_filter_sets_UniqueKey()
    {
        await using var sp = BuildProvider(o => o.AddEnqueueFilter<SetUniqueKeyFilter>());
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var batchId = await client.CreateOpenBatchAsync(ct: Ct);

        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.AddToBatchAsync(batchId, new ProdTestArgs("bad"), ct: Ct).AsTask());
    }

    [Fact]
    public async Task Upgrade_from_V003_manual_GetScript_attaches_partitions_and_retry_drops_invalid_indexes()
    {
        // (a) Manual GetScript(schema, fromVersion: 3) on a V003 DB with existing jobs partitions.
        await using (var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct, migrate: false))
        {
            var runner = new MigrationRunner(db.DataSource, db.Schema, TimeSpan.FromSeconds(5));
            await runner.MigrateCoreAsync(PgBoltMigrations.All.Take(3).ToList(), Ct);
            await new PartitionManager(db.Admin, db.Schema, 80, TimeSpan.FromSeconds(5)).EnsureAsync(1, Ct);

            var script = PgBoltMigrations.GetScript(db.Schema, fromVersion: 3);
            foreach (var stmt in MigrationRunner.SplitStatements(script))
            {
                await db.ExecAsync(stmt);
            }

            Assert.True(await db.ScalarAsync<bool>(
                "SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass(@idx)",
                ("idx", $"{db.Schema}.jobs_parent")));
            Assert.Equal(0L, await db.ScalarAsync<long>("""
                SELECT count(*) FROM pg_inherits i
                WHERE i.inhparent = to_regclass(@t)
                  AND NOT EXISTS (
                      SELECT 1 FROM pg_index x
                      JOIN pg_inherits p ON p.inhrelid = x.indexrelid
                      WHERE x.indrelid = i.inhrelid AND p.inhparent = to_regclass(@idx) AND x.indisvalid
                  )
                """, ("t", $"{db.Schema}.jobs"), ("idx", $"{db.Schema}.jobs_parent")));
        }

        // (b) Re-running V005 via MigrationRunner when stale INVALID *_v2 indexes exist.
        await using (var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct, migrate: false))
        {
            var runner = new MigrationRunner(db.DataSource, db.Schema, TimeSpan.FromSeconds(5));
            await runner.MigrateCoreAsync(PgBoltMigrations.All.Take(4).ToList(), Ct);
            await new PartitionManager(db.Admin, db.Schema, 80, TimeSpan.FromSeconds(5)).EnsureAsync(1, Ct);

            var partName = await db.ScalarAsync<string>(
                "SELECT pc.relname FROM pg_inherits i JOIN pg_class pc ON pc.oid = i.inhrelid WHERE i.inhparent = to_regclass(@t) ORDER BY pc.relname LIMIT 1",
                ("t", $"{db.Schema}.jobs"));

            await db.ExecAsync($"CREATE INDEX queue_await_jobs_v2 ON {db.Schema}.queue (parent_id) WHERE await_condition IN (1, 2, 6, 7)");
            await db.ExecAsync($"CREATE INDEX batches_await_jobs_v2 ON {db.Schema}.batches (parent_id) WHERE state = 1 AND condition IN (1, 2, 6, 7)");
            await db.ExecAsync($"CREATE INDEX batches_deadline ON {db.Schema}.batches (deadline_at) WHERE deadline_at IS NOT NULL AND state <> 2");
            await db.ExecAsync($"CREATE INDEX \"{partName}_parent_v2\" ON {db.Schema}.\"{partName}\" (parent_id, id) WHERE continuation IN (1, 2, 3, 4, 6, 7, 8, 9)");
            await db.ExecAsync($"""
                UPDATE pg_index SET indisvalid = false
                WHERE indexrelid IN (
                    to_regclass('{db.Schema}.queue_await_jobs_v2'),
                    to_regclass('{db.Schema}.batches_await_jobs_v2'),
                    to_regclass('{db.Schema}.batches_deadline'),
                    to_regclass('{db.Schema}."{partName}_parent_v2"')
                )
                """);

            Assert.Equal(3, await runner.MigrateAsync(Ct)); // V005 + V006 + V007

            foreach (var name in new[] { "queue_await_jobs", "batches_await_jobs", "batches_deadline", "jobs_parent" })
            {
                Assert.True(await db.ScalarAsync<bool>(
                    "SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass(@idx)",
                    ("idx", $"{db.Schema}.{name}")), $"Index {name} should be valid");
            }
        }
    }

    [Fact]
    public async Task CancelBatch_and_expiry_propagate_cancel_reason_to_nested_batches()
    {
        await using var sp = BuildProvider();
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();

        // Explicit cancel with reason.
        var wf1 = await client.Workflow()
            .StartBatch(outer => outer.StartBatch(inner => inner.Enqueue(new ProdTestArgs("nested-1"))))
            .SubmitAsync(Ct);
        var outer1 = wf1.Batches[0];
        var inner1 = wf1.Batches[1];
        var member1 = Assert.Single(await client.ListBatchJobsAsync(inner1, ct: Ct)).Id;

        Assert.Equal(BatchCancelResult.CancellationRequested, await client.CancelBatchAsync(outer1, "outer-stop", Ct));
        await store.CancelMembersAsync(10, 100, 10, TimeSpan.FromSeconds(1), Ct);

        var info1 = await client.GetAsync(member1, Ct);
        Assert.Equal(JobState.Cancelled, info1!.State);
        Assert.Equal("outer-stop", info1.CancelReason);
        Assert.Contains(info1.Events, e => e.Kind == JobEventKind.Cancelled && e.Message == "outer-stop");

        // Expiry via CancelExpiredBatchesAsync.
        var wf2 = await client.Workflow(new WorkflowOptions { Timeout = TimeSpan.FromMinutes(1) })
            .StartBatch(outer => outer.StartBatch(inner => inner.Enqueue(new ProdTestArgs("nested-2"))))
            .SubmitAsync(Ct);
        var outer2 = wf2.Batches[0];
        var inner2 = wf2.Batches[1];
        var member2 = Assert.Single(await client.ListBatchJobsAsync(inner2, ct: Ct)).Id;

        await _db.ExecAsync($"UPDATE {_db.Schema}.batches SET deadline_at = now() - interval '1 minute' WHERE id = '{outer2.Value}'");
        Assert.Equal(1, await store.CancelExpiredBatchesAsync(10, Ct));
        await store.CancelMembersAsync(10, 100, 10, TimeSpan.FromSeconds(1), Ct);

        var info2 = await client.GetAsync(member2, Ct);
        Assert.Equal(JobState.Cancelled, info2!.State);
        Assert.Equal("workflow timeout", info2.CancelReason);
        Assert.Contains(info2.Events, e => e.Kind == JobEventKind.Cancelled && e.Message == "workflow timeout");
    }

    [Fact]
    public async Task GetAsync_returns_cancel_reason_after_job_reaches_Cancelled()
    {
        await using var sp = BuildProvider();
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();

        var enq = await client.EnqueueAsync(new ProdTestArgs("cancel-me"), ct: Ct);
        Assert.Equal(CancelResult.Cancelled, await client.CancelAsync(enq.Id!.Value, "user-cancelled", Ct));

        var info = await client.GetAsync(enq.Id.Value, Ct);
        Assert.Equal(JobState.Cancelled, info!.State);
        Assert.Equal("user-cancelled", info.CancelReason);
    }

    private sealed record ShortCircuitRule(Func<int, bool> ShouldSkip, EnqueueResult Result);

    private sealed class ShortCircuitFilter(ShortCircuitRule rule) : IEnqueueFilter
    {
        private int _index;

        public ValueTask<EnqueueResult> InvokeAsync(JobEnqueuingContext context, JobEnqueueDelegate next)
        {
            var i = Interlocked.Increment(ref _index) - 1;
            return rule.ShouldSkip(i) ? new ValueTask<EnqueueResult>(rule.Result) : next();
        }
    }

    private sealed class SetUniqueKeyFilter : IEnqueueFilter
    {
        public ValueTask<EnqueueResult> InvokeAsync(JobEnqueuingContext context, JobEnqueueDelegate next)
        {
            context.UniqueKey = "injected-by-filter";
            return next();
        }
    }

    private sealed class WaveFilter : IEnqueueFilter
    {
        public ValueTask<EnqueueResult> InvokeAsync(JobEnqueuingContext context, JobEnqueueDelegate next)
        {
            context.Headers["x-wave"] = "wave-f2a";
            return next();
        }
    }
}
