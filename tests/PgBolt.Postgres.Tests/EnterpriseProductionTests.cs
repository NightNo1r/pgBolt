using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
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

[Job("ent.test", Queue = "ent", MaxAttempts = 2)]
public sealed record EntArgs(string Value);

public sealed class EntJob : IJob<EntArgs>
{
    public Task ExecuteAsync(EntArgs args, JobContext context, CancellationToken cancellationToken) => Task.CompletedTask;
}

[JsonSerializable(typeof(EntArgs))]
internal sealed partial class EntJson : JsonSerializerContext;

public sealed class EnterpriseProductionTests(PostgresFixture pg)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static ServiceProvider BuildSp(TestDb db, Action<PgBoltOptions>? extra = null, Action<IServiceCollection>? reg = null)
    {
        var services = new ServiceCollection();
        services.AddPgBolt(o =>
        {
            o.DataSource = db.DataSource;
            o.Schema = db.Schema;
            o.AddJobs(b => b.AddExecutor<EntArgs, EntJob>(
                new JobDescriptor("ent.test", "ent", 2, 0, null), EntJson.Default.EntArgs));
            extra?.Invoke(o);
        });
        reg?.Invoke(services);
        return services.BuildServiceProvider();
    }

    [Fact]
    public async Task Upgrade_V001_to_V007_with_partitions_and_live_rows_succeeds()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct, migrate: false);
        var runner = new MigrationRunner(db.DataSource, db.Schema, TimeSpan.FromSeconds(5));
        await runner.MigrateCoreAsync(PgBoltMigrations.All.Take(1).ToList(), Ct);
        await new PartitionManager(db.Admin, db.Schema, 80, TimeSpan.FromSeconds(5)).EnsureAsync(1, Ct);

        var liveId = Guid.CreateVersion7();
        await db.ExecAsync(
            "INSERT INTO {schema}.queue (job_id, queue, priority, run_at, ready, max_attempts) VALUES (@id, 'q', 0, now(), true, 3)",
            ("id", liveId));
        await db.ExecAsync(
            "INSERT INTO {schema}.jobs (id, type, queue, priority, args, state, max_attempts, created_at) VALUES (@id, 'ent.test', 'q', 0, '{}'::jsonb, 0, 3, now())",
            ("id", liveId));

        var applied = await runner.MigrateAsync(Ct);
        Assert.Equal(PgBoltMigrations.All.Count - 1, applied);
        Assert.Equal(7, await runner.GetCurrentVersionAsync(Ct));
        Assert.True(await db.ScalarAsync<bool>("SELECT to_regprocedure('{schema}.read_jobs_v3(uuid[])') IS NOT NULL"));
        Assert.True(await db.ScalarAsync<bool>("SELECT to_regclass('{schema}.queue_rate_limits') IS NOT NULL"));
        Assert.True(await db.ScalarAsync<bool>("SELECT to_regclass('{schema}.audit_log') IS NOT NULL"));
        Assert.True(await db.ScalarAsync<bool>("SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass('{schema}.queue_deadline')"));

        // Verify live row survived and can be read through read_jobs_v3.
        Assert.Equal(1L, await db.ScalarAsync<long>("SELECT count(*) FROM {schema}.read_jobs_v3(ARRAY[@id]::uuid[])", ("id", liveId)));
    }

    [Fact]
    public async Task Recurring_enqueue_preserves_w3c_trace_state_and_baggage()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        var store = new PgBoltStore(db.DataSource, db.Schema, usePreparedStatements: false);
        var id = Guid.CreateVersion7();
        var batch = new EnqueueBatch("ent.test", "ent", 0, 2, null,
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            TimeSpan.Zero, [id], ["""{"Value":"r"}"""], [null], [null])
        {
            RecurringIds = ["rec-trace"],
            ScheduledAtUtc = [null],
            TraceState = "vendor=val",
            Baggage = "tenant=acme",
        };

        var res = await store.EnqueueAsync(batch, null, Ct);
        Assert.True(res[0].Created);

        var leased = Assert.Single(await store.DequeueAsync("ent", 1, Guid.NewGuid(), TimeSpan.FromMinutes(1), Ct));
        Assert.Equal("vendor=val", leased.TraceState);
        Assert.Equal("tenant=acme", leased.Baggage);
    }

    [Fact]
    public void DataSourceFactory_detects_multi_host_connection_string()
    {
        Assert.False(PgBoltDataSourceFactory.IsMultiHost("Host=localhost;Database=pgbolt"));
        Assert.True(PgBoltDataSourceFactory.IsMultiHost("Host=pg1:5432,pg2:5432;Database=pgbolt"));

        using var multi = PgBoltDataSourceFactory.Create(
            "Host=pg1:5432,pg2:5432;Database=pgbolt;Username=postgres", usePreparedStatements: false);
        Assert.IsType<NpgsqlMultiHostDataSource>(multi);
    }

    [Theory]
    [InlineData(PostgresErrorCodes.DeadlockDetected)]
    [InlineData(PostgresErrorCodes.SerializationFailure)]
    [InlineData(PostgresErrorCodes.AdminShutdown)]
    [InlineData(PostgresErrorCodes.CrashShutdown)]
    [InlineData(PostgresErrorCodes.CannotConnectNow)]
    [InlineData(PostgresErrorCodes.TooManyConnections)]
    [InlineData(PostgresErrorCodes.ReadOnlySqlTransaction)]
    [InlineData("08006")]
    public async Task DbRetry_retries_expanded_transient_sqlstates(string sqlState)
    {
        var calls = 0;
        var value = await DbRetry.RunAsync(
            _ => ++calls < 3 ? throw new PostgresException("boom", "ERROR", "ERROR", sqlState) : Task.FromResult(7),
            Ct);
        Assert.Equal(7, value);
        Assert.Equal(3, calls);
    }

    [Fact]
    public async Task DbRetry_retries_pool_timeout_exception()
    {
        var calls = 0;
        var value = await DbRetry.RunAsync(
            _ => ++calls < 2 ? throw new TimeoutException("pool exhausted") : Task.FromResult(9),
            Ct);
        Assert.Equal(9, value);
        Assert.Equal(2, calls);
    }

    [Fact]
    public void Options_validate_timeouts_and_max_headers_bytes()
    {
        var o1 = new PgBoltOptions { ConnectionString = "Host=x", StatementTimeout = TimeSpan.Zero };
        Assert.Throws<InvalidOperationException>(() => o1.Validate());

        var o2 = new PgBoltOptions { ConnectionString = "Host=x", IdleInTransactionTimeout = TimeSpan.FromSeconds(-1) };
        Assert.Throws<InvalidOperationException>(() => o2.Validate());

        var o3 = new PgBoltOptions { ConnectionString = "Host=x", MaxHeadersBytes = -1 };
        Assert.Throws<InvalidOperationException>(() => o3.Validate());
    }

    [Fact]
    public async Task Keyed_di_isolates_two_schemas_in_one_host()
    {
        await using var dbA = await TestDb.CreateAsync(pg, ConnectionMode.Direct, migrate: false);
        await using var dbB = await TestDb.CreateAsync(pg, ConnectionMode.Direct, migrate: false);

        var services = new ServiceCollection();
        services.AddKeyedPgBolt("a", o =>
        {
            o.DataSource = dbA.DataSource;
            o.Schema = dbA.Schema;
            o.AddJobs(b => b.AddExecutor<EntArgs, EntJob>(new JobDescriptor("ent.test", "ent", 2, 0, null), EntJson.Default.EntArgs));
        });
        services.AddKeyedPgBolt("b", o =>
        {
            o.DataSource = dbB.DataSource;
            o.Schema = dbB.Schema;
            o.AddJobs(b => b.AddExecutor<EntArgs, EntJob>(new JobDescriptor("ent.test", "ent", 2, 0, null), EntJson.Default.EntArgs));
        });
        Assert.Throws<InvalidOperationException>(() =>
            services.AddKeyedPgBolt("a", o => o.ConnectionString = "Host=x"));

        await using var sp = services.BuildServiceProvider();
        foreach (var hosted in sp.GetServices<IHostedService>())
        {
            await hosted.StartAsync(Ct);
        }

        var clientA = sp.GetRequiredKeyedService<IJobClient>("a");
        var clientB = sp.GetRequiredKeyedService<IJobClient>("b");

        var idA = (await clientA.EnqueueAsync(new EntArgs("from-a"), ct: Ct)).Id!.Value;
        Assert.NotNull(await clientA.GetAsync(idA, Ct));
        Assert.Null(await clientB.GetAsync(idA, Ct));

        var idB = (await clientB.EnqueueAsync(new EntArgs("from-b"), ct: Ct)).Id!.Value;
        Assert.NotNull(await clientB.GetAsync(idB, Ct));
        Assert.Null(await clientA.GetAsync(idB, Ct));
    }

    [Fact]
    public async Task Workflow_runs_enqueue_filters_and_enforces_job_only_timeout()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var sp = BuildSp(db, o => o.AddEnqueueFilter<HeaderTagFilter>());
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);

        var client = sp.GetRequiredService<IJobClient>();
        var wf = await client.Workflow(new WorkflowOptions { Timeout = TimeSpan.FromSeconds(30) })
            .Enqueue(new EntArgs("step1"))
            .SubmitAsync(Ct);
        var jobId = Assert.Single(wf.Jobs);

        var info = await client.GetAsync(jobId, Ct);
        Assert.NotNull(info);
        Assert.Equal("wf-tagged", info!.Headers!["x-filter"]);
        Assert.True(await db.ScalarAsync<bool>(
            "SELECT deadline_at IS NOT NULL FROM {schema}.queue WHERE job_id = @id", ("id", jobId.Value)));

        // Expire deadline and verify CancelExpiredJobsAsync cancels it via queue_deadline.
        await db.ExecAsync("UPDATE {schema}.queue SET deadline_at = now() - interval '1 second' WHERE job_id = @id",
            ("id", jobId.Value));
        var store = sp.GetRequiredService<PgBoltStore>();
        Assert.Equal(1, await store.CancelExpiredJobsAsync(100, Ct));
        Assert.Equal(JobState.Cancelled, (await client.GetAsync(jobId, Ct))!.State);
    }

    [Fact]
    public async Task Streaming_batch_lifecycle_and_state_filtering()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var sp = BuildSp(db);
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();

        // Empty open batch seals directly to Succeeded.
        var emptyBatch = await client.CreateOpenBatchAsync(ct: Ct);
        Assert.Equal(BatchState.Building, (await client.GetBatchAsync(emptyBatch, Ct))!.State);
        Assert.True(await client.SealBatchAsync(emptyBatch, Ct));
        Assert.Equal(BatchState.Succeeded, (await client.GetBatchAsync(emptyBatch, Ct))!.State);
        Assert.False(await client.SealBatchAsync(emptyBatch, Ct));

        // Open batch with > 500 members chunks cleanly across round trips.
        var batchId = await client.CreateOpenBatchAsync(new BatchOptions(Timeout: TimeSpan.FromMinutes(5)), Ct);
        var items = Enumerable.Range(0, 520).Select(i => new EntArgs($"item-{i}")).ToArray();
        var ids = await client.AddManyToBatchAsync(batchId, items, ct: Ct);
        Assert.Equal(520, ids.Count);
        Assert.Equal(520, (await client.GetBatchAsync(batchId, Ct))!.Total);
        Assert.True(await client.SealBatchAsync(batchId, Ct));
        Assert.Equal(BatchState.Active, (await client.GetBatchAsync(batchId, Ct))!.State);

        var enqueued = await client.ListBatchJobsAsync(batchId, JobState.Enqueued, limit: 1000, ct: Ct);
        Assert.Equal(520, enqueued.Count);
        Assert.Empty(await client.ListBatchJobsAsync(batchId, JobState.Failed, limit: 100, ct: Ct));
    }

    [Fact]
    public async Task Delete_purge_reschedule_and_batch_failed_filter()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var sp = BuildSp(db);
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();

        // Scheduled job cannot be deleted, can be rescheduled.
        var schedId = (await client.EnqueueAsync(new EntArgs("sched"),
            new EnqueueOptions { Delay = TimeSpan.FromHours(1) }, Ct)).Id!.Value;
        Assert.False(await client.DeleteAsync(schedId, Ct));

        var target = DateTimeOffset.UtcNow.AddMinutes(30);
        Assert.True(await client.RescheduleAsync(schedId, target, Ct));
        Assert.True(await client.RescheduleAsync(schedId, TimeSpan.Zero, Ct));
        Assert.Equal(JobState.Enqueued, (await client.GetAsync(schedId, Ct))!.State);

        // Create a batch with one failed job and one unrelated failed job.
        var batch = await client.CreateOpenBatchAsync(ct: Ct);
        var bIds = await client.AddManyToBatchAsync(batch, [new EntArgs("bfail")], ct: Ct);
        await client.SealBatchAsync(batch, Ct);
        var otherId = (await client.EnqueueAsync(new EntArgs("ofail"), ct: Ct)).Id!.Value;

        var leased = await store.DequeueAsync("ent", 10, Guid.NewGuid(), TimeSpan.FromMinutes(1), Ct);
        foreach (var j in leased)
        {
            if (j.Id == bIds[0].Value || j.Id == otherId.Value)
            {
                await store.FailAsync(j.Id, j.LeaseId, Guid.NewGuid(), JobEventKind.Failed, "err", "ex", Ct);
            }
        }

        var filtered = await client.ListFailedAsync(new FailedJobFilter(BatchId: batch), Ct);
        Assert.Equal(bIds[0], Assert.Single(filtered).Id);

        Assert.Equal(1, await client.PurgeFailedAsync(new FailedJobFilter(BatchId: batch), ct: Ct));
        Assert.Null(await client.GetAsync(bIds[0], Ct));
        Assert.NotNull(await client.GetAsync(otherId, Ct));
        Assert.True(await client.DeleteAsync(otherId, Ct));
        Assert.Null(await client.GetAsync(otherId, Ct));
    }

    [Fact]
    public async Task Unique_scope_replaced_flag_and_on_terminal_cooldown()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var sp = BuildSp(db);
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();

        // Queue scope allows same key on two different queues.
        var q1 = await client.EnqueueAsync(new EntArgs("1"),
            new EnqueueOptions { Queue = "alpha", UniqueKey = "k", UniqueScope = UniqueKeyScope.Queue }, Ct);
        var q2 = await client.EnqueueAsync(new EntArgs("2"),
            new EnqueueOptions { Queue = "beta", UniqueKey = "k", UniqueScope = UniqueKeyScope.Queue }, Ct);
        Assert.True(q1.Created);
        Assert.True(q2.Created);

        // Replace returns Replaced = true.
        var replaced = await client.EnqueueAsync(new EntArgs("1-new"),
            new EnqueueOptions { Queue = "alpha", UniqueKey = "k", UniqueScope = UniqueKeyScope.Queue, UniqueConflict = UniqueConflictPolicy.Replace }, Ct);
        Assert.False(replaced.Created);
        Assert.True(replaced.Replaced);
        Assert.Equal(q1.Id, replaced.Id);

        // OnTerminal cooldown suppresses re-enqueue after final Fail.
        var term = await client.EnqueueAsync(new EntArgs("fail-cd"), new EnqueueOptions
        {
            Queue = "cdq",
            UniqueKey = "cd-fail",
            UniqueCooldown = TimeSpan.FromMinutes(5),
            UniqueCooldownTrigger = UniqueCooldownTrigger.OnTerminal,
        }, Ct);
        Assert.True(term.Created);
        var leased = Assert.Single(await store.DequeueAsync("cdq", 1, Guid.NewGuid(), TimeSpan.FromMinutes(1), Ct));
        Assert.Equal(FailOutcome.Failed, await store.FailAsync(leased.Id, leased.LeaseId, Guid.NewGuid(), JobEventKind.Failed, "boom", null, Ct));

        var suppressed = await client.EnqueueAsync(new EntArgs("fail-cd-2"), new EnqueueOptions
        {
            Queue = "cdq",
            UniqueKey = "cd-fail",
            UniqueCooldown = TimeSpan.FromMinutes(5),
            UniqueCooldownTrigger = UniqueCooldownTrigger.OnTerminal,
        }, Ct);
        Assert.False(suppressed.Created);
        Assert.Null(suppressed.Id);

        // OnTerminal cooldown also suppresses re-enqueue after Cancel of queued job.
        var cancelJob = await client.EnqueueAsync(new EntArgs("cancel-cd"), new EnqueueOptions
        {
            Queue = "cdq",
            UniqueKey = "cd-cancel",
            UniqueCooldown = TimeSpan.FromMinutes(5),
            UniqueCooldownTrigger = UniqueCooldownTrigger.OnTerminal,
        }, Ct);
        Assert.Equal(CancelResult.Cancelled, await client.CancelAsync(cancelJob.Id!.Value, "stop", Ct));
        var suppressed2 = await client.EnqueueAsync(new EntArgs("cancel-cd-2"), new EnqueueOptions
        {
            Queue = "cdq",
            UniqueKey = "cd-cancel",
            UniqueCooldown = TimeSpan.FromMinutes(5),
            UniqueCooldownTrigger = UniqueCooldownTrigger.OnTerminal,
        }, Ct);
        Assert.False(suppressed2.Created);
    }

    [Fact]
    public async Task Queue_pause_resume_preserves_override_and_cluster_rate_limit_caps_dequeue()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var sp = BuildSp(db);
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var qm = sp.GetRequiredService<IQueueSettingsManager>();
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();

        await qm.SetConcurrencyOverrideAsync("ent", 5, "admin", Ct);
        await qm.PauseQueueAsync("ent", Ct);
        var paused = await qm.GetAsync("ent", Ct);
        Assert.True(paused!.ExplicitlyPaused);
        Assert.True(paused.Paused);
        Assert.Equal(5, paused.OverrideMaxConcurrency);

        await qm.SetClusterRateLimitAsync("ent", 2.0, Ct);
        Assert.Equal(2.0, (await qm.GetAsync("ent", Ct))!.ClusterMaxJobsPerSecond);

        for (var i = 0; i < 5; i++)
        {
            await client.EnqueueAsync(new EntArgs($"r-{i}"), ct: Ct);
        }

        // While paused, EffectiveLimit == 0 -> leases 0 jobs.
        var whilePaused = await store.DequeueLimitedAsync("ent", 5, Guid.NewGuid(), TimeSpan.FromMinutes(1), Ct, clusterMaxJobsPerSecond: 2.0);
        Assert.Empty(whilePaused.Jobs);
        Assert.True(whilePaused.LimitReached);

        await qm.ResumeQueueAsync("ent", Ct);
        var resumed = await qm.GetAsync("ent", Ct);
        Assert.False(resumed!.Paused);
        Assert.Equal(5, resumed.OverrideMaxConcurrency);

        // Cluster token bucket burst = max(1, rate) = 2 -> leases at most 2 immediately.
        var burst = await store.DequeueLimitedAsync("ent", 5, Guid.NewGuid(), TimeSpan.FromMinutes(1), Ct, clusterMaxJobsPerSecond: 2.0);
        Assert.Equal(2, burst.Jobs.Count);
        var empty = await store.DequeueLimitedAsync("ent", 5, Guid.NewGuid(), TimeSpan.FromMinutes(1), Ct, clusterMaxJobsPerSecond: 2.0);
        Assert.Empty(empty.Jobs);
    }

    [Fact]
    public async Task Progress_and_checkpoint_round_trip()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var sp = BuildSp(db);
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();

        var id = (await client.EnqueueAsync(new EntArgs("prog"), ct: Ct)).Id!.Value;
        Assert.True(await store.UpdateProgressAsync(id.Value, 65, "halfway+", Ct));
        Assert.True(await store.SaveCheckpointAsync(id.Value, """{"cursor":42}"""u8.ToArray(), Ct));

        var info = await client.GetAsync(id, Ct);
        Assert.Equal(65, info!.Progress);
        Assert.Equal("halfway+", info.ProgressMessage);

        var leased = Assert.Single(await store.DequeueAsync("ent", 1, Guid.NewGuid(), TimeSpan.FromMinutes(1), Ct));
        Assert.Equal("""{"cursor": 42}""", Encoding.UTF8.GetString(leased.CheckpointUtf8.Span));
    }

    [Fact]
    public async Task Payload_protector_and_max_headers_bytes_and_unwrapper()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var sp = BuildSp(db,
            o => o.MaxHeadersBytes = 32,
            s =>
            {
                s.AddSingleton<IJobPayloadProtector, EnvelopeXorProtector>();
                s.AddSingleton<IDbTransactionUnwrapper, CustomTxUnwrapper>();
            });
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();

        await Assert.ThrowsAsync<ArgumentException>(() => client.EnqueueAsync(new EntArgs("h"),
            new EnqueueOptions { Headers = new Dictionary<string, string> { ["long"] = new('x', 64) } }, Ct).AsTask());

        var id = (await client.EnqueueAsync(new EntArgs("secret"), ct: Ct)).Id!.Value;
        var raw = await db.ScalarAsync<string>("SELECT args::text FROM {schema}.jobs WHERE id = @id", ("id", id.Value));
        Assert.Contains("\"$pgbolt_enc\"", raw);
        Assert.DoesNotContain("secret", raw);

        // Unprotect happens in JobsBuilder before deserialization.
        var leased = Assert.Single(await store.DequeueAsync("ent", 1, Guid.NewGuid(), TimeSpan.FromMinutes(1), Ct));
        var reg = sp.GetRequiredService<JobRegistry>();
        Assert.True(reg.TryGet("ent.test", out var entry));
        await entry.Invoke(sp, leased.ArgsUtf8,
            new JobContext(new JobId(leased.Id), "ent.test", 1, 2, null, null, NullLogger.Instance, queue: "ent"), Ct);
    }

    [Fact]
    public async Task Audit_log_write_and_paginated_filter()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        var store = new PgBoltStore(db.DataSource, db.Schema, usePreparedStatements: false);

        var id1 = await store.WriteAuditLogAsync("alice", "queue.pause", "queue", "q1", "10.0.0.1", "trace-1", "maintenance", Ct);
        var id2 = await store.WriteAuditLogAsync("bob", "job.requeue", "job", "j1", "10.0.0.2", "trace-2", null, Ct);
        Assert.True(id2 > id1);

        var all = await store.ListAuditLogsAsync(limit: 10, ct: Ct);
        Assert.Equal(2, all.Count);
        Assert.Equal(id2, all[0].Id);

        var alice = await store.ListAuditLogsAsync(actor: "alice", ct: Ct);
        Assert.Equal("queue.pause", Assert.Single(alice).Action);

        var page2 = await store.ListAuditLogsAsync(beforeId: id2, ct: Ct);
        Assert.Equal(id1, Assert.Single(page2).Id);
    }

    [Fact]
    public async Task Retention_reports_attached_events_and_handles_pending_detach_finalize()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        var parts = new PartitionManager(db.Admin, db.Schema, 80, TimeSpan.FromSeconds(5));
        await parts.EnsureAsync(1, Ct);
        var oldDay = DateOnly.FromDateTime(DateTime.UtcNow).AddDays(-10);
        await db.ExecAsync(
            $"CREATE TABLE {{schema}}.job_events_{oldDay:yyyyMMdd} (LIKE {{schema}}.job_events INCLUDING DEFAULTS INCLUDING CONSTRAINTS);" +
            $"ALTER TABLE {{schema}}.job_events ATTACH PARTITION {{schema}}.job_events_{oldDay:yyyyMMdd} " +
            $"FOR VALUES FROM ('{oldDay:yyyy-MM-dd} 00:00:00+00') TO ('{oldDay.AddDays(1):yyyy-MM-dd} 00:00:00+00');");

        var runner = new RetentionRunner(db.DataSource, new PgBoltOptions
        {
            DataSource = db.DataSource,
            Schema = db.Schema,
            EventsRetention = TimeSpan.FromDays(3),
            JobsRetention = TimeSpan.FromDays(3),
        }, RetentionTuning.Default);

        var res = await runner.ApplyAsync(Ct);
        Assert.Contains(oldDay, res.DroppedEventsPartitions);
        Assert.True(res.AttachedEventPartitions >= 2);
    }

    [Fact]
    public void WakeupNotifier_signals_completion_signal()
    {
        var wakeup = new InProcessWakeupSignal();
        var completion = new InProcessCompletionSignal();
        var fired = false;
        using var sub = completion.Subscribe(() => fired = true);
        IPgBoltWakeupNotifier notifier = new WakeupNotifierAdapter(wakeup, completion);
        notifier.NotifyWorkflowResolver();
        Assert.True(fired);
    }

    [Fact]
    public void CronSchedule_lru_cache_handles_over_512_entries()
    {
        for (var i = 0; i < 600; i++)
        {
            var minute = i % 60;
            var hour = (i / 60) % 24;
            var schedule = CronSchedule.Parse($"{minute} {hour} * * *", "UTC");
            Assert.NotNull(schedule.After(DateTime.UtcNow));
        }
    }

    [Fact]
    public async Task ProducerSpan_redacts_exception_message_when_redactor_provided()
    {
        Activity? captured = null;
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == PgBoltTelemetry.Source.Name,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a => captured = a,
        };
        ActivitySource.AddActivityListener(listener);

        var inst = new PgBoltInstrumentation(null, TimeProvider.System, null);
        using (var span = ProducerSpan.StartEnqueue(inst, "ent.test", 1))
        {
            span.Fail(new InvalidOperationException("token=secret123"), "ent.test", new SimpleRedactor());
        }

        Assert.NotNull(captured);
        Assert.Equal("REDACTED", captured!.StatusDescription);
        Assert.Equal("REDACTED", captured.GetTagItem("exception.message"));
    }

    private sealed class HeaderTagFilter : IEnqueueFilter
    {
        public ValueTask<EnqueueResult> InvokeAsync(JobEnqueuingContext context, JobEnqueueDelegate next)
        {
            context.Headers["x-filter"] = "wf-tagged";
            return next();
        }
    }

    private sealed class SimpleRedactor : IJobArgsRedactor
    {
        public string RedactArgs(string jobType, string argsJson) => "REDACTED";
        public string RedactException(string jobType, string messageOrStackTrace) => "REDACTED";
    }

    private sealed class EnvelopeXorProtector : IJobPayloadProtector
    {
        public ReadOnlyMemory<byte> Protect(string jobType, ReadOnlyMemory<byte> plainUtf8)
        {
            var b64 = Convert.ToBase64String(plainUtf8.Span);
            return JsonSerializer.SerializeToUtf8Bytes(new Dictionary<string, string> { ["enc"] = b64 });
        }

        public ReadOnlyMemory<byte> Unprotect(string jobType, ReadOnlyMemory<byte> storedUtf8)
        {
            using var doc = JsonDocument.Parse(storedUtf8);
            var b64 = doc.RootElement.GetProperty("enc").GetString()!;
            return Convert.FromBase64String(b64);
        }
    }

    private sealed class CustomTxUnwrapper : IDbTransactionUnwrapper
    {
        public NpgsqlTransaction? Unwrap(DbTransaction transaction) => transaction as NpgsqlTransaction;
    }
}
