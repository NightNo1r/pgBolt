using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PgBolt.Postgres.Client;
using PgBolt.Postgres.Hosting;
using PgBolt.Postgres.Jobs;
using PgBolt.Postgres.Schema;
using PgBolt.Postgres.Storage;
using PgBolt.Testing;

namespace PgBolt.Postgres.Tests;

public sealed class WaveE2ARegressionTests(PostgresFixture pg)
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

    [Theory]
    [InlineData(PostgresErrorCodes.DeadlockDetected, true)]
    [InlineData(PostgresErrorCodes.SerializationFailure, true)]
    [InlineData(PostgresErrorCodes.CannotConnectNow, true)]
    [InlineData(PostgresErrorCodes.TooManyConnections, true)]
    [InlineData(PostgresErrorCodes.ReadOnlySqlTransaction, true)]
    [InlineData(PostgresErrorCodes.AdminShutdown, false)]
    [InlineData(PostgresErrorCodes.CrashShutdown, false)]
    [InlineData("08006", false)]
    [InlineData("08000", false)]
    public void DbRetry_rollback_safe_classification(string sqlState, bool expectedSafe)
    {
        var ex = new PostgresException("boom", "ERROR", "ERROR", sqlState);
        Assert.Equal(expectedSafe, DbRetry.IsRollbackSafe(ex));
        Assert.True(DbRetry.IsRetryable(ex));
    }

    [Fact]
    public async Task DbRetry_rollback_safe_mode_does_not_retry_connection_failure()
    {
        var calls = 0;
        await Assert.ThrowsAsync<PostgresException>(() =>
            DbRetry.RunAsync<int>(_ =>
            {
                calls++;
                throw new PostgresException("lost", "ERROR", "ERROR", "08006");
            }, Ct, rollbackSafeOnly: true));
        Assert.Equal(1, calls);

        calls = 0;
        var ok = await DbRetry.RunAsync(_ =>
            ++calls < 2
                ? throw new PostgresException("deadlock", "ERROR", "ERROR", PostgresErrorCodes.DeadlockDetected)
                : Task.FromResult(7), Ct, rollbackSafeOnly: true);
        Assert.Equal(7, ok);
        Assert.Equal(2, calls);
    }

    [Fact]
    public async Task Batch_add_and_add_many_are_idempotent_on_duplicate_job_ids()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        var store = new PgBoltStore(db.DataSource, db.Schema, usePreparedStatements: false);
        var parentId = await store.CreateOpenBatchAsync(timeout: null, parentBatchId: null, Ct);
        var childId = Guid.CreateVersion7();
        await store.CreateOpenBatchAsync(childId, timeout: null, parentBatchId: parentId, Ct);
        await store.CreateOpenBatchAsync(childId, timeout: null, parentBatchId: parentId, Ct);
        Assert.Equal(1, (await store.GetBatchAsync(parentId, Ct))!.Total);

        var batchId = childId;

        var job1 = Guid.CreateVersion7();
        var (first, firstActivated) = await store.AddToBatchAsync(
            batchId, job1, "ent.test", "ent", 0, 2, null, null, null, null, null, TimeSpan.Zero,
            """{"Value":"one"}""", null, null, Ct);
        Assert.True(first.Created);
        Assert.True(firstActivated);

        var (dup, dupActivated) = await store.AddToBatchAsync(
            batchId, job1, "ent.test", "ent", 0, 2, null, null, null, null, null, TimeSpan.Zero,
            """{"Value":"one"}""", null, null, Ct);
        Assert.True(dup.Created);
        Assert.False(dupActivated);
        Assert.Equal(1, (await store.GetBatchAsync(batchId, Ct))!.Total);

        var job2 = Guid.CreateVersion7();
        var job3 = Guid.CreateVersion7();
        var (many, manyActivated) = await store.AddManyToBatchAsync(
            batchId, "ent.test", "ent", 0, 2, null, null, null, null, null, TimeSpan.Zero,
            [job1, job2, job3],
            ["""{"Value":"one"}"""u8.ToArray(), """{"Value":"two"}"""u8.ToArray(), """{"Value":"three"}"""u8.ToArray()],
            [null, null, null],
            null, Ct);
        Assert.All(many, r => Assert.True(r.Created));
        Assert.True(manyActivated);
        Assert.Equal(3, (await store.GetBatchAsync(batchId, Ct))!.Total);

        var (manyDup, manyDupActivated) = await store.AddManyToBatchAsync(
            batchId, "ent.test", "ent", 0, 2, null, null, null, null, null, TimeSpan.Zero,
            [job1, job2, job3],
            ["""{"Value":"one"}"""u8.ToArray(), """{"Value":"two"}"""u8.ToArray(), """{"Value":"three"}"""u8.ToArray()],
            [null, null, null],
            null, Ct);
        Assert.All(manyDup, r => Assert.True(r.Created));
        Assert.False(manyDupActivated);
        Assert.Equal(3, (await store.GetBatchAsync(batchId, Ct))!.Total);
    }

    [Fact]
    public async Task Retention_finalizes_real_pending_detach_job_events_partition()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        var parts = new PartitionManager(db.Admin, db.Schema, 80, TimeSpan.FromSeconds(5));
        await parts.EnsureAsync(1, Ct);

        var oldDay = DateOnly.FromDateTime(DateTime.UtcNow).AddDays(-10);
        var tableName = $"job_events_{oldDay:yyyyMMdd}";
        await db.ExecAsync(
            $"CREATE TABLE {{schema}}.{tableName} (LIKE {{schema}}.job_events INCLUDING DEFAULTS INCLUDING CONSTRAINTS);" +
            $"ALTER TABLE {{schema}}.job_events ATTACH PARTITION {{schema}}.{tableName} " +
            $"FOR VALUES FROM ('{oldDay:yyyy-MM-dd} 00:00:00+00') TO ('{oldDay.AddDays(1):yyyy-MM-dd} 00:00:00+00');");

        // Hold an older snapshot so DETACH CONCURRENTLY commits phase 1 (inhdetachpending = true) and pauses in phase 2.
        await using (var snapConn = await db.Admin.OpenConnectionAsync(Ct))
        await using (var snapTx = await snapConn.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, Ct))
        {
            await using (var snapCmd = new NpgsqlCommand(
                db.Sql($"SELECT pg_current_xact_id_if_assigned(), count(*) FROM {{schema}}.job_events"), snapConn, snapTx))
            {
                await using var _ = await snapCmd.ExecuteReaderAsync(Ct);
            }

            await using var detachConn = await db.Admin.OpenConnectionAsync(Ct);
            await using var detachCmd = new NpgsqlCommand(
                db.Sql($"ALTER TABLE {{schema}}.job_events DETACH PARTITION {{schema}}.{tableName} CONCURRENTLY"),
                detachConn);
            detachCmd.CommandTimeout = 1;
            try
            {
                await detachCmd.ExecuteNonQueryAsync(Ct);
            }
            catch (NpgsqlException)
            {
                // Expected: phase 2 waited for the open REPEATABLE READ snapshot and timed out after phase 1 committed.
            }

            var pending = await db.ScalarAsync<bool>(
                $"SELECT i.inhdetachpending FROM pg_inherits i WHERE i.inhrelid = '{{schema}}.{tableName}'::regclass");
            Assert.True(pending);

            await snapTx.RollbackAsync(Ct);
        }

        var runner = new RetentionRunner(db.DataSource, new PgBoltOptions
        {
            DataSource = db.DataSource,
            Schema = db.Schema,
            EventsRetention = TimeSpan.FromDays(3),
            JobsRetention = TimeSpan.FromDays(3),
        }, RetentionTuning.Default with { UseConcurrentDetach = true });

        var result = await runner.ApplyAsync(Ct);
        Assert.Equal([oldDay], result.DroppedEventsPartitions);
        Assert.Empty(result.Deferred);
        Assert.False(await db.ScalarAsync<bool>($"SELECT to_regclass('{{schema}}.{tableName}') IS NOT NULL"));
    }

    [Fact]
    public async Task Retention_uses_transactional_lock_for_jobs_even_with_concurrent_detach_enabled()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        var parts = new PartitionManager(db.Admin, db.Schema, 80, TimeSpan.FromSeconds(5));
        await parts.EnsureAsync(1, Ct);

        var oldDay = DateOnly.FromDateTime(DateTime.UtcNow).AddDays(-10);
        var tableName = $"jobs_{oldDay:yyyyMMdd}";
        await db.ExecAsync(
            $"CREATE TABLE {{schema}}.{tableName} (LIKE {{schema}}.jobs INCLUDING DEFAULTS INCLUDING CONSTRAINTS);" +
            $"ALTER TABLE {{schema}}.jobs ATTACH PARTITION {{schema}}.{tableName} " +
            $"FOR VALUES FROM ('{UuidV7.LowerBound(oldDay)}') TO ('{UuidV7.LowerBound(oldDay.AddDays(1))}');");

        var heldAccessExclusive = false;
        var tuning = RetentionTuning.Default with
        {
            UseConcurrentDetach = true,
            Hook = async (ctx, ct) =>
            {
                if (ctx.Step == RetentionStep.BatchA && ctx.Parent == "jobs")
                {
                    heldAccessExclusive = await db.ScalarAsync<bool>(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = '{schema}.jobs'::regclass AND mode = 'AccessExclusiveLock' AND granted)");
                }
            },
        };

        var runner = new RetentionRunner(db.DataSource, new PgBoltOptions
        {
            DataSource = db.DataSource,
            Schema = db.Schema,
            JobsRetention = TimeSpan.FromDays(3),
            EventsRetention = null,
        }, tuning);

        var result = await runner.ApplyAsync(Ct);
        Assert.True(heldAccessExclusive);
        Assert.Contains(oldDay, result.DroppedJobsPartitions);
    }

    [Fact]
    public async Task Nested_open_batch_validates_parent_and_increments_total()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        var store = new PgBoltStore(db.DataSource, db.Schema, usePreparedStatements: false);

        await Assert.ThrowsAsync<ParentNotFoundException>(() =>
            store.CreateOpenBatchAsync(null, Guid.CreateVersion7(), Ct));

        var sealedParent = await store.CreateOpenBatchAsync(null, null, Ct);
        Assert.True(await store.SealBatchAsync(sealedParent, Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            store.CreateOpenBatchAsync(null, sealedParent, Ct));

        var cancelledParent = await store.CreateOpenBatchAsync(null, null, Ct);
        Assert.Equal(BatchCancelResult.CancellationRequested, await store.CancelBatchAsync(cancelledParent, Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            store.CreateOpenBatchAsync(null, cancelledParent, Ct));

        var parent = await store.CreateOpenBatchAsync(null, null, Ct);
        var child = await store.CreateOpenBatchAsync(null, parent, Ct);
        Assert.Equal(1, (await store.GetBatchAsync(parent, Ct))!.Total);
        Assert.Equal(new BatchId(parent), (await store.GetBatchAsync(child, Ct))!.OuterBatchId);
    }

    [Fact]
    public async Task Seal_cancelled_empty_open_batch_transitions_to_cancelled()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        var store = new PgBoltStore(db.DataSource, db.Schema, usePreparedStatements: false);

        var batch = await store.CreateOpenBatchAsync(null, null, Ct);
        Assert.Equal(BatchCancelResult.CancellationRequested, await store.CancelBatchAsync(batch, "stop", Ct));
        Assert.True(await store.SealBatchAsync(batch, Ct));
        Assert.Equal(BatchState.Cancelled, (await store.GetBatchAsync(batch, Ct))!.State);
    }

    [Fact]
    public async Task Cancel_parent_batch_propagates_to_building_nested_batch()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        var store = new PgBoltStore(db.DataSource, db.Schema, usePreparedStatements: false);

        var parent = await store.CreateOpenBatchAsync(null, null, Ct);
        var child = await store.CreateOpenBatchAsync(null, parent, Ct);
        Assert.Equal(BatchState.Building, (await store.GetBatchAsync(child, Ct))!.State);

        Assert.Equal(BatchCancelResult.CancellationRequested, await store.CancelBatchAsync(parent, "abort", Ct));
        await store.CancelMembersAsync(100, 100, 10, TimeSpan.FromMilliseconds(50), Ct);

        var childInfo = await store.GetBatchAsync(child, Ct);
        Assert.True(childInfo!.CancellationRequested);
    }

    [Fact]
    public async Task Cooldown_on_terminal_cancel_and_fail_acquire_advisory_lock()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var sp = BuildSp(db);
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();

        Assert.Contains($"pg_advisory_xact_lock(hashtextextended('pgbolt:{db.Schema}:cd:'", store.RetrySql);
        Assert.Contains($"pg_advisory_xact_lock(hashtextextended('pgbolt:{db.Schema}:cd:'", store.FinalFailSql);

        var key = "cd-lock-cancel";
        var id = (await client.EnqueueAsync(new EntArgs("x"), new EnqueueOptions
        {
            Queue = "ent",
            UniqueKey = key,
            UniqueCooldown = TimeSpan.FromMinutes(5),
            UniqueCooldownTrigger = UniqueCooldownTrigger.OnTerminal,
        }, Ct)).Id!.Value;

        await using var lockConn = await db.Admin.OpenConnectionAsync(Ct);
        await using var lockTx = await lockConn.BeginTransactionAsync(Ct);
        await using (var lockCmd = new NpgsqlCommand(
            $"SELECT pg_advisory_xact_lock(hashtextextended('pgbolt:{db.Schema}:cd:' || @k, 0))", lockConn, lockTx))
        {
            lockCmd.Parameters.AddWithValue("k", key);
            await lockCmd.ExecuteNonQueryAsync(Ct);
        }

        var cancelTask = client.CancelAsync(id, "stop", Ct).AsTask();
        await Task.Delay(150, Ct);
        Assert.False(cancelTask.IsCompleted);

        await lockTx.RollbackAsync(Ct);
        Assert.Equal(CancelResult.Cancelled, await cancelTask.WaitAsync(TimeSpan.FromSeconds(5), Ct));
    }

    [Fact]
    public async Task Workflow_submit_enforces_active_unique_cooldown()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        await using var sp = BuildSp(db);
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();

        var enq = await client.EnqueueAsync(new EntArgs("first"), new EnqueueOptions
        {
            Queue = "ent",
            UniqueKey = "wf-cd",
            UniqueCooldown = TimeSpan.FromMinutes(5),
        }, Ct);
        Assert.True(enq.Created);

        var leased = Assert.Single(await store.DequeueAsync("ent", 1, Guid.NewGuid(), TimeSpan.FromMinutes(1), Ct));
        await store.AckAsync(Guid.NewGuid(), [new LeaseRef(leased.Id, leased.LeaseId, leased.HasCooldown)], Ct);

        var ex = await Assert.ThrowsAsync<UniqueKeyConflictException>(() =>
            client.Workflow()
                .Enqueue(new EntArgs("second"), new StepOptions { UniqueKey = "wf-cd", UniqueCooldown = TimeSpan.FromMinutes(5) })
                .SubmitAsync(Ct).AsTask());
        Assert.Equal("wf-cd", ex.UniqueKey);
        Assert.Null(ex.ExistingId);
    }

    [Fact]
    public async Task Binary_payload_protector_round_trips_all_write_paths_via_envelope()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        var captured = new List<string>();
        var services = new ServiceCollection();
        services.AddSingleton<IJobPayloadProtector, RawXorProtector>();
        services.AddSingleton(captured);
        services.AddPgBolt(o =>
        {
            o.DataSource = db.DataSource;
            o.Schema = db.Schema;
            o.AddJobs(b => b.AddExecutor<EntArgs, ListCaptureEntJob>(
                new JobDescriptor("ent.test", "ent", 2, 0, null), EntJson.Default.EntArgs));
        });
        await using var sp = services.BuildServiceProvider();
        await sp.GetRequiredService<PgBoltInitializer>().StartAsync(Ct);
        var client = sp.GetRequiredService<IJobClient>();
        var store = sp.GetRequiredService<PgBoltStore>();

        var id1 = (await client.EnqueueAsync(new EntArgs("single"), new EnqueueOptions { Queue = "entc" }, Ct)).Id!.Value;
        var id2 = (await client.EnqueueManyAsync([new EntArgs("many")], new EnqueueOptions { Queue = "entc" }, ct: Ct))[0].Id!.Value;
        var batchId = await client.CreateOpenBatchAsync(ct: Ct);
        var id3 = (await client.AddToBatchAsync(batchId, new EntArgs("batch"), new EnqueueOptions { Queue = "entc" }, Ct)).Id!.Value;
        await client.SealBatchAsync(batchId, Ct);
        var id4 = (await client.Workflow().Enqueue(new EntArgs("wf"), new StepOptions { Queue = "entc" }).SubmitAsync(Ct)).Jobs[0];

        foreach (var id in new[] { id1, id2, id3, id4 })
        {
            var raw = await db.ScalarAsync<string>("SELECT args::text FROM {schema}.jobs WHERE id = @id", ("id", id.Value));
            Assert.Contains("\"$pgbolt_enc\"", raw);
            Assert.DoesNotContain("single", raw);
        }

        // Legacy unprotected row should still deserialize.
        var legacyId = (await store.EnqueueSingleAsync(
            Guid.CreateVersion7(), "ent.test", "entc", 0, 2, null, null, TimeSpan.Zero,
            """{"Value":"legacy"}"""u8.ToArray(), null, null, null, Ct)).Id!.Value;

        var reg = sp.GetRequiredService<JobRegistry>();
        Assert.True(reg.TryGet("ent.test", out var entry));

        var leased = await store.DequeueAsync("entc", 10, Guid.NewGuid(), TimeSpan.FromMinutes(1), Ct);
        Assert.Equal(5, leased.Count);
        foreach (var job in leased)
        {
            await entry.Invoke(sp, job.ArgsUtf8,
                new JobContext(new JobId(job.Id), job.Type, 1, 2, null, null, NullLogger.Instance, queue: "entc"), Ct);
        }

        Assert.Contains(leased, j => j.Id == legacyId);
        Assert.Equal(["batch", "legacy", "many", "single", "wf"], captured.OrderBy(static x => x, StringComparer.Ordinal).ToArray());
    }

    [Fact]
    public void Corrupt_payload_envelope_throws_json_exception()
    {
        var protector = new RawXorProtector();
        Assert.Throws<JsonException>(() =>
            PgBoltPayloadEnvelope.Unwrap("""{"$pgbolt_enc":"!!!"}"""u8.ToArray(), protector, "ent.test"));
    }

    [Fact]
    public async Task Keyed_di_does_not_leak_extensions_across_instances()
    {
        await using var dbA = await TestDb.CreateAsync(pg, ConnectionMode.Direct, migrate: false);
        await using var dbB = await TestDb.CreateAsync(pg, ConnectionMode.Direct, migrate: false);

        var refresherA = new RecordingRefresher();
        var services = new ServiceCollection();
        services.AddKeyedSingleton<IJobPayloadProtector, RawXorProtector>("a");
        services.AddKeyedSingleton<IQueueSettingsRefresher>("a", refresherA);
        services.AddKeyedPgBolt("a", o =>
        {
            o.DataSource = dbA.DataSource;
            o.Schema = dbA.Schema;
            o.AddJobs(b => b.AddExecutor<EntArgs, CaptureEntJob>(
                new JobDescriptor("ent.test", "ent", 2, 0, null), EntJson.Default.EntArgs));
            o.AddEnqueueFilter<HeaderTagFilterA>();
            o.AddArgsRedactor<RedactorA>();
            o.AddArgsUpcaster<SuffixUpcasterA>();
        });
        services.AddKeyedPgBolt("b", o =>
        {
            o.DataSource = dbB.DataSource;
            o.Schema = dbB.Schema;
            o.AddJobs(b => b.AddExecutor<EntArgs, CaptureEntJob>(
                new JobDescriptor("ent.test", "ent", 2, 0, null), EntJson.Default.EntArgs));
        });

        await using var sp = services.BuildServiceProvider();
        foreach (var hosted in sp.GetServices<IHostedService>())
        {
            await hosted.StartAsync(Ct);
        }

        var clientA = sp.GetRequiredKeyedService<IJobClient>("a");
        var clientB = sp.GetRequiredKeyedService<IJobClient>("b");
        var storeA = sp.GetRequiredKeyedService<PgBoltStore>("a");
        var storeB = sp.GetRequiredKeyedService<PgBoltStore>("b");

        Assert.NotNull(storeA.ArgsRedactor);
        Assert.Null(storeB.ArgsRedactor);

        var idA = (await clientA.EnqueueAsync(new EntArgs("val"), ct: Ct)).Id!.Value;
        var idB = (await clientB.EnqueueAsync(new EntArgs("val"), ct: Ct)).Id!.Value;

        var infoA = await clientA.GetAsync(idA, Ct);
        var infoB = await clientB.GetAsync(idB, Ct);
        Assert.Equal("a", infoA!.Headers!["x-key"]);
        Assert.Null(infoB!.Headers);

        var rawA = await dbA.ScalarAsync<string>("SELECT args::text FROM {schema}.jobs WHERE id = @id", ("id", idA.Value));
        var rawB = await dbB.ScalarAsync<string>("SELECT args::text FROM {schema}.jobs WHERE id = @id", ("id", idB.Value));
        Assert.Contains("\"$pgbolt_enc\"", rawA);
        Assert.DoesNotContain("\"$pgbolt_enc\"", rawB);

        var regA = sp.GetRequiredKeyedService<JobRegistry>("a");
        var regB = sp.GetRequiredKeyedService<JobRegistry>("b");
        Assert.True(regA.TryGet("ent.test", out var entryA));
        Assert.True(regB.TryGet("ent.test", out var entryB));

        CaptureEntJob.Last = null;
        var leasedA = Assert.Single(await storeA.DequeueAsync("ent", 1, Guid.NewGuid(), TimeSpan.FromMinutes(1), Ct));
        await entryA.Invoke(sp, leasedA.ArgsUtf8,
            new JobContext(new JobId(leasedA.Id), "ent.test", 1, 2, null, null, NullLogger.Instance, queue: "ent"), Ct);
        Assert.Equal("val-upcast-a", CaptureEntJob.Last);

        CaptureEntJob.Last = null;
        var leasedB = Assert.Single(await storeB.DequeueAsync("ent", 1, Guid.NewGuid(), TimeSpan.FromMinutes(1), Ct));
        await entryB.Invoke(sp, leasedB.ArgsUtf8,
            new JobContext(new JobId(leasedB.Id), "ent.test", 1, 2, null, null, NullLogger.Instance, queue: "ent"), Ct);
        Assert.Equal("val", CaptureEntJob.Last);

        var qmB = sp.GetRequiredKeyedService<IQueueSettingsManager>("b");
        await qmB.PauseQueueAsync("ent", Ct);
        Assert.Equal(0, refresherA.Count);

        var qmA = sp.GetRequiredKeyedService<IQueueSettingsManager>("a");
        await qmA.PauseQueueAsync("ent", Ct);
        Assert.Equal(1, refresherA.Count);
    }

    [Fact]
    public void ScopeUniqueKey_is_collision_free()
    {
        var globalQ = EnqueueOptionsResolver.ScopeUniqueKey("q:alpha:k", UniqueKeyScope.Global, "any", "any");
        var scopedQ = EnqueueOptionsResolver.ScopeUniqueKey("k", UniqueKeyScope.Queue, "alpha", "any");
        Assert.NotEqual(globalQ, scopedQ);

        var q1 = EnqueueOptionsResolver.ScopeUniqueKey("b:c", UniqueKeyScope.Queue, "a", "any");
        var q2 = EnqueueOptionsResolver.ScopeUniqueKey("c", UniqueKeyScope.Queue, "a:b", "any");
        Assert.NotEqual(q1, q2);

        var globalT = EnqueueOptionsResolver.ScopeUniqueKey("t:alpha:k", UniqueKeyScope.Global, "any", "any");
        var scopedT = EnqueueOptionsResolver.ScopeUniqueKey("k", UniqueKeyScope.JobType, "any", "alpha");
        Assert.NotEqual(globalT, scopedT);

        var t1 = EnqueueOptionsResolver.ScopeUniqueKey("b:c", UniqueKeyScope.JobType, "any", "a");
        var t2 = EnqueueOptionsResolver.ScopeUniqueKey("c", UniqueKeyScope.JobType, "any", "a:b");
        Assert.NotEqual(t1, t2);
    }

    [Fact]
    public async Task Active_queue_settings_include_paused_only_and_rate_limit_only_queues()
    {
        await using var db = await TestDb.CreateAsync(pg, ConnectionMode.Direct);
        var store = new PgBoltStore(db.DataSource, db.Schema, usePreparedStatements: false);

        await store.SetQueuePausedAsync("paused-only", paused: true, Ct);
        await store.SetClusterRateLimitAsync("rate-only", 12.5, Ct);

        var active = await store.GetActiveQueueSettingsAsync(Ct);
        var pausedRow = Assert.Single(active, a => a.Queue == "paused-only");
        Assert.Equal(0, pausedRow.Limit);
        Assert.Null(pausedRow.Weight);
        Assert.True(pausedRow.Paused);
        Assert.Null(pausedRow.ClusterMaxJobsPerSecond);

        var rateRow = Assert.Single(active, a => a.Queue == "rate-only");
        Assert.Null(rateRow.Limit);
        Assert.Null(rateRow.Weight);
        Assert.False(rateRow.Paused);
        Assert.Equal(12.5, rateRow.ClusterMaxJobsPerSecond);
    }

    private sealed class RawXorProtector : IJobPayloadProtector
    {
        public ReadOnlyMemory<byte> Protect(string jobType, ReadOnlyMemory<byte> plainUtf8)
        {
            var src = plainUtf8.Span;
            var dst = new byte[src.Length];
            for (var i = 0; i < src.Length; i++)
            {
                dst[i] = (byte)(src[i] ^ 0xFF);
            }

            return dst;
        }

        public ReadOnlyMemory<byte> Unprotect(string jobType, ReadOnlyMemory<byte> storedUtf8) => Protect(jobType, storedUtf8);
    }

    private sealed class HeaderTagFilterA : IEnqueueFilter
    {
        public ValueTask<EnqueueResult> InvokeAsync(JobEnqueuingContext context, JobEnqueueDelegate next)
        {
            context.Headers["x-key"] = "a";
            return next();
        }
    }

    private sealed class RedactorA : IJobArgsRedactor
    {
        public string RedactArgs(string jobType, string argsJson) => "A";
        public string RedactException(string jobType, string messageOrStackTrace) => "A";
    }

    private sealed class SuffixUpcasterA : IJobArgsUpcaster
    {
        public bool CanUpcast(string jobType) => jobType == "ent.test";

        public ReadOnlyMemory<byte> Upcast(string jobType, ReadOnlyMemory<byte> argsUtf8)
        {
            using var doc = JsonDocument.Parse(argsUtf8);
            var val = doc.RootElement.GetProperty("Value").GetString();
            return Encoding.UTF8.GetBytes(JsonSerializer.Serialize(new EntArgs($"{val}-upcast-a"), EntJson.Default.EntArgs));
        }
    }

    private sealed class ListCaptureEntJob(List<string> captured) : IJob<EntArgs>
    {
        public Task ExecuteAsync(EntArgs args, JobContext context, CancellationToken cancellationToken)
        {
            captured.Add(args.Value);
            return Task.CompletedTask;
        }
    }

    private sealed class CaptureEntJob : IJob<EntArgs>
    {
        public static string? Last { get; set; }

        public Task ExecuteAsync(EntArgs args, JobContext context, CancellationToken cancellationToken)
        {
            Last = args.Value;
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingRefresher : IQueueSettingsRefresher
    {
        public int Count { get; private set; }
        public void RefreshNow() => Count++;
    }
}
