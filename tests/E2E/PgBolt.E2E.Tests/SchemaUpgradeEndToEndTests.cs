using PgBolt.Postgres.Schema;
using PgBolt.Postgres.Storage;
using PgBolt.Testing;

namespace PgBolt.E2E.Tests;

/// <summary>
/// Full V001 -> V007 upgrade E2E test with live partitions and rows across Direct and PgBouncer-compatible flows.
/// Note: V005 and V007 execute CREATE INDEX CONCURRENTLY and therefore require a direct PostgreSQL connection.
/// </summary>
public sealed class SchemaUpgradeEndToEndTests(PostgresFixture pg) : IAsyncLifetime
{
    private static readonly Guid Server = Guid.NewGuid();
    private TestDb _db = null!;
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => _db = await TestDb.CreateAsync(pg, ConnectionMode.Direct, migrate: false);

    public async ValueTask DisposeAsync() => await _db.DisposeAsync();

    [Fact]
    public async Task Upgrade_V001_to_V007_preserves_live_partitions_rows_indexes_and_runtime_operations()
    {
        var runner = new MigrationRunner(_db.DataSource, _db.Schema, TimeSpan.FromSeconds(5));
        Assert.Equal(1, await runner.MigrateCoreAsync(PgBoltMigrations.All.Take(1).ToList(), Ct));
        Assert.Equal(1, await runner.GetCurrentVersionAsync(Ct));

        var partitions = new PartitionManager(_db.Admin, _db.Schema, jobsFillFactor: 80, TimeSpan.FromSeconds(5));
        Assert.False((await partitions.EnsureAsync(daysAhead: 1, Ct)).TimedOut);

        var today = await _db.ScalarAsync<DateOnly>("SELECT (now() AT TIME ZONE 'UTC')::date");
        var suffix = today.ToString("yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture);
        Assert.True(await _db.ScalarAsync<bool>("SELECT to_regclass(@name) IS NOT NULL", ("name", $"{_db.Schema}.jobs_{suffix}")));
        Assert.True(await _db.ScalarAsync<bool>("SELECT to_regclass(@name) IS NOT NULL", ("name", $"{_db.Schema}.job_events_{suffix}")));

        var rootId = Guid.CreateVersion7();
        var childId = Guid.CreateVersion7();
        var batchId = Guid.CreateVersion7();
        var recurringId = "upgrade.rec.daily";

        await _db.ExecAsync("""
            INSERT INTO {schema}.jobs (id, type, queue, priority, args, state, max_attempts, created_at)
            VALUES (@id, 'upgrade.root', 'upgrade', 0, '{"step":1}'::jsonb, 0, 3, now())
            """, ("id", rootId));
        await _db.ExecAsync("""
            INSERT INTO {schema}.queue (job_id, queue, priority, run_at, ready, max_attempts)
            VALUES (@id, 'upgrade', 0, now(), true, 3)
            """, ("id", rootId));

        await _db.ExecAsync("""
            INSERT INTO {schema}.jobs (id, type, queue, priority, args, state, max_attempts, parent_id, continuation, created_at)
            VALUES (@id, 'upgrade.child', 'upgrade', 0, '{"step":2}'::jsonb, 0, 3, @parent, 1, now())
            """, ("id", childId), ("parent", rootId));
        await _db.ExecAsync("""
            INSERT INTO {schema}.queue (job_id, queue, priority, run_at, ready, max_attempts, parent_id, await_condition)
            VALUES (@id, 'upgrade', 0, 'infinity', false, 3, @parent, 1)
            """, ("id", childId), ("parent", rootId));

        await _db.ExecAsync("""
            INSERT INTO {schema}.batches (id, parent_id, condition, state, total, created_at)
            VALUES (@id, @parent, 1, 1, 2, now())
            """, ("id", batchId), ("parent", rootId));

        await _db.ExecAsync("""
            INSERT INTO {schema}.recurring_jobs (
                id, type, args, cron, time_zone, misfire, catch_up_window, overlap,
                next_fire_at, wake_at, created_at, updated_at)
            VALUES (
                @id, 'upgrade.root', '{"recurring":true}'::jsonb, '0 3 * * *', 'UTC', 0, interval '1 hour', 0,
                now() + interval '1 day', now() + interval '1 day', now(), now())
            """, ("id", recurringId));

        var applied = await runner.MigrateAsync(Ct);
        Assert.Equal(PgBoltMigrations.All.Count - 1, applied);
        Assert.Equal(7, await runner.GetCurrentVersionAsync(Ct));
        Assert.Equal(0, await runner.MigrateAsync(Ct));

        // Verify all original rows survived intact.
        Assert.Equal(2L, await _db.ScalarAsync<long>("SELECT count(*) FROM {schema}.jobs WHERE id = ANY(@ids)", ("ids", new[] { rootId, childId })));
        Assert.Equal(2L, await _db.ScalarAsync<long>("SELECT count(*) FROM {schema}.queue WHERE job_id = ANY(@ids)", ("ids", new[] { rootId, childId })));
        Assert.Equal(1L, await _db.ScalarAsync<long>("SELECT count(*) FROM {schema}.batches WHERE id = @id", ("id", batchId)));
        Assert.Equal(1L, await _db.ScalarAsync<long>("SELECT count(*) FROM {schema}.recurring_jobs WHERE id = @id", ("id", recurringId)));

        // Verify required indexes exist and are valid.
        string[] expectedIndexes =
        [
            "jobs_parent",
            "queue_await_jobs",
            "batches_await_jobs",
            "batches_deadline",
            "queue_deadline",
            "audit_log_at",
        ];
        foreach (var indexName in expectedIndexes)
        {
            var isValid = await _db.ScalarAsync<bool>("""
                SELECT EXISTS (
                    SELECT 1
                    FROM pg_index x
                    JOIN pg_class c ON c.oid = x.indexrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = @schema AND c.relname = @idx AND x.indisvalid
                )
                """, ("schema", _db.Schema), ("idx", indexName));
            Assert.True(isValid, $"Expected index {_db.Schema}.{indexName} to exist and have indisvalid = true.");
        }

        // Exercise runtime operations on the upgraded schema.
        var store = new PgBoltStore(_db.DataSource, _db.Schema, usePreparedStatements: false);
        var leased = Assert.Single(await store.DequeueAsync("upgrade", 10, Server, TimeSpan.FromMinutes(1), Ct));
        Assert.Equal(rootId, leased.Id);

        Assert.True(await store.UpdateProgressAsync(rootId, 60, "upgraded progress", Ct));
        Assert.True(await store.SaveCheckpointAsync(rootId, """{"offset":42}"""u8.ToArray(), Ct));

        var infoBeforeAck = await store.GetJobAsync(rootId, Ct);
        Assert.NotNull(infoBeforeAck);
        Assert.Equal(60, infoBeforeAck.Progress);
        Assert.Equal("upgraded progress", infoBeforeAck.ProgressMessage);

        Assert.Single(await store.AckAsync(Server, [new LeaseRef(rootId, leased.LeaseId)], Ct));

        var infoAfterAck = await store.GetJobAsync(rootId, Ct);
        Assert.NotNull(infoAfterAck);
        Assert.Equal(JobState.Succeeded, infoAfterAck.State);
        Assert.Equal(60, infoAfterAck.Progress);

        var auditId = await store.WriteAuditLogAsync("upgrade-test", "schema.upgraded", "schema", _db.Schema, details: "V001->V007", ct: Ct);
        Assert.True(auditId > 0);
        var audits = await store.ListAuditLogsAsync(limit: 10, targetType: "schema", targetId: _db.Schema, ct: Ct);
        var audit = Assert.Single(audits);
        Assert.Equal(auditId, audit.Id);
        Assert.Equal("V001->V007", audit.Details);
    }
}
