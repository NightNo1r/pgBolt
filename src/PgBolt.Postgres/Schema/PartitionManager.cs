using System.Globalization;
using Npgsql;

namespace PgBolt.Postgres.Schema;

/// <summary>Creates daily jobs and job_events partitions with CREATE TABLE (LIKE) and ATTACH (§4.4).</summary>
public sealed class PartitionManager(NpgsqlDataSource dataSource, string schema, int jobsFillFactor, TimeSpan lockTimeout)
{
    private readonly string _schema = SchemaName.Validate(schema);

    /// <summary>Ensures daily <c>jobs</c> and <c>job_events</c> partitions exist through <paramref name="daysAhead"/> days ahead.</summary>
    /// <param name="daysAhead">Number of future UTC days to pre-create.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>Summary of created partitions and whether a lock timeout occurred.</returns>
    public async Task<PartitionEnsureResult> EnsureAsync(int daysAhead, CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(daysAhead);
        var (today, existing) = await ReadTodayAndExistingAsync(ct);

        // Fresh install guard: create today-1 if no partition earlier than today exists, protecting against clock lag across UTC midnight.
        var hasEarlierPartition = HasEarlierPartition(existing, today);
        var created = 0;
        var timedOut = false;

        var todaySuffix = today.ToString("yyyyMMdd", CultureInfo.InvariantCulture);
        var needsToday = !existing.Contains($"jobs_{todaySuffix}") || !existing.Contains($"job_events_{todaySuffix}");
        if (needsToday)
        {
            var r = await EnsureDayAsync(today, ct);
            created += r.Created;
            if (r.TimedOut)
            {
                return new PartitionEnsureResult(created, TimedOut: true, TodayPresent: false, HorizonDays: 0);
            }

            existing.Add($"jobs_{todaySuffix}");
            existing.Add($"job_events_{todaySuffix}");
        }

        if (!hasEarlierPartition)
        {
            var yesterday = today.AddDays(-1);
            var yesterdaySuffix = yesterday.ToString("yyyyMMdd", CultureInfo.InvariantCulture);
            var r = await EnsureDayAsync(yesterday, ct);
            created += r.Created;
            if (r.TimedOut)
            {
                timedOut = true;
            }
            else
            {
                existing.Add($"jobs_{yesterdaySuffix}");
                existing.Add($"job_events_{yesterdaySuffix}");
            }
        }

        // Future days are committed one day per transaction so a lock_timeout on +7 never rolls back today or +1..+6.
        if (!timedOut)
        {
            for (var offset = 1; offset <= daysAhead; offset++)
            {
                var day = today.AddDays(offset);
                var suffix = day.ToString("yyyyMMdd", CultureInfo.InvariantCulture);
                if (existing.Contains($"jobs_{suffix}") && existing.Contains($"job_events_{suffix}"))
                {
                    continue;
                }

                var r = await EnsureDayAsync(day, ct);
                created += r.Created;
                if (r.TimedOut)
                {
                    timedOut = true;
                    break;
                }

                existing.Add($"jobs_{suffix}");
                existing.Add($"job_events_{suffix}");
            }
        }

        var horizon = ComputeHorizonDays(existing, today);
        var todayPresent = existing.Contains($"jobs_{todaySuffix}") && existing.Contains($"job_events_{todaySuffix}");
        return new PartitionEnsureResult(created, timedOut, todayPresent, horizon);
    }

    private static bool HasEarlierPartition(HashSet<string> existing, DateOnly today)
    {
        foreach (var name in existing)
        {
            if (name.StartsWith("jobs_", StringComparison.Ordinal)
                && DateOnly.TryParseExact(name.AsSpan(5), "yyyyMMdd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var day)
                && day < today)
            {
                return true;
            }
        }

        return false;
    }

    private static int ComputeHorizonDays(HashSet<string> existing, DateOnly today)
    {
        var horizon = 0;
        while (true)
        {
            var suffix = today.AddDays(horizon + 1).ToString("yyyyMMdd", CultureInfo.InvariantCulture);
            if (!existing.Contains($"jobs_{suffix}") || !existing.Contains($"job_events_{suffix}"))
            {
                return horizon;
            }

            horizon++;
        }
    }

    private async Task<(int Created, bool TimedOut)> EnsureDayAsync(DateOnly day, CancellationToken ct)
    {
        var suffix = day.ToString("yyyyMMdd", CultureInfo.InvariantCulture);
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        try
        {
            var ms = Math.Max(1, (int)Math.Ceiling(lockTimeout.TotalMilliseconds));
            // Сначала advisory lock, затем lock_timeout: ожидание параллельного EnsureAsync/миграции (§4.4) не таймаутится.
            await ExecAsync(conn, tx, PgBoltMigrations.LockKeySql, ct, ("lock_key", _schema));
            await ExecAsync(conn, tx, $"SET LOCAL lock_timeout = '{ms}ms'", ct);

            var (_, existing) = await ReadTodayAndExistingAsync(conn, tx, ct);
            var created = 0;
            if (!existing.Contains($"jobs_{suffix}"))
            {
                await ExecAsync(conn, tx, JobsDdl(day, suffix), ct);
                created++;
            }

            if (!existing.Contains($"job_events_{suffix}"))
            {
                await ExecAsync(conn, tx, EventsDdl(day, suffix), ct);
                created++;
            }

            await tx.CommitAsync(ct);
            return (created, false);
        }
        catch (PostgresException e) when (e.SqlState == PostgresErrorCodes.LockNotAvailable)
        {
            await tx.RollbackAsync(ct);
            return (0, true);
        }
    }

    private async Task<(DateOnly Today, HashSet<string> Existing)> ReadTodayAndExistingAsync(CancellationToken ct)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        return await ReadTodayAndExistingAsync(conn, null, ct);
    }

    private string JobsDdl(DateOnly day, string suffix) => $"""
        CREATE TABLE {_schema}.jobs_{suffix} (LIKE {_schema}.jobs INCLUDING DEFAULTS INCLUDING CONSTRAINTS)
            WITH (fillfactor = {jobsFillFactor});
        ALTER TABLE {_schema}.jobs ATTACH PARTITION {_schema}.jobs_{suffix}
            FOR VALUES FROM ('{UuidV7.LowerBound(day)}') TO ('{UuidV7.LowerBound(day.AddDays(1))}');
        """;

    private string EventsDdl(DateOnly day, string suffix) => $"""
        CREATE TABLE {_schema}.job_events_{suffix} (LIKE {_schema}.job_events INCLUDING DEFAULTS INCLUDING CONSTRAINTS);
        ALTER TABLE {_schema}.job_events ATTACH PARTITION {_schema}.job_events_{suffix}
            FOR VALUES FROM ('{Iso(day)} 00:00:00+00') TO ('{Iso(day.AddDays(1))} 00:00:00+00');
        """;

    private static string Iso(DateOnly day) => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

    private async Task<(DateOnly Today, HashSet<string> Existing)> ReadTodayAndExistingAsync(NpgsqlConnection conn, NpgsqlTransaction? tx,
        CancellationToken ct)
    {
        const string existingSql = """
            SELECT c.relname
            FROM pg_inherits i
            JOIN pg_class c ON c.oid = i.inhrelid
            JOIN pg_class p ON p.oid = i.inhparent
            JOIN pg_namespace n ON n.oid = p.relnamespace
            WHERE n.nspname = @schema AND p.relname IN ('jobs', 'job_events')
            """;
        var existingCmd = new NpgsqlBatchCommand(existingSql);
        existingCmd.Parameters.AddWithValue("schema", _schema);

        await using var batch = new NpgsqlBatch(conn, tx)
        {
            BatchCommands = { new NpgsqlBatchCommand(PartitionCatalog.TodaySql), existingCmd },
        };
        await using var r = await batch.ExecuteReaderAsync(ct);
        await r.ReadAsync(ct);
        var today = r.GetFieldValue<DateOnly>(0);

        await r.NextResultAsync(ct);
        var set = new HashSet<string>(StringComparer.Ordinal);
        while (await r.ReadAsync(ct))
            set.Add(r.GetString(0));
        return (today, set);
    }

    private static Task ExecAsync(NpgsqlConnection conn, NpgsqlTransaction tx, string sql, CancellationToken ct,
        params ReadOnlySpan<(string Name, object Value)> ps)
    {
        var cmd = new NpgsqlCommand(sql, conn, tx);
        foreach (var (name, value) in ps)
            cmd.Parameters.AddWithValue(name, value);
        return ExecAndDisposeAsync(cmd, ct);
    }

    private static async Task ExecAndDisposeAsync(NpgsqlCommand cmd, CancellationToken ct)
    {
        await using (cmd)
            await cmd.ExecuteNonQueryAsync(ct);
    }
}
