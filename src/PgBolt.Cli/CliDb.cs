using Npgsql;
using NpgsqlTypes;
using PgBolt.Postgres.Storage;

namespace PgBolt.Cli;

internal sealed record StatusSummary(
    int? SchemaVersion,
    long Scheduled,
    long Enqueued,
    long Processing,
    long Awaiting,
    long ActiveServers);

internal sealed record QueueSettingsRow(
    string Queue,
    int? DefaultMaxConcurrency,
    int? DefaultWeight,
    bool OverrideConcurrencySet,
    int? OverrideMaxConcurrency,
    bool Paused,
    double? MaxJobsPerSecond)
{
    public int? EffectiveMaxConcurrency => OverrideConcurrencySet ? OverrideMaxConcurrency : DefaultMaxConcurrency;
    public bool IsPaused => Paused || EffectiveMaxConcurrency == 0;
}

internal sealed record RecurringRow(
    string Id,
    string JobName,
    string Cron,
    string TimeZone,
    bool Paused,
    DateTimeOffset? NextFireAt,
    DateTimeOffset? LastFireAt,
    string? LastError,
    string? Owner);

internal enum TriggerOutcomeKind
{
    NotFound,
    UnknownJobType,
    Duplicate,
    Created,
}

internal sealed record TriggerOutcome(TriggerOutcomeKind Kind, Guid? JobId, string? Detail);

internal sealed class CliDb(NpgsqlDataSource dataSource, string schema)
{
    private const int PurgeBatchSize = 500;
    private const string RecurringUniquePrefix = "pgbolt:recurring:";
    private readonly string _schema = CliArgs.ValidateSchema(schema);

    public static NpgsqlDataSource CreateDataSource(string connectionString)
    {
        var csb = new NpgsqlConnectionStringBuilder(connectionString)
        {
            NoResetOnClose = true,
            MaxAutoPrepare = 0,
        };

        // Match PgBoltDataSourceFactory so CLI works under PgBouncer transaction pooling and NativeAOT.
        var builder = new NpgsqlSlimDataSourceBuilder(csb.ConnectionString);
        builder.EnableArrays();
        builder.EnableTransportSecurity();
        if (csb.Host is { } host && host.Contains(',', StringComparison.Ordinal))
        {
            return builder.BuildMultiHost();
        }

        return builder.Build();
    }

    public async Task<StatusSummary> ReadStatusAsync(int? version, CancellationToken ct)
    {
        if (version is null)
        {
            return new StatusSummary(null, 0, 0, 0, 0, 0);
        }

        var sql = Render("""
            SELECT
                (SELECT count(*) FROM {schema}.queue WHERE lease_owner IS NULL AND NOT ready AND await_condition IS NULL),
                (SELECT count(*) FROM {schema}.queue WHERE lease_owner IS NULL AND ready),
                (SELECT count(*) FROM {schema}.queue WHERE lease_owner IS NOT NULL),
                (SELECT count(*) FROM {schema}.queue WHERE await_condition IS NOT NULL),
                (SELECT count(*) FROM {schema}.servers)
            """);

        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(sql, conn);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);

        return new StatusSummary(
            version,
            reader.GetInt64(0),
            reader.GetInt64(1),
            reader.GetInt64(2),
            reader.GetInt64(3),
            reader.GetInt64(4));
    }

    public async Task<int> PurgeFailedAsync(FailedJobFilter filter, int limit, CancellationToken ct)
    {
        var listSql = Render("""
            WITH failed_events AS (
                SELECT DISTINCT e.job_id
                FROM {schema}.job_events e
                WHERE e.kind IN (2, 3, 7)
            )
            SELECT j.id
            FROM failed_events fe
            JOIN {schema}.jobs j ON j.id = fe.job_id
            WHERE j.state = 3
              AND (@queue::text IS NULL OR j.queue = @queue)
              AND (@type::text IS NULL OR j.type = @type)
            ORDER BY j.id DESC
            LIMIT @lim
            """);

        var ids = new List<Guid>();
        await using (var conn = await dataSource.OpenConnectionAsync(ct))
        await using (var cmd = new NpgsqlCommand(listSql, conn))
        {
            AddNullable(cmd.Parameters, "queue", filter.Queue, NpgsqlDbType.Text);
            AddNullable(cmd.Parameters, "type", filter.Type, NpgsqlDbType.Text);
            cmd.Parameters.Add(new NpgsqlParameter("lim", NpgsqlDbType.Integer) { Value = limit });

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                ids.Add(reader.GetGuid(0));
            }
        }

        if (ids.Count == 0)
        {
            return 0;
        }

        var deleteSql = Render("DELETE FROM {schema}.jobs WHERE id = ANY(@ids) AND state = 3");
        var deleted = 0;

        await using var deleteConn = await dataSource.OpenConnectionAsync(ct);
        for (var offset = 0; offset < ids.Count; offset += PurgeBatchSize)
        {
            var count = Math.Min(PurgeBatchSize, ids.Count - offset);
            var chunk = new Guid[count];
            ids.CopyTo(offset, chunk, 0, count);

            await using var cmd = new NpgsqlCommand(deleteSql, deleteConn);
            cmd.Parameters.Add(new NpgsqlParameter("ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid) { Value = chunk });
            deleted += await cmd.ExecuteNonQueryAsync(ct);
        }

        return deleted;
    }

    public async Task<IReadOnlyList<QueueSettingsRow>> ListQueuesAsync(CancellationToken ct)
    {
        var sql = Render("""
            SELECT queue, default_max_concurrency, default_weight,
                   override_concurrency_set, override_max_concurrency,
                   paused, max_jobs_per_second
            FROM {schema}.queue_settings
            ORDER BY queue
            """);

        var rows = new List<QueueSettingsRow>();
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(sql, conn);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new QueueSettingsRow(
                reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetInt32(1),
                reader.IsDBNull(2) ? null : reader.GetInt32(2),
                reader.GetBoolean(3),
                reader.IsDBNull(4) ? null : reader.GetInt32(4),
                reader.GetBoolean(5),
                reader.IsDBNull(6) ? null : reader.GetDouble(6)));
        }

        return rows;
    }

    public async Task SetQueuePausedAsync(string queue, bool paused, CancellationToken ct)
    {
        var sql = Render("""
            INSERT INTO {schema}.queue_settings (queue, paused)
            VALUES (@queue, @paused)
            ON CONFLICT (queue) DO UPDATE SET paused = EXCLUDED.paused
            """);

        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.Add(new NpgsqlParameter("queue", NpgsqlDbType.Text) { Value = queue });
        cmd.Parameters.Add(new NpgsqlParameter("paused", NpgsqlDbType.Boolean) { Value = paused });
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task SetQueueLimitAsync(string queue, int? maxConcurrency, string actor, CancellationToken ct)
    {
        var sql = Render("""
            INSERT INTO {schema}.queue_settings (queue, override_concurrency_set, override_max_concurrency,
                                                 override_concurrency_updated_by, override_concurrency_updated_at)
            VALUES (@queue, true, @value, @by, now())
            ON CONFLICT (queue) DO UPDATE SET
                override_concurrency_set = true,
                override_max_concurrency = EXCLUDED.override_max_concurrency,
                override_concurrency_updated_by = EXCLUDED.override_concurrency_updated_by,
                override_concurrency_updated_at = EXCLUDED.override_concurrency_updated_at
            """);

        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.Add(new NpgsqlParameter("queue", NpgsqlDbType.Text) { Value = queue });
        AddNullable(cmd.Parameters, "value", maxConcurrency, NpgsqlDbType.Integer);
        cmd.Parameters.Add(new NpgsqlParameter("by", NpgsqlDbType.Text) { Value = actor });
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task ResetQueueLimitAsync(string queue, CancellationToken ct)
    {
        var sql = Render("""
            UPDATE {schema}.queue_settings
            SET override_concurrency_set = false,
                override_max_concurrency = NULL,
                override_concurrency_updated_by = NULL,
                override_concurrency_updated_at = NULL
            WHERE queue = @queue
            """);

        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.Add(new NpgsqlParameter("queue", NpgsqlDbType.Text) { Value = queue });
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task SetRateLimitAsync(string queue, double? maxJobsPerSecond, CancellationToken ct)
    {
        var sql = Render("""
            INSERT INTO {schema}.queue_settings (queue, max_jobs_per_second)
            VALUES (@queue, @rate)
            ON CONFLICT (queue) DO UPDATE SET max_jobs_per_second = EXCLUDED.max_jobs_per_second
            """);

        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.Add(new NpgsqlParameter("queue", NpgsqlDbType.Text) { Value = queue });
        AddNullable(cmd.Parameters, "rate", maxJobsPerSecond, NpgsqlDbType.Double);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<IReadOnlyList<RecurringRow>> ListRecurringAsync(CancellationToken ct)
    {
        var sql = Render("""
            SELECT id, type, cron, time_zone, paused, next_fire_at, last_fire_at, last_error, owner
            FROM {schema}.recurring_jobs
            ORDER BY id
            """);

        var rows = new List<RecurringRow>();
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(sql, conn);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new RecurringRow(
                reader.GetString(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetString(3),
                reader.GetBoolean(4),
                reader.IsDBNull(5) ? null : reader.GetFieldValue<DateTimeOffset>(5),
                reader.IsDBNull(6) ? null : reader.GetFieldValue<DateTimeOffset>(6),
                reader.IsDBNull(7) ? null : reader.GetString(7),
                reader.IsDBNull(8) ? null : reader.GetString(8)));
        }

        return rows;
    }

    public async Task<TriggerOutcome> TriggerRecurringAsync(string id, CancellationToken ct)
    {
        var readSql = Render("""
            SELECT r.type, r.args::text,
                   COALESCE(r.queue, t.default_queue),
                   COALESCE(r.priority, t.default_priority),
                   COALESCE(r.max_attempts, t.default_max_attempts),
                   COALESCE(r.retry_delays, t.default_retry_delays),
                   r.overlap,
                   t.name IS NULL
            FROM {schema}.recurring_jobs r
            LEFT JOIN {schema}.job_types t ON t.name = r.type
            WHERE r.id = @id
            """);

        await using var conn = await dataSource.OpenConnectionAsync(ct);
        string jobType;
        string argsJson;
        string queue;
        short priority;
        int maxAttempts;
        int[]? retryDelays;
        short overlap;

        await using (var cmd = new NpgsqlCommand(readSql, conn))
        {
            cmd.Parameters.Add(new NpgsqlParameter("id", NpgsqlDbType.Text) { Value = id });
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            if (!await reader.ReadAsync(ct))
            {
                return new TriggerOutcome(TriggerOutcomeKind.NotFound, null, id);
            }

            jobType = reader.GetString(0);
            if (reader.GetBoolean(7))
            {
                return new TriggerOutcome(TriggerOutcomeKind.UnknownJobType, null, jobType);
            }

            argsJson = reader.GetString(1);
            queue = reader.GetString(2);
            priority = reader.GetInt16(3);
            maxAttempts = reader.GetInt32(4);
            retryDelays = reader.IsDBNull(5) ? null : reader.GetFieldValue<int[]>(5);
            overlap = reader.GetInt16(6);
        }

        var jobId = Guid.CreateVersion7();
        var uniqueKey = overlap == (short)OverlapPolicy.Skip ? RecurringUniquePrefix + id : null;

        // Enqueue directly inside one CTE, matching RecurringJobManager.TriggerAsync without touching the schedule row.
        var insertSql = Render("""
            WITH q AS (
                INSERT INTO {schema}.queue (job_id, queue, priority, run_at, ready, max_attempts, unique_key)
                VALUES (@id, @queue, @priority, now(), true, @max_attempts, @unique_key)
                ON CONFLICT DO NOTHING
                RETURNING job_id
            ),
            j AS (
                INSERT INTO {schema}.jobs (id, type, queue, priority, args, state, max_attempts, retry_delays,
                                           unique_key, recurring_id, scheduled_at, created_at)
                SELECT @id, @type, @queue, @priority, @args, 0, @max_attempts, @retry_delays,
                       @unique_key, @recurring_id, now(), now()
                FROM q
            )
            SELECT EXISTS (SELECT 1 FROM q)
            """);

        await using var insertCmd = new NpgsqlCommand(insertSql, conn);
        insertCmd.Parameters.Add(new NpgsqlParameter("id", NpgsqlDbType.Uuid) { Value = jobId });
        insertCmd.Parameters.Add(new NpgsqlParameter("type", NpgsqlDbType.Text) { Value = jobType });
        insertCmd.Parameters.Add(new NpgsqlParameter("queue", NpgsqlDbType.Text) { Value = queue });
        insertCmd.Parameters.Add(new NpgsqlParameter("priority", NpgsqlDbType.Smallint) { Value = priority });
        insertCmd.Parameters.Add(new NpgsqlParameter("args", NpgsqlDbType.Jsonb) { Value = argsJson });
        insertCmd.Parameters.Add(new NpgsqlParameter("max_attempts", NpgsqlDbType.Integer) { Value = maxAttempts });
        AddNullable(insertCmd.Parameters, "retry_delays", retryDelays, NpgsqlDbType.Array | NpgsqlDbType.Integer);
        AddNullable(insertCmd.Parameters, "unique_key", uniqueKey, NpgsqlDbType.Text);
        insertCmd.Parameters.Add(new NpgsqlParameter("recurring_id", NpgsqlDbType.Text) { Value = id });

        var created = (bool)(await insertCmd.ExecuteScalarAsync(ct))!;
        return created
            ? new TriggerOutcome(TriggerOutcomeKind.Created, jobId, queue)
            : new TriggerOutcome(TriggerOutcomeKind.Duplicate, null, queue);
    }

    public async Task<bool> SetRecurringPausedAsync(string id, bool paused, string? actor, CancellationToken ct)
    {
        var sql = paused
            ? Render("""
                UPDATE {schema}.recurring_jobs
                SET paused = true, paused_at = now(), paused_by = @actor, updated_at = now()
                WHERE id = @id
                """)
            : Render("""
                UPDATE {schema}.recurring_jobs
                SET paused = false, paused_at = NULL, paused_by = NULL, updated_at = now(),
                    wake_at = CASE WHEN wake_at IS NULL THEN NULL ELSE LEAST(wake_at, now()) END
                WHERE id = @id
                """);

        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.Add(new NpgsqlParameter("id", NpgsqlDbType.Text) { Value = id });
        if (paused)
        {
            AddNullable(cmd.Parameters, "actor", actor, NpgsqlDbType.Text);
        }

        return await cmd.ExecuteNonQueryAsync(ct) == 1;
    }

    public async Task TryWriteAuditAsync(
        PgBoltStore store,
        string actor,
        string action,
        string targetType,
        string? targetId,
        string? details,
        CancellationToken ct)
    {
        try
        {
            await store.WriteAuditLogAsync(actor, action, targetType, targetId, clientIp: null, traceId: null, details, ct);
        }
        catch
        {
            // Best-effort audit persistence must not fail an already committed CLI mutation.
        }
    }

    private string Render(string template) => template.Replace("{schema}", _schema, StringComparison.Ordinal);

    private static void AddNullable(NpgsqlParameterCollection ps, string name, object? value, NpgsqlDbType type) =>
        ps.Add(new NpgsqlParameter(name, type) { Value = value ?? DBNull.Value });
}
