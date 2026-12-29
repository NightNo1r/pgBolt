using System.Globalization;
using System.Text;
using Npgsql;
using NpgsqlTypes;

namespace PgBolt.Postgres.Storage;

public sealed partial class PgBoltStore
{
    private const string JobTypeMismatchTemplate = """
        SELECT t.name
        FROM {schema}.job_types t
        JOIN unnest(@names::text[], @schemas::jsonb[]) AS u(name, args_schema) ON u.name = t.name
        WHERE t.published_by <> @published_by
          AND t.last_seen_at > now() - interval '5 minutes'
          AND t.args_schema <> u.args_schema
        """;

    private const string JobTypeUpsertTemplate = """
        INSERT INTO {schema}.job_types (name, args_schema, default_queue, default_max_attempts, default_priority,
                                        default_retry_delays, published_by, last_seen_at)
        SELECT u.name, u.args_schema, u.default_queue, u.default_max_attempts, u.default_priority,
               u.default_retry_delays::int[], @published_by, now()
        FROM unnest(@names::text[], @schemas::jsonb[], @queues::text[], @max_attempts::int[], @priorities::smallint[],
                    @retry_delays::text[])
             AS u(name, args_schema, default_queue, default_max_attempts, default_priority, default_retry_delays)
        ON CONFLICT (name) DO UPDATE SET
            args_schema = EXCLUDED.args_schema,
            default_queue = EXCLUDED.default_queue,
            default_max_attempts = EXCLUDED.default_max_attempts,
            default_priority = EXCLUDED.default_priority,
            default_retry_delays = EXCLUDED.default_retry_delays,
            published_by = EXCLUDED.published_by,
            last_seen_at = now()
        """;

    private const string GetJobTypeTemplate = """
        SELECT name, args_schema, default_queue, default_max_attempts, default_priority, default_retry_delays
        FROM {schema}.job_types WHERE name = @name
        """;

    private const string JobTypeNamesByQueuesTemplate = """
        SELECT name FROM {schema}.job_types WHERE default_queue = ANY(@queues) ORDER BY name
        """;

    private string JobTypeMismatchSql => field ??= Render(JobTypeMismatchTemplate);
    private string JobTypeUpsertSql => field ??= Render(JobTypeUpsertTemplate);
    private string GetJobTypeSql => field ??= Render(GetJobTypeTemplate);
    private string JobTypeNamesByQueuesSql => field ??= Render(JobTypeNamesByQueuesTemplate);

    /// <summary>Upserts job type descriptors and returns names whose published argument schemas differ from other recent publishers.</summary>
    /// <param name="types">Job type records to publish.</param>
    /// <param name="publishedBy">Identifier of the publishing server.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>Names of job types with schema mismatches.</returns>
    public Task<IReadOnlyList<string>> PublishJobTypesAsync(IReadOnlyList<JobTypeRecord> types, string publishedBy, CancellationToken ct)
    {
        if (types.Count == 0)
        {
            return Task.FromResult<IReadOnlyList<string>>([]);
        }

        var count = types.Count;
        var names = new string[count];
        var schemas = new string[count];
        var queues = new string[count];
        var maxAttempts = new int[count];
        var priorities = new short[count];
        var retryDelays = new string?[count];
        for (var i = 0; i < count; i++)
        {
            var t = types[i];
            names[i] = t.Name;
            schemas[i] = t.ArgsSchemaJson;
            queues[i] = t.DefaultQueue;
            maxAttempts[i] = t.DefaultMaxAttempts;
            priorities[i] = t.DefaultPriority;
            retryDelays[i] = FormatIntArray(t.DefaultRetryDelaysSeconds);
        }

        return RunAsync<IReadOnlyList<string>>(async c =>
        {
            await using var conn = await _dataSource.OpenConnectionAsync(c);
            await using var tx = await conn.BeginTransactionAsync(c);

            IReadOnlyList<string> mismatches;
            await using (var check = CreateCommand(JobTypeMismatchSql, conn, tx))
            {
                P.Add(check.Parameters, "names", names);
                P.Add(check.Parameters, "schemas", schemas, NpgsqlDbType.Array | NpgsqlDbType.Jsonb);
                P.Add(check.Parameters, "published_by", publishedBy);
                await PrepareAsync(check, c);
                await using var r = await check.ExecuteReaderAsync(c);
                mismatches = await r.ReadListAsync(static r => r.GetString(0), c);
            }

            await using (var upsert = CreateCommand(JobTypeUpsertSql, conn, tx))
            {
                var ps = upsert.Parameters;
                P.Add(ps, "names", names);
                P.Add(ps, "schemas", schemas, NpgsqlDbType.Array | NpgsqlDbType.Jsonb);
                P.Add(ps, "queues", queues);
                P.Add(ps, "max_attempts", maxAttempts);
                P.Add(ps, "priorities", priorities);
                P.Add(ps, "retry_delays", retryDelays, NpgsqlDbType.Array | NpgsqlDbType.Text);
                P.Add(ps, "published_by", publishedBy);
                await PrepareAsync(upsert, c);
                await upsert.ExecuteNonQueryAsync(c);
            }

            await tx.CommitAsync(c);
            return mismatches;
        }, ct);
    }

    /// <summary>Reads a single job type record by name.</summary>
    /// <param name="name">Registered job type name.</param>
    /// <param name="ct">Token for cancelling the operation.</param>
    /// <returns>The job type record, or <see langword="null"/> if absent.</returns>
    public Task<JobTypeRecord?> GetJobTypeAsync(string name, CancellationToken ct) =>
        QuerySingleAsync(
            GetJobTypeSql,
            name,
            static (ps, n) => P.Add(ps, "name", n),
            static async (r, _, c) => await r.ReadAsync(c)
                ? new JobTypeRecord(r.GetString(0), r.GetString(1), r.GetString(2), r.GetInt32(3), r.GetInt16(4), r.GetNullable<int[]>(5))
                : null,
            ct);

    /// <summary>Names from job_types whose default_queue is in queues, used for the startup NoExecutor warning (Part 3 §4.4, step 4).</summary>
    public Task<IReadOnlyList<string>> GetJobTypeNamesByQueuesAsync(IReadOnlyList<string> queues, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(queues);
        if (queues.Count == 0)
        {
            return Task.FromResult<IReadOnlyList<string>>([]);
        }

        var array = queues is string[] arr ? arr : queues.ToArray();
        return QueryAsync(
            JobTypeNamesByQueuesSql,
            array,
            static (ps, q) => P.Add(ps, "queues", q),
            static (r, _, c) => r.ReadListAsync(static r => r.GetString(0), c),
            ct);
    }

    private static string? FormatIntArray(int[]? values)
    {
        if (values is null)
        {
            return null;
        }

        if (values.Length == 0)
        {
            return "{}";
        }

        var sb = new StringBuilder();
        sb.Append('{');
        for (var i = 0; i < values.Length; i++)
        {
            if (i > 0)
            {
                sb.Append(',');
            }

            sb.Append(CultureInfo.InvariantCulture, $"{values[i]}");
        }

        sb.Append('}');
        return sb.ToString();
    }
}
