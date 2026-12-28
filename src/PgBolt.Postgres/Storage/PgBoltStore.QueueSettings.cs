using Npgsql;
using NpgsqlTypes;

namespace PgBolt.Postgres.Storage;

public sealed partial class PgBoltStore
{
    // Один statement: prev читает прежние значения, блокируя существующие строки в порядке queue, ins/upd пишут новые,
    // итоговый SELECT отдаёт только свежие расхождения с чужой публикацией. Редкий 40P01 при одновременной вставке новых
    // строк несколькими процессами повторяет DbRetry.
    private const string SyncQueueDefaultsTemplate = """
        WITH u AS (
            SELECT * FROM unnest(@queues::text[], @limits::int[], @weights::int[]) AS u(queue, lim, weight)
        ),
        prev AS (
            SELECT s.queue, s.default_max_concurrency, s.default_weight, s.default_published_by, s.default_updated_at
            FROM {schema}.queue_settings s JOIN u ON u.queue = s.queue
            ORDER BY s.queue FOR UPDATE OF s
        ),
        ins AS (
            INSERT INTO {schema}.queue_settings AS s (queue, default_max_concurrency, default_weight, default_published_by, default_updated_at)
            SELECT queue, lim, weight, @published_by, now() FROM u WHERE lim IS NOT NULL OR weight IS NOT NULL ORDER BY queue
            ON CONFLICT (queue) DO UPDATE SET default_max_concurrency = EXCLUDED.default_max_concurrency,
                default_weight = EXCLUDED.default_weight, default_published_by = EXCLUDED.default_published_by,
                default_updated_at = EXCLUDED.default_updated_at
        ),
        upd AS (
            UPDATE {schema}.queue_settings s SET default_max_concurrency = NULL, default_weight = NULL,
                default_published_by = @published_by, default_updated_at = now()
            FROM u WHERE s.queue = u.queue AND u.lim IS NULL AND u.weight IS NULL
        )
        SELECT p.queue, p.default_max_concurrency, p.default_weight, p.default_published_by
        FROM prev p JOIN u ON u.queue = p.queue
        WHERE p.default_published_by IS NOT NULL AND p.default_published_by <> @published_by
          AND p.default_updated_at > now() - interval '5 minutes'
          AND (p.default_max_concurrency IS DISTINCT FROM u.lim OR p.default_weight IS DISTINCT FROM u.weight)
        """;

    /// <summary>Effective concurrency limit in queue_settings. Explicit pause overrides limits to 0; otherwise an override takes precedence over
    /// the code-defined value. NULL means unlimited.</summary>
    private const string EffectiveLimit =
        "CASE WHEN paused THEN 0 WHEN override_concurrency_set THEN override_max_concurrency ELSE default_max_concurrency END";

    private const string ActiveQueueSettingsTemplate = $$"""
        SELECT queue, lim, weight, paused, max_jobs_per_second FROM (
            SELECT queue, {{EffectiveLimit}} AS lim,
                   CASE WHEN override_weight_set THEN override_weight ELSE default_weight END AS weight,
                   paused,
                   max_jobs_per_second
            FROM {schema}.queue_settings
        ) s
        WHERE lim IS NOT NULL OR weight IS NOT NULL OR paused OR max_jobs_per_second IS NOT NULL
        ORDER BY queue
        """;

    private const string QueueSettingsColumns = """
        queue, default_max_concurrency, default_weight, default_published_by,
        override_concurrency_set, override_max_concurrency, override_concurrency_updated_by, override_concurrency_updated_at,
        override_weight_set, override_weight, override_weight_updated_by, override_weight_updated_at,
        paused, max_jobs_per_second
        """;

    private const string ListQueueSettingsTemplate = "SELECT " + QueueSettingsColumns + " FROM {schema}.queue_settings ORDER BY queue";

    private const string GetQueueSettingsTemplate = "SELECT " + QueueSettingsColumns + " FROM {schema}.queue_settings WHERE queue = @queue";

    private const string SetConcurrencyOverrideTemplate = """
        INSERT INTO {schema}.queue_settings (queue, override_concurrency_set, override_max_concurrency,
                                             override_concurrency_updated_by, override_concurrency_updated_at)
        VALUES (@queue, true, @value, @by, now())
        ON CONFLICT (queue) DO UPDATE SET override_concurrency_set = true, override_max_concurrency = EXCLUDED.override_max_concurrency,
            override_concurrency_updated_by = EXCLUDED.override_concurrency_updated_by,
            override_concurrency_updated_at = EXCLUDED.override_concurrency_updated_at
        """;

    private const string ResetConcurrencyOverrideTemplate = """
        UPDATE {schema}.queue_settings SET override_concurrency_set = false, override_max_concurrency = NULL,
            override_concurrency_updated_by = NULL, override_concurrency_updated_at = NULL
        WHERE queue = @queue
        """;

    private const string SetWeightOverrideTemplate = """
        INSERT INTO {schema}.queue_settings (queue, override_weight_set, override_weight, override_weight_updated_by, override_weight_updated_at)
        VALUES (@queue, true, @value, @by, now())
        ON CONFLICT (queue) DO UPDATE SET override_weight_set = true, override_weight = EXCLUDED.override_weight,
            override_weight_updated_by = EXCLUDED.override_weight_updated_by, override_weight_updated_at = EXCLUDED.override_weight_updated_at
        """;

    private const string ResetWeightOverrideTemplate = """
        UPDATE {schema}.queue_settings SET override_weight_set = false, override_weight = NULL,
            override_weight_updated_by = NULL, override_weight_updated_at = NULL
        WHERE queue = @queue
        """;

    private const string SetQueuePausedTemplate = """
        INSERT INTO {schema}.queue_settings (queue, paused)
        VALUES (@queue, @paused)
        ON CONFLICT (queue) DO UPDATE SET paused = EXCLUDED.paused
        """;

    private const string SetClusterRateLimitTemplate = """
        INSERT INTO {schema}.queue_settings (queue, max_jobs_per_second)
        VALUES (@queue, @rate)
        ON CONFLICT (queue) DO UPDATE SET max_jobs_per_second = EXCLUDED.max_jobs_per_second
        """;

    private string SyncQueueDefaultsSql => field ??= Render(SyncQueueDefaultsTemplate);
    private string ActiveQueueSettingsSql => field ??= Render(ActiveQueueSettingsTemplate);
    private string ListQueueSettingsSql => field ??= Render(ListQueueSettingsTemplate);
    private string GetQueueSettingsSql => field ??= Render(GetQueueSettingsTemplate);
    private string SetConcurrencyOverrideSql => field ??= Render(SetConcurrencyOverrideTemplate);
    private string ResetConcurrencyOverrideSql => field ??= Render(ResetConcurrencyOverrideTemplate);
    private string SetWeightOverrideSql => field ??= Render(SetWeightOverrideTemplate);
    private string ResetWeightOverrideSql => field ??= Render(ResetWeightOverrideTemplate);
    private string SetQueuePausedSql => field ??= Render(SetQueuePausedTemplate);
    private string SetClusterRateLimitSql => field ??= Render(SetClusterRateLimitTemplate);

    /// <summary>
    /// Publishes code-defined queue defaults. Entries in <paramref name="defaults"/> are unique by <see cref="QueueDefault.Queue"/>. SQL ORDER BY
    /// determines lock order. Returns rows another process wrote with different values within the last five minutes. Preserves overrides.
    /// </summary>
    public Task<IReadOnlyList<QueueDefaultConflict>> SyncQueueDefaultsAsync(IReadOnlyList<QueueDefault> defaults, string publishedBy, CancellationToken ct)
    {
        if (defaults.Count == 0)
        {
            return Task.FromResult<IReadOnlyList<QueueDefaultConflict>>([]);
        }

        var count = defaults.Count;
        var queues = new string[count];
        var limits = new int?[count];
        var weights = new int?[count];
        for (var i = 0; i < count; i++)
        {
            var d = defaults[i];
            queues[i] = d.Queue;
            limits[i] = d.MaxConcurrency;
            weights[i] = d.Weight;
        }

        return QueryAsync(
            SyncQueueDefaultsSql,
            (Queues: queues, Limits: limits, Weights: weights, PublishedBy: publishedBy),
            static (ps, s) =>
            {
                P.Add(ps, "queues", s.Queues);
                P.Add(ps, "limits", s.Limits, NpgsqlDbType.Array | NpgsqlDbType.Integer);
                P.Add(ps, "weights", s.Weights, NpgsqlDbType.Array | NpgsqlDbType.Integer);
                P.Add(ps, "published_by", s.PublishedBy);
            },
            static (r, _, c) => r.ReadListAsync(static r => new QueueDefaultConflict(
                r.GetString(0), r.GetNullableValue<int>(1), r.GetNullableValue<int>(2), r.GetString(3)), c),
            ct);
    }

    /// <summary>Queues with an effective limit, weight, pause flag, or cluster rate limit, applying overrides before code-defined defaults.</summary>
    public Task<IReadOnlyList<ActiveQueueSetting>> GetActiveQueueSettingsAsync(CancellationToken ct) =>
        QueryAsync(
            ActiveQueueSettingsSql,
            0,
            static (_, _) => { },
            static (r, _, c) => r.ReadListAsync(static r => new ActiveQueueSetting(
                r.GetString(0),
                r.GetNullableValue<int>(1),
                r.GetNullableValue<int>(2),
                r.GetBoolean(3),
                r.GetNullableValue<double>(4)), c),
            ct);

    internal Task<IReadOnlyList<QueueSettings>> ListQueueSettingsAsync(CancellationToken ct) =>
        QueryAsync(
            ListQueueSettingsSql,
            0,
            static (_, _) => { },
            static (r, _, c) => r.ReadListAsync(ReadQueueSettings, c),
            ct);

    internal Task<QueueSettings?> GetQueueSettingsAsync(string queue, CancellationToken ct) =>
        QuerySingleAsync(
            GetQueueSettingsSql,
            queue,
            static (ps, q) => P.Add(ps, "queue", q),
            static async (r, _, c) => await r.ReadAsync(c) ? ReadQueueSettings(r) : null,
            ct);

    internal Task SetConcurrencyOverrideAsync(string queue, int? maxConcurrency, string? updatedBy, CancellationToken ct) =>
        NonQueryAsync(
            SetConcurrencyOverrideSql,
            (Queue: queue, Value: maxConcurrency, By: updatedBy),
            static (ps, s) => BindOverride(ps, s.Queue, s.Value, s.By),
            ct);

    internal Task ResetConcurrencyOverrideAsync(string queue, CancellationToken ct) =>
        NonQueryAsync(
            ResetConcurrencyOverrideSql,
            queue,
            static (ps, q) => P.Add(ps, "queue", q),
            ct);

    internal Task SetWeightOverrideAsync(string queue, int? weight, string? updatedBy, CancellationToken ct) =>
        NonQueryAsync(
            SetWeightOverrideSql,
            (Queue: queue, Value: weight, By: updatedBy),
            static (ps, s) => BindOverride(ps, s.Queue, s.Value, s.By),
            ct);

    internal Task ResetWeightOverrideAsync(string queue, CancellationToken ct) =>
        NonQueryAsync(
            ResetWeightOverrideSql,
            queue,
            static (ps, q) => P.Add(ps, "queue", q),
            ct);

    internal Task SetQueuePausedAsync(string queue, bool paused, CancellationToken ct) =>
        NonQueryAsync(
            SetQueuePausedSql,
            (Queue: queue, Paused: paused),
            static (ps, s) =>
            {
                P.Add(ps, "queue", s.Queue);
                P.Add(ps, "paused", s.Paused);
            },
            ct);

    internal Task SetClusterRateLimitAsync(string queue, double? maxJobsPerSecond, CancellationToken ct) =>
        NonQueryAsync(
            SetClusterRateLimitSql,
            (Queue: queue, Rate: maxJobsPerSecond),
            static (ps, s) =>
            {
                P.Add(ps, "queue", s.Queue);
                P.AddValue(ps, "rate", s.Rate, NpgsqlDbType.Double);
            },
            ct);

    private static void BindOverride(NpgsqlParameterCollection ps, string queue, int? value, string? updatedBy)
    {
        P.Add(ps, "queue", queue);
        P.AddValue(ps, "value", value, NpgsqlDbType.Integer);
        P.AddNullable(ps, "by", updatedBy, NpgsqlDbType.Text);
    }

    private static QueueSettings ReadQueueSettings(NpgsqlDataReader r) => new(
        r.GetString(0), r.GetNullableValue<int>(1), r.GetNullableValue<int>(2), r.GetNullable<string>(3),
        r.GetBoolean(4), r.GetNullableValue<int>(5), r.GetNullable<string>(6), r.GetNullableValue<DateTimeOffset>(7),
        r.GetBoolean(8), r.GetNullableValue<int>(9), r.GetNullable<string>(10), r.GetNullableValue<DateTimeOffset>(11),
        r.GetBoolean(12), r.GetNullableValue<double>(13));
}
