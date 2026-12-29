using Microsoft.Extensions.DependencyInjection;
using PgBolt.Postgres.Storage;

namespace PgBolt.Postgres.Client;

/// <summary>
/// Manages queue limit and weight overrides. Validates before accessing the database. After any write attempt, clears this process's read cache
/// and refreshes local servers. A write that reported failure might still have committed.
/// </summary>
internal sealed class QueueSettingsManager(PgBoltStore store, QueueSettingsReadCache cache, IServiceProvider services,
    string? serviceKey = null) : IQueueSettingsManager
{
    internal const int MaxWeight = 1000;

    public ValueTask<IReadOnlyList<QueueSettings>> ListAsync(CancellationToken ct = default) =>
        cache.GetAsync(store.ListQueueSettingsAsync, ct);

    // Без кэша — одна строка, не вся таблица.
    public ValueTask<QueueSettings?> GetAsync(string queue, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        return cache.Enabled
            ? cache.GetQueueAsync(queue, store.ListQueueSettingsAsync, ct)
            : new(store.GetQueueSettingsAsync(queue, ct));
    }

    public async ValueTask SetConcurrencyOverrideAsync(string queue, int? maxConcurrency, string? updatedBy = null, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        if (maxConcurrency < 0)
            throw new ArgumentOutOfRangeException(nameof(maxConcurrency), maxConcurrency, "maxConcurrency must be null (no limit), 0 (pause) or >= 1.");
        await WriteAsync(() => store.SetConcurrencyOverrideAsync(queue, maxConcurrency, updatedBy, ct));
    }

    public async ValueTask ResetConcurrencyOverrideAsync(string queue, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        await WriteAsync(() => store.ResetConcurrencyOverrideAsync(queue, ct));
    }

    public async ValueTask SetWeightOverrideAsync(string queue, int? weight, string? updatedBy = null, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        if (weight is < 1 or > MaxWeight)
            throw new ArgumentOutOfRangeException(nameof(weight), weight, $"weight must be null (no weight) or between 1 and {MaxWeight}.");
        await WriteAsync(() => store.SetWeightOverrideAsync(queue, weight, updatedBy, ct));
    }

    public async ValueTask ResetWeightOverrideAsync(string queue, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        await WriteAsync(() => store.ResetWeightOverrideAsync(queue, ct));
    }

    public async ValueTask PauseQueueAsync(string queue, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        await WriteAsync(() => store.SetQueuePausedAsync(queue, paused: true, ct));
    }

    public async ValueTask ResumeQueueAsync(string queue, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        await WriteAsync(() => store.SetQueuePausedAsync(queue, paused: false, ct));
    }

    public async ValueTask SetClusterRateLimitAsync(string queue, double? maxJobsPerSecond, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        if (maxJobsPerSecond is { } rate && (rate <= 0 || !double.IsFinite(rate)))
        {
            throw new ArgumentOutOfRangeException(nameof(maxJobsPerSecond), rate, "maxJobsPerSecond must be null or positive and finite.");
        }

        await WriteAsync(() => store.SetClusterRateLimitAsync(queue, maxJobsPerSecond, ct));
    }

    public void InvalidateCache() => cache.Invalidate();

    // Рефрешер берётся при вызове: AddPgBoltServer может быть вызван после AddPgBolt.
    private async Task WriteAsync(Func<Task> write)
    {
        try
        {
            await write();
        }
        finally
        {
            cache.Invalidate();
            var refresher = serviceKey is not null
                ? services.GetKeyedService<IQueueSettingsRefresher>(serviceKey)
                : services.GetService<IQueueSettingsRefresher>();
            refresher?.RefreshNow();
        }
    }
}
