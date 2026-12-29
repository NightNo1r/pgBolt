using System.Collections.Frozen;

namespace PgBolt.Postgres.Client;

/// <summary>
/// Caches queue settings for a TTL measured by <see cref="TimeProvider"/>. Without <c>duration</c>, every read starts a load. Concurrent misses
/// share a load independent of caller cancellation. Failures are never cached. Invalidation advances the generation so an earlier load cannot
/// cache stale data for the full TTL. The next caller starts a new load.
/// </summary>
internal sealed class QueueSettingsReadCache(TimeSpan? duration, TimeProvider time)
{
    private sealed record Snapshot(
        IReadOnlyList<QueueSettings> List,
        FrozenDictionary<string, QueueSettings> ByQueue,
        long LoadedAt);

    private readonly Lock _lock = new();
    private long _generation;
    private Task<Snapshot>? _inFlight;
    private Snapshot? _snapshot;

    public bool Enabled => duration is not null;

    public ValueTask<IReadOnlyList<QueueSettings>> GetAsync(Func<CancellationToken, Task<IReadOnlyList<QueueSettings>>> load, CancellationToken ct)
    {
        if (duration is not { } ttl)
        {
            return new(load(ct));
        }

        var task = GetOrStartLoad(ttl, load, out var cached);
        return task is null ? new(cached!.List) : UnwrapListAsync(task, ct);
    }

    public ValueTask<QueueSettings?> GetQueueAsync(
        string queue, Func<CancellationToken, Task<IReadOnlyList<QueueSettings>>> load, CancellationToken ct)
    {
        if (duration is not { } ttl)
        {
            throw new InvalidOperationException("QueueSettingsReadCache is disabled.");
        }

        var task = GetOrStartLoad(ttl, load, out var cached);
        return task is null
            ? new(cached!.ByQueue.GetValueOrDefault(queue))
            : UnwrapQueueAsync(task, queue, ct);
    }

    public void Invalidate()
    {
        lock (_lock)
        {
            _generation++;
            _inFlight = null;
            _snapshot = null;
        }
    }

    private Task<Snapshot>? GetOrStartLoad(
        TimeSpan ttl, Func<CancellationToken, Task<IReadOnlyList<QueueSettings>>> load, out Snapshot? cached)
    {
        lock (_lock)
        {
            if (_snapshot is { } s && time.GetElapsedTime(s.LoadedAt) < ttl)
            {
                cached = s;
                return null;
            }

            // Завершённая загрузка уже положила снимок или упала — её не переиспользуем.
            if (_inFlight is not { IsCompleted: false })
            {
                _inFlight = LoadAsync(load, _generation);
            }

            cached = null;
            return _inFlight;
        }
    }

    private async Task<Snapshot> LoadAsync(Func<CancellationToken, Task<IReadOnlyList<QueueSettings>>> load, long generation)
    {
        var startedAt = time.GetTimestamp();
        var value = await load(CancellationToken.None);
        var byQueue = value.ToFrozenDictionary(static s => s.Queue, StringComparer.Ordinal);
        var snapshot = new Snapshot(value, byQueue, startedAt);
        lock (_lock)
        {
            if (generation == _generation)
            {
                _snapshot = snapshot;
            }
        }

        return snapshot;
    }

    private static async ValueTask<IReadOnlyList<QueueSettings>> UnwrapListAsync(Task<Snapshot> task, CancellationToken ct) =>
        (await task.WaitAsync(ct)).List;

    private static async ValueTask<QueueSettings?> UnwrapQueueAsync(Task<Snapshot> task, string queue, CancellationToken ct) =>
        (await task.WaitAsync(ct)).ByQueue.GetValueOrDefault(queue);
}
