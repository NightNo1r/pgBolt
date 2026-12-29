using System.Collections.Concurrent;
using PgBolt.Postgres.Storage;

namespace PgBolt.Postgres.Client;

/// <summary>Caches job_types defaults for enqueue by name with a TTL (§6.2).</summary>
internal sealed class JobTypesCache
{
    internal const int MaxNegativeEntries = 1024;

    private sealed record CachedEntry(JobTypeRecord? Record, JobDescriptor? Descriptor, long LoadedAt);

    private static readonly CachedEntry EmptyEntry = new(null, null, 0);

    private readonly Func<string, CancellationToken, Task<JobTypeRecord?>> _load;
    private readonly TimeSpan _ttl;
    private readonly TimeProvider _time;
    private readonly int _maxNegativeEntries;
    private readonly ConcurrentDictionary<string, CachedEntry> _positive = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, long> _negative = new(StringComparer.Ordinal);
    private readonly Lock _inFlightLock = new();
    private readonly Dictionary<string, Task<CachedEntry>> _inFlight = new(StringComparer.Ordinal);

    public JobTypesCache(PgBoltStore store, TimeSpan ttl, TimeProvider time)
        : this(store.GetJobTypeAsync, ttl, time, MaxNegativeEntries)
    {
    }

    internal JobTypesCache(
        Func<string, CancellationToken, Task<JobTypeRecord?>> load,
        TimeSpan ttl,
        TimeProvider time,
        int maxNegativeEntries = MaxNegativeEntries)
    {
        _load = load;
        _ttl = ttl;
        _time = time;
        _maxNegativeEntries = maxNegativeEntries;
    }

    internal int NegativeCount => _negative.Count;

    internal int InFlightCount
    {
        get
        {
            lock (_inFlightLock)
            {
                return _inFlight.Count;
            }
        }
    }

    public async ValueTask<JobTypeRecord?> GetAsync(string name, CancellationToken ct) =>
        (await GetEntryAsync(name, ct)).Record;

    /// <summary>Gets defaults for enqueue by name. Throws UnknownJobException if the type is missing.</summary>
    public async ValueTask<JobDescriptor> GetDescriptorAsync(string name, CancellationToken ct) =>
        (await GetEntryAsync(name, ct)).Descriptor ?? throw new UnknownJobException(name);

    private ValueTask<CachedEntry> GetEntryAsync(string name, CancellationToken ct)
    {
        if (TryGetCached(name, out var cached))
        {
            return new(cached);
        }

        Task<CachedEntry> task;
        lock (_inFlightLock)
        {
            if (TryGetCached(name, out cached))
            {
                return new(cached);
            }

            if (!_inFlight.TryGetValue(name, out task!) || task.IsCompleted)
            {
                task = LoadAndStoreAsync(name);
                if (!task.IsCompleted)
                {
                    _inFlight[name] = task;
                }
            }
        }

        return new(task.WaitAsync(ct));
    }

    private bool TryGetCached(string name, out CachedEntry entry)
    {
        if (_positive.TryGetValue(name, out var positive) && _time.GetElapsedTime(positive.LoadedAt) < _ttl)
        {
            entry = positive;
            return true;
        }

        if (_negative.TryGetValue(name, out var loadedAt) && _time.GetElapsedTime(loadedAt) < _ttl)
        {
            entry = EmptyEntry;
            return true;
        }

        entry = EmptyEntry;
        return false;
    }

    private async Task<CachedEntry> LoadAndStoreAsync(string name)
    {
        try
        {
            var startedAt = _time.GetTimestamp();
            var record = await _load(name, CancellationToken.None);
            if (record is not null)
            {
                var descriptor = new JobDescriptor(record.Name, record.DefaultQueue, record.DefaultMaxAttempts,
                    record.DefaultPriority, record.DefaultRetryDelaysSeconds);
                var entry = new CachedEntry(record, descriptor, startedAt);
                _positive[name] = entry;
                _negative.TryRemove(name, out _);
                return entry;
            }

            _positive.TryRemove(name, out _);
            StoreNegative(name, startedAt);
            return EmptyEntry;
        }
        finally
        {
            lock (_inFlightLock)
            {
                _inFlight.Remove(name);
            }
        }
    }

    private void StoreNegative(string name, long startedAt)
    {
        if (_negative.ContainsKey(name))
        {
            _negative[name] = startedAt;
            return;
        }

        if (_negative.Count >= _maxNegativeEntries)
        {
            foreach (var pair in _negative)
            {
                if (_time.GetElapsedTime(pair.Value) >= _ttl)
                {
                    _negative.TryRemove(pair);
                }
            }

            if (_negative.Count >= _maxNegativeEntries)
            {
                _negative.Clear();
            }
        }

        _negative[name] = startedAt;
    }
}
