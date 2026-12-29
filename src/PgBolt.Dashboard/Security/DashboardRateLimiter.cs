using System.Collections.Concurrent;

namespace PgBolt.Dashboard.Security;

/// <summary>Thread-safe per-client-IP fixed-window rate limiter for mutating dashboard and admin API requests.</summary>
internal sealed class DashboardRateLimiter(int maxPerMinute, TimeProvider time)
{
    internal const int MaxBuckets = 4096;
    private const string OverflowKey = "__overflow__";
    private const int WindowSeconds = 60;
    private const int PruneThreshold = 1024;
    private static readonly long WindowTicks = TimeSpan.FromSeconds(WindowSeconds).Ticks;

    private readonly ConcurrentDictionary<string, WindowState> _buckets = new(StringComparer.Ordinal);
    private long _lastPrunedWindow = -1;

    internal int BucketCount => _buckets.Count;

    public bool Enabled => maxPerMinute > 0;

    public bool TryAcquire(string clientKey, out int retryAfterSeconds)
    {
        if (maxPerMinute <= 0)
        {
            retryAfterSeconds = 0;
            return true;
        }

        var nowTicks = time.GetUtcNow().UtcTicks;
        var currentWindow = nowTicks / WindowTicks;

        // Run expired-bucket pruning at most once per window to avoid O(N²) CPU blowup under key floods.
        var lastPruned = Volatile.Read(ref _lastPrunedWindow);
        if (_buckets.Count > PruneThreshold && lastPruned < currentWindow
            && Interlocked.CompareExchange(ref _lastPrunedWindow, currentWindow, lastPruned) == lastPruned)
        {
            PruneExpired(currentWindow);
        }

        if (!_buckets.TryGetValue(clientKey, out var bucket))
        {
            var key = _buckets.Count >= MaxBuckets ? OverflowKey : clientKey;
            bucket = _buckets.GetOrAdd(key, _ => new WindowState(currentWindow));
        }

        lock (bucket)
        {
            if (bucket.WindowIndex != currentWindow)
            {
                bucket.WindowIndex = currentWindow;
                bucket.Count = 0;
            }

            if (bucket.Count >= maxPerMinute)
            {
                var windowEndTicks = (currentWindow + 1) * WindowTicks;
                var remainingSeconds = (int)Math.Ceiling(TimeSpan.FromTicks(Math.Max(0, windowEndTicks - nowTicks)).TotalSeconds);
                retryAfterSeconds = Math.Max(1, remainingSeconds);
                return false;
            }

            bucket.Count++;
            retryAfterSeconds = 0;
            return true;
        }
    }

    private void PruneExpired(long currentWindow)
    {
        foreach (var pair in _buckets)
        {
            bool expired;
            lock (pair.Value)
            {
                expired = pair.Value.WindowIndex < currentWindow;
            }
            if (expired)
            {
                _buckets.TryRemove(KeyValuePair.Create(pair.Key, pair.Value));
            }
        }
    }

    private sealed class WindowState(long windowIndex)
    {
        public long WindowIndex = windowIndex;
        public int Count;
    }
}
