using System.Collections.Frozen;
using Microsoft.Extensions.Logging;
using PgBolt.Postgres.Client;
using PgBolt.Postgres.Storage;

namespace PgBolt.Server.Runtime;

/// <summary>
/// Process-wide queue settings. <see cref="Limits"/> gives the effective queue limits, including a pause at 0,
/// independently of weights. <see cref="Weights"/> gives effective weights independently of limits.
/// <see cref="Paused"/> tracks explicitly paused queues and <see cref="ClusterRateLimits"/> tracks cluster-wide token
/// bucket rate limits. Queue names use ordinal comparison.
/// </summary>
internal sealed record QueueSettingsSnapshot(
    FrozenDictionary<string, int> Limits,
    FrozenDictionary<string, int> Weights,
    FrozenSet<string>? Paused = null,
    FrozenDictionary<string, double>? ClusterRateLimits = null)
{
    private readonly FrozenSet<string> _paused = Paused ?? FrozenSet<string>.Empty;
    private readonly FrozenDictionary<string, double> _clusterRateLimits = ClusterRateLimits ?? FrozenDictionary<string, double>.Empty;

    public static QueueSettingsSnapshot Empty { get; } = new(
        FrozenDictionary<string, int>.Empty,
        FrozenDictionary<string, int>.Empty,
        FrozenSet<string>.Empty,
        FrozenDictionary<string, double>.Empty);

    public bool IsPaused(string queue) =>
        _paused.Contains(queue) || (Limits.TryGetValue(queue, out var limit) && limit == 0);

    public double? GetClusterRateLimit(string queue) =>
        _clusterRateLimits.TryGetValue(queue, out var rate) ? rate : null;

    public bool TryGet(string queue, out int? limit, out int? weight, out bool paused, out double? clusterMaxJobsPerSecond)
    {
        var hasLimit = Limits.TryGetValue(queue, out var l);
        var hasWeight = Weights.TryGetValue(queue, out var w);
        var isPaused = IsPaused(queue);
        var hasRate = _clusterRateLimits.TryGetValue(queue, out var r);

        limit = hasLimit ? l : null;
        weight = hasWeight ? w : null;
        paused = isPaused;
        clusterMaxJobsPerSecond = hasRate ? r : null;
        return hasLimit || hasWeight || isPaused || hasRate;
    }

    internal FrozenSet<string> EffectivePaused => _paused;
    internal FrozenDictionary<string, double> EffectiveClusterRateLimits => _clusterRateLimits;
}

/// <summary>
/// Process-wide queue settings snapshot. Loads queue_settings directly, bypassing the manager cache, and publishes the
/// entire snapshot. Readers access <see cref="Current"/> without locking. The initial load is a startup step and
/// <see cref="LoadAsync"/> propagates failure. The background loop then refreshes every QueueSettingsRefreshInterval
/// ±10%, retaining the previous snapshot on failure.
/// </summary>
internal sealed partial class QueueSettingsCache(IServerStore store, PgBoltProcessingOptions options, MonoClock clock, ILogger logger,
    PgBoltMetrics metrics)
    : IQueueSettingsRefresher
{
    private const double Jitter = 0.1;
    private static readonly TimeSpan ErrorLogPeriod = TimeSpan.FromMinutes(1);

    private readonly AsyncAutoResetEvent _signal = new();
    private readonly CancellationTokenSource _stop = new();
    private readonly LogThrottle _errorLog = new(clock, ErrorLogPeriod);
    private readonly Lock _listenersLock = new();
    private Action[] _listeners = [];
    private QueueSettingsSnapshot _current = QueueSettingsSnapshot.Empty;
    private Task _loop = Task.CompletedTask;
    private volatile bool _running;
    private int _waits;

    public QueueSettingsSnapshot Current => Volatile.Read(ref _current);

    internal Func<double> NextRandom { get; set; } = Random.Shared.NextDouble;

    /// <summary>For tests, counts waits that the loop has entered with their timer armed.</summary>
    internal int Waits => Volatile.Read(ref _waits);

    /// <summary>Registers a callback invoked whenever <see cref="LoadAsync"/> observes a settings change.</summary>
    public IDisposable OnChanged(Action callback)
    {
        ArgumentNullException.ThrowIfNull(callback);
        lock (_listenersLock)
        {
            _listeners = [.. _listeners, callback];
        }
        return new ChangeSubscription(this, callback);
    }

    private void RemoveListener(Action callback)
    {
        lock (_listenersLock)
        {
            var current = _listeners;
            var index = Array.IndexOf(current, callback);
            if (index < 0)
            {
                return;
            }
            if (current.Length == 1)
            {
                _listeners = [];
                return;
            }
            var next = new Action[current.Length - 1];
            current.AsSpan(0, index).CopyTo(next);
            current.AsSpan(index + 1).CopyTo(next.AsSpan(index));
            _listeners = next;
        }
    }

    private void NotifyChanged()
    {
        Action[] listeners;
        lock (_listenersLock)
        {
            listeners = _listeners;
        }
        for (var i = 0; i < listeners.Length; i++)
        {
            try
            {
                listeners[i]();
            }
            catch (Exception e)
            {
                Log.QueueSettingsRefreshFailed(logger, e);
            }
        }
    }

    public async Task LoadAsync(CancellationToken ct)
    {
        var rows = await store.GetActiveQueueSettingsAsync(ct);
        if (Matches(Volatile.Read(ref _current), rows))
        {
            return;
        }
        var limits = rows.Where(r => r.Limit is not null).ToFrozenDictionary(r => r.Queue, r => r.Limit!.Value, StringComparer.Ordinal);
        var weights = rows.Where(r => r.Weight is not null).ToFrozenDictionary(r => r.Queue, r => r.Weight!.Value, StringComparer.Ordinal);
        var paused = rows.Where(r => r.Paused).Select(r => r.Queue).ToFrozenSet(StringComparer.Ordinal);
        var rates = rows.Where(r => r.ClusterMaxJobsPerSecond is not null)
            .ToFrozenDictionary(r => r.Queue, r => r.ClusterMaxJobsPerSecond!.Value, StringComparer.Ordinal);
        Volatile.Write(ref _current, new QueueSettingsSnapshot(limits, weights, paused, rates));
        NotifyChanged();
    }

    private static bool Matches(QueueSettingsSnapshot current, IReadOnlyList<ActiveQueueSetting> rows)
    {
        var limitCount = 0;
        var weightCount = 0;
        var pausedCount = 0;
        var rateCount = 0;
        var currentPaused = current.EffectivePaused;
        var currentRates = current.EffectiveClusterRateLimits;
        for (var i = 0; i < rows.Count; i++)
        {
            var r = rows[i];
            if (r.Limit is { } limit)
            {
                limitCount++;
                if (!current.Limits.TryGetValue(r.Queue, out var existing) || existing != limit)
                {
                    return false;
                }
            }
            if (r.Weight is { } weight)
            {
                weightCount++;
                if (!current.Weights.TryGetValue(r.Queue, out var existing) || existing != weight)
                {
                    return false;
                }
            }
            if (r.Paused)
            {
                pausedCount++;
                if (!currentPaused.Contains(r.Queue))
                {
                    return false;
                }
            }
            if (r.ClusterMaxJobsPerSecond is { } rate)
            {
                rateCount++;
                if (!currentRates.TryGetValue(r.Queue, out var existing) || existing != rate)
                {
                    return false;
                }
            }
        }
        return limitCount == current.Limits.Count
               && weightCount == current.Weights.Count
               && pausedCount == currentPaused.Count
               && rateCount == currentRates.Count;
    }

    private sealed class ChangeSubscription(QueueSettingsCache owner, Action callback) : IDisposable
    {
        private Action? _callback = callback;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _callback, null) is { } cb)
            {
                owner.RemoveListener(cb);
            }
        }
    }

    public void Start()
    {
        _running = true;
        _loop = Task.Run(LoopAsync);
    }

    public async Task StopAsync()
    {
        _running = false;
        await _stop.CancelAsync();
        await _loop;
    }

    /// <summary>
    /// Requests an immediate refresh without waiting for it. Calls during a refresh latch a single follow-up refresh
    /// because the current one may have read the old state. Has no effect before Start or after StopAsync.
    /// </summary>
    public void RefreshNow()
    {
        if (_running)
            _signal.Set();
    }

    private async Task LoopAsync()
    {
        var token = _stop.Token;
        var consecutiveFailures = 0;
        while (!token.IsCancellationRequested)
        {
            var baseInterval = ProcessingMaintenance.ComputeBackoffDelay(options.QueueSettingsRefreshInterval, consecutiveFailures);
            var interval = baseInterval * (1 + Jitter * (2 * NextRandom() - 1));
            var wait = _signal.WaitAsync(interval, clock.Time, token);
            Interlocked.Increment(ref _waits);
            try
            {
                await wait;
                await LoadAsync(token);
                consecutiveFailures = 0;
            }
            catch (Exception e)
            {
                if (!token.IsCancellationRequested)
                {
                    consecutiveFailures++;
                    metrics.StorageError(StorageOperations.Settings);
                    if (_errorLog.TryEnter())
                    {
                        Log.QueueSettingsRefreshFailed(logger, e);
                    }
                }
            }
        }
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 1200, EventName = nameof(QueueSettingsRefreshFailed), Level = LogLevel.Warning,
            Message = "PgBolt: refreshing queue settings failed; using the previous snapshot.")]
        internal static partial void QueueSettingsRefreshFailed(ILogger logger, Exception e);
    }
}
