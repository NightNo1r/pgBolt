using System.Collections.Concurrent;

namespace PgBolt.Postgres.Client;

/// <summary>In-process cancellation signal keyed by job ID with lock-free lookups on the hot path.</summary>
public sealed class InProcessCancelSignal : ICancelSignal
{
    private readonly ConcurrentDictionary<Guid, Action<string?>[]> _subscribers = new();
    private readonly Lock _allGate = new();
    private volatile Action<Guid, string?>[] _allSubscribers = [];

    /// <inheritdoc />
    public void Signal(Guid jobId, string? reason)
    {
        var all = _allSubscribers;
        for (var i = 0; i < all.Length; i++)
        {
            try
            {
                all[i](jobId, reason);
            }
            catch
            {
                // Faulty subscriber must not block other subscribers or CancelAsync.
            }
        }

        if (!_subscribers.TryGetValue(jobId, out var callbacks))
        {
            return;
        }

        for (var i = 0; i < callbacks.Length; i++)
        {
            try
            {
                callbacks[i](reason);
            }
            catch
            {
                // Faulty subscriber must not block other subscribers or CancelAsync.
            }
        }
    }

    internal IDisposable SubscribeAll(Action<Guid, string?> handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        lock (_allGate)
        {
            _allSubscribers = [.. _allSubscribers, handler];
        }

        return new SignalSubscribers.Subscription(() => UnsubscribeAll(handler));
    }

    private void UnsubscribeAll(Action<Guid, string?> handler)
    {
        lock (_allGate)
        {
            var current = _allSubscribers;
            var index = Array.IndexOf(current, handler);
            if (index < 0)
            {
                return;
            }

            if (current.Length == 1)
            {
                _allSubscribers = [];
                return;
            }

            var next = new Action<Guid, string?>[current.Length - 1];
            Array.Copy(current, 0, next, 0, index);
            Array.Copy(current, index + 1, next, index, current.Length - index - 1);
            _allSubscribers = next;
        }
    }

    /// <inheritdoc />
    public IDisposable Subscribe(Guid jobId, Action<string?> onCancel)
    {
        ArgumentNullException.ThrowIfNull(onCancel);
        _subscribers.AddOrUpdate(
            jobId,
            static (_, cb) => [cb],
            static (_, existing, cb) => [.. existing, cb],
            onCancel);
        return new SignalSubscribers.Subscription(() => Unsubscribe(jobId, onCancel));
    }

    private void Unsubscribe(Guid jobId, Action<string?> onCancel)
    {
        while (_subscribers.TryGetValue(jobId, out var existing))
        {
            var index = Array.IndexOf(existing, onCancel);
            if (index < 0)
            {
                return;
            }

            if (existing.Length == 1)
            {
                if (_subscribers.TryRemove(new KeyValuePair<Guid, Action<string?>[]>(jobId, existing)))
                {
                    return;
                }

                continue;
            }

            var next = new Action<string?>[existing.Length - 1];
            Array.Copy(existing, 0, next, 0, index);
            Array.Copy(existing, index + 1, next, index, existing.Length - index - 1);
            if (_subscribers.TryUpdate(jobId, next, existing))
            {
                return;
            }
        }
    }
}
