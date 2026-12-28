using System.Collections.Concurrent;

namespace PgBolt.Postgres.Client;

/// <summary>In-process cancellation signal keyed by job ID with lock-free lookups on the hot path.</summary>
public sealed class InProcessCancelSignal : ICancelSignal
{
    private readonly ConcurrentDictionary<Guid, Action<string?>[]> _subscribers = new();

    public void Signal(Guid jobId, string? reason)
    {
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
