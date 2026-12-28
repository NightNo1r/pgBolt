namespace PgBolt.Postgres.Client;

/// <summary>Notifies local workers after an external transaction commits (outbox pattern).</summary>
public interface IPgBoltWakeupNotifier
{
    /// <summary>Wakes local dispatchers polling <paramref name="queue"/>.</summary>
    /// <param name="queue">Queue name containing newly committed jobs.</param>
    void NotifyEnqueued(string queue);

    /// <summary>Wakes the local workflow resolver after an external transaction commits workflow signals or continuations.</summary>
    void NotifyWorkflowResolver() { }
}

internal sealed class WakeupNotifierAdapter(IWakeupSignal signal, ICompletionSignal? completions = null) : IPgBoltWakeupNotifier
{
    public void NotifyEnqueued(string queue)
    {
        ArgumentException.ThrowIfNullOrEmpty(queue);
        signal.Signal(queue);
    }

    public void NotifyWorkflowResolver() => completions?.Signal();
}
