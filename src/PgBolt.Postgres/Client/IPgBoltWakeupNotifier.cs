namespace PgBolt.Postgres.Client;

/// <summary>Notifies local workers after an external transaction commits (outbox pattern).</summary>
public interface IPgBoltWakeupNotifier
{
    void NotifyEnqueued(string queue);
}

internal sealed class WakeupNotifierAdapter(IWakeupSignal signal) : IPgBoltWakeupNotifier
{
    public void NotifyEnqueued(string queue)
    {
        ArgumentException.ThrowIfNullOrEmpty(queue);
        signal.Signal(queue);
    }
}
