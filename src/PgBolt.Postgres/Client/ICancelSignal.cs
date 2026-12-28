namespace PgBolt.Postgres.Client;

/// <summary>Local cancellation signal for running jobs executed by co-located workers.</summary>
public interface ICancelSignal
{
    /// <summary>Signals cancellation for a single running job.</summary>
    /// <param name="jobId">Identifier of the job to cancel.</param>
    /// <param name="reason">Optional sanitized cancellation reason.</param>
    void Signal(Guid jobId, string? reason);

    /// <summary>Subscribes a callback invoked when cancellation is signaled for <paramref name="jobId"/>.</summary>
    /// <param name="jobId">Identifier of the job to observe.</param>
    /// <param name="onCancel">Callback invoked with the optional cancellation reason.</param>
    /// <returns>A disposable subscription.</returns>
    IDisposable Subscribe(Guid jobId, Action<string?> onCancel);
}
