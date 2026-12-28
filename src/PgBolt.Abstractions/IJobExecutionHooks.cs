namespace PgBolt;

/// <summary>Runtime callbacks exposed through <see cref="JobContext"/> for progress reporting, durable checkpointing, and liveness heartbeats.</summary>
public interface IJobExecutionHooks
{
    /// <summary>Reports completion progress for the current job execution.</summary>
    /// <param name="percent">Completion percentage from 0 through 100.</param>
    /// <param name="message">Optional status message describing the current step.</param>
    /// <param name="ct">Token for cancelling the progress report.</param>
    /// <returns>A task representing the asynchronous report operation.</returns>
    ValueTask ReportProgressAsync(int percent, string? message, CancellationToken ct);

    /// <summary>Persists a durable checkpoint payload for the current job so later retries or resumes can continue from it.</summary>
    /// <param name="checkpointUtf8">UTF-8 encoded checkpoint state.</param>
    /// <param name="ct">Token for cancelling the checkpoint write.</param>
    /// <returns>A task representing the asynchronous save operation.</returns>
    ValueTask SaveCheckpointAsync(ReadOnlyMemory<byte> checkpointUtf8, CancellationToken ct);

    /// <summary>Signals that the executing job is still making progress for liveness tracking.</summary>
    void PulseHeartbeat();
}
