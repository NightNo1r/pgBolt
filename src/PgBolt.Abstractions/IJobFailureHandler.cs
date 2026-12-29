namespace PgBolt;

/// <summary>Details supplied to <see cref="IJobFailureHandler"/> when a job reaches a terminal failure state.</summary>
/// <param name="JobId">Identifier of the failed job.</param>
/// <param name="JobName">Registered job type name.</param>
/// <param name="Queue">Queue from which the job was executed.</param>
/// <param name="Attempt">Attempt number on which the job failed.</param>
/// <param name="MaxAttempts">Maximum number of attempts configured for the job.</param>
/// <param name="ErrorMessage">Short error message describing the failure, if available.</param>
/// <param name="ExceptionDetails">Formatted exception details or stack trace, if available.</param>
/// <param name="FailureKind">Classification of the failure (for example, exhausted retries or aborted), if available.</param>
/// <param name="BatchId">Containing batch identifier, if the job belongs to a batch.</param>
/// <param name="Headers">Custom metadata headers attached to the job, if any.</param>
/// <param name="FailedAt">UTC timestamp when the job transitioned to the terminal failed state.</param>
public sealed record JobFailureContext(
    JobId JobId,
    string JobName,
    string Queue,
    int Attempt,
    int MaxAttempts,
    string? ErrorMessage,
    string? ExceptionDetails,
    string? FailureKind,
    BatchId? BatchId,
    IReadOnlyDictionary<string, string>? Headers,
    DateTimeOffset FailedAt);

/// <summary>Hook invoked after a job reaches a terminal failure state (dead-letter notification).</summary>
public interface IJobFailureHandler
{
    /// <summary>Handles a terminally failed job.</summary>
    /// <param name="context">Failure details for the terminated job.</param>
    /// <param name="ct">Token for cancelling the handler operation.</param>
    /// <returns>A task representing the asynchronous handling operation.</returns>
    ValueTask OnJobFailedAsync(JobFailureContext context, CancellationToken ct);
}
