namespace PgBolt;

/// <summary>Outcome of an enqueue operation.</summary>
/// <param name="Id">Identifier of the enqueued or existing conflicting job, or null when unavailable.</param>
/// <param name="Created">True when a new job was created.</param>
/// <param name="Replaced">True when an existing pending job was replaced under <see cref="UniqueConflictPolicy.Replace"/>.</param>
public readonly record struct EnqueueResult(JobId? Id, bool Created, bool Replaced = false);

/// <summary>Outcome of cancelling a job.</summary>
public enum CancelResult
{
    /// <summary>No job with the requested identifier exists.</summary>
    NotFound,

    /// <summary>The job had already reached a terminal state.</summary>
    AlreadyFinished,

    /// <summary>The job was cancelled immediately before execution finished.</summary>
    Cancelled,

    /// <summary>A cancellation request was recorded for a running job.</summary>
    CancellationRequested,
}

/// <summary>Outcome of requeueing a terminal job.</summary>
public enum RequeueResult
{
    /// <summary>No job with the requested identifier exists.</summary>
    NotFound,

    /// <summary>The job is not in a terminal state that can be requeued.</summary>
    NotTerminal,

    /// <summary>Requeueing failed because another active job holds the same unique key.</summary>
    Conflict,

    /// <summary>The job was moved back to the pending queue.</summary>
    Requeued,
}

/// <summary>Filter for listing, bulk-requeuing, and purging failed jobs.</summary>
/// <param name="Queue">Restrict matches to jobs in this queue.</param>
/// <param name="Type">Restrict matches to jobs with this registered type name.</param>
/// <param name="FromUtc">Include jobs finished at or after this UTC timestamp.</param>
/// <param name="ToUtc">Include jobs finished at or before this UTC timestamp.</param>
/// <param name="Limit">Maximum number of jobs to return or requeue.</param>
/// <param name="After">Exclusive keyset pagination cursor identifying the previous job.</param>
/// <param name="BatchId">Restrict matches to jobs belonging to this batch.</param>
public sealed record FailedJobFilter(
    string? Queue = null,
    string? Type = null,
    DateTimeOffset? FromUtc = null,
    DateTimeOffset? ToUtc = null,
    int Limit = 100,
    JobId? After = null,
    BatchId? BatchId = null);

/// <summary>Summary of a bulk requeue operation on failed jobs.</summary>
/// <param name="Requeued">Number of failed jobs moved back to pending.</param>
/// <param name="Skipped">Number of matching jobs skipped (for example, due to unique-key conflict or state change).</param>
public readonly record struct BulkRequeueResult(int Requeued, int Skipped);
