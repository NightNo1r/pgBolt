namespace PgBolt;

/// <summary>Outcome of requesting cancellation for a batch.</summary>
public enum BatchCancelResult
{
    /// <summary>No batch with the requested identifier exists.</summary>
    NotFound,

    /// <summary>The batch had already reached a terminal state.</summary>
    AlreadyFinished,

    /// <summary>Cancellation was requested for the batch and its members.</summary>
    CancellationRequested,
}

/// <summary>Batch state (Part 5 §2.4). Values match batches.state.</summary>
public enum BatchState
{
    /// <summary>The batch is open for execution and has unfinished members.</summary>
    Active = 0,

    /// <summary>The batch is waiting for its parent job or batch to complete.</summary>
    Awaiting = 1,

    /// <summary>All members completed successfully.</summary>
    Succeeded = 2,

    /// <summary>At least one member failed and the batch is not cancelled.</summary>
    Failed = 3,

    /// <summary>The batch was cancelled.</summary>
    Cancelled = 4,

    /// <summary>The open batch is accepting members and has not yet been sealed.</summary>
    Building = 5,
}

/// <param name="Id">Batch identifier.</param>
/// <param name="State">Current batch state.</param>
/// <param name="Total">Number of direct member jobs and nested batches.</param>
/// <param name="Succeeded">
/// Number of direct members counted as succeeded. All outcome counters are nonnegative. They can temporarily undercount after a member
/// is requeued and before its previous signal is processed (§6.6).
/// </param>
/// <param name="Failed">Number of direct members counted as failed.</param>
/// <param name="Cancelled">Number of direct members counted as cancelled.</param>
/// <param name="OuterBatchId">Enclosing batch (batches.parent_batch_id).</param>
/// <param name="ParentId">Parent job of a batch continuation.</param>
/// <param name="ParentBatchId">Parent batch of a batch continuation.</param>
/// <param name="Condition">Condition on the parent outcome for a batch continuation.</param>
/// <param name="CancellationRequested">Whether cancellation has been requested for this batch.</param>
/// <param name="CreatedAt">Time the batch was created.</param>
/// <param name="FinishedAt">Time the batch reached a terminal state, or null while unfinished.</param>
public sealed record BatchInfo(
    BatchId Id,
    BatchState State,
    int Total,
    int Succeeded,
    int Failed,
    int Cancelled,
    BatchId? OuterBatchId,
    JobId? ParentId,
    BatchId? ParentBatchId,
    ContinuationCondition? Condition,
    bool CancellationRequested,
    DateTimeOffset CreatedAt,
    DateTimeOffset? FinishedAt);
