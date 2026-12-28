using System.Text.Json;

namespace PgBolt.Testing.Fakes;

/// <summary>Immutable snapshot of a job stored in <see cref="FakeJobClient"/>.</summary>
/// <param name="Id">Job identifier.</param>
/// <param name="Name">Registered job type name.</param>
/// <param name="Queue">Queue containing the job.</param>
/// <param name="Priority">Job priority.</param>
/// <param name="State">Current job state.</param>
/// <param name="Attempt">Current or last attempt number.</param>
/// <param name="MaxAttempts">Maximum number of attempts allowed.</param>
/// <param name="RetryDelays">Custom retry delay schedule, if configured.</param>
/// <param name="CreatedAt">UTC timestamp when the job was created.</param>
/// <param name="RunAt">Scheduled execution timestamp, or null when awaiting a parent.</param>
/// <param name="StartedAt">UTC timestamp when execution started, or null if not started.</param>
/// <param name="FinishedAt">UTC timestamp when the job reached a terminal state, or null if unfinished.</param>
/// <param name="UniqueKey">Raw deduplication key assigned to the job, if any.</param>
/// <param name="UniqueCooldown">Cooldown window after completion, if configured.</param>
/// <param name="CancellationRequested">Whether cancellation has been requested for the job.</param>
/// <param name="Args">Serialized JSON arguments payload.</param>
/// <param name="TypedArgs">Original strongly typed argument instance, if enqueued with a typed overload.</param>
/// <param name="Headers">Custom metadata headers attached to the job, if any.</param>
/// <param name="Events">Recorded lifecycle events for the job.</param>
/// <param name="RecurringJobId">Recurring schedule identifier, if created by a schedule.</param>
/// <param name="ScheduledAt">Cron occurrence timestamp, if created by a schedule.</param>
/// <param name="ParentId">Parent job identifier for job continuations.</param>
/// <param name="ParentBatchId">Parent batch identifier for batch continuations.</param>
/// <param name="BatchId">Containing batch identifier for batch members.</param>
/// <param name="Continuation">Continuation condition relative to the parent, if any.</param>
/// <param name="CancelReason">Optional cancellation reason recorded when cancelled.</param>
/// <param name="LastError">Last error message recorded on failure, if any.</param>
/// <param name="Progress">Last reported completion percentage from 0 through 100, if any.</param>
/// <param name="ProgressMessage">Optional message associated with the last progress report.</param>
/// <param name="UniqueScope">Scope used to evaluate <paramref name="UniqueKey"/> uniqueness.</param>
/// <param name="UniqueCooldownTrigger">Outcome that starts <paramref name="UniqueCooldown"/> suppression.</param>
public sealed record FakeJobRecord(
    JobId Id,
    string Name,
    string Queue,
    short Priority,
    JobState State,
    int Attempt,
    int MaxAttempts,
    IReadOnlyList<TimeSpan>? RetryDelays,
    DateTimeOffset CreatedAt,
    DateTimeOffset? RunAt,
    DateTimeOffset? StartedAt,
    DateTimeOffset? FinishedAt,
    string? UniqueKey,
    TimeSpan? UniqueCooldown,
    bool CancellationRequested,
    JsonElement Args,
    object? TypedArgs,
    IReadOnlyDictionary<string, string>? Headers,
    IReadOnlyList<JobEventInfo> Events,
    string? RecurringJobId = null,
    DateTimeOffset? ScheduledAt = null,
    JobId? ParentId = null,
    BatchId? ParentBatchId = null,
    BatchId? BatchId = null,
    ContinuationCondition? Continuation = null,
    string? CancelReason = null,
    string? LastError = null,
    int? Progress = null,
    string? ProgressMessage = null,
    UniqueKeyScope UniqueScope = UniqueKeyScope.Global,
    UniqueCooldownTrigger UniqueCooldownTrigger = UniqueCooldownTrigger.OnSucceeded)
{
    /// <summary>Converts this snapshot to a client-facing <see cref="JobInfo"/> record.</summary>
    /// <returns>The projected <see cref="JobInfo"/> view.</returns>
    public JobInfo ToJobInfo() =>
        new(
            Id,
            Name,
            Queue,
            Priority,
            State,
            Attempt,
            MaxAttempts,
            CreatedAt,
            RunAt,
            StartedAt,
            FinishedAt,
            ServerId: null,
            UniqueKey,
            CancellationRequested,
            Args,
            Events,
            RecurringJobId,
            ScheduledAt,
            ParentId,
            ParentBatchId,
            BatchId,
            Continuation,
            Headers,
            CancelReason,
            Progress,
            ProgressMessage);
}

/// <summary>Immutable snapshot of a batch stored in <see cref="FakeJobClient"/>.</summary>
/// <param name="Id">Batch identifier.</param>
/// <param name="State">Current batch state.</param>
/// <param name="Total">Number of direct member jobs and nested batches.</param>
/// <param name="Succeeded">Number of direct members counted as succeeded.</param>
/// <param name="Failed">Number of direct members counted as failed.</param>
/// <param name="Cancelled">Number of direct members counted as cancelled.</param>
/// <param name="OuterBatchId">Enclosing batch identifier for nested batches.</param>
/// <param name="ParentId">Parent job identifier for batch continuations.</param>
/// <param name="ParentBatchId">Parent batch identifier for batch continuations.</param>
/// <param name="Condition">Continuation condition relative to the parent, if any.</param>
/// <param name="CancellationRequested">Whether cancellation has been requested for this batch.</param>
/// <param name="CreatedAt">UTC timestamp when the batch was created.</param>
/// <param name="FinishedAt">UTC timestamp when the batch reached a terminal state, or null while unfinished.</param>
/// <param name="CancelReason">Optional cancellation reason recorded when cancelled.</param>
/// <param name="Timeout">Optional execution timeout configured for the batch.</param>
public sealed record FakeBatchRecord(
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
    DateTimeOffset? FinishedAt,
    string? CancelReason = null,
    TimeSpan? Timeout = null)
{
    /// <summary>Converts this snapshot to a client-facing <see cref="BatchInfo"/> record.</summary>
    /// <returns>The projected <see cref="BatchInfo"/> view.</returns>
    public BatchInfo ToBatchInfo() =>
        new(
            Id,
            State,
            Total,
            Succeeded,
            Failed,
            Cancelled,
            OuterBatchId,
            ParentId,
            ParentBatchId,
            Condition,
            CancellationRequested,
            CreatedAt,
            FinishedAt);
}
