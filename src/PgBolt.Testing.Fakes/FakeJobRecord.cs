using System.Text.Json;

namespace PgBolt.Testing.Fakes;

/// <summary>Immutable snapshot of a job stored in <see cref="FakeJobClient"/>.</summary>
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
    string? LastError = null)
{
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
            CancelReason);
}

/// <summary>Immutable snapshot of a batch stored in <see cref="FakeJobClient"/>.</summary>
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
