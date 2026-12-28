using Microsoft.Extensions.Logging;

namespace PgBolt;

/// <summary>Execution metadata and runtime callbacks passed to <see cref="IJob{TArgs}.ExecuteAsync"/>.</summary>
/// <param name="jobId">Identifier of the executing job.</param>
/// <param name="jobName">Registered name of the job type.</param>
/// <param name="attempt">One-based index of the current attempt.</param>
/// <param name="maxAttempts">Maximum number of attempts allowed for this job.</param>
/// <param name="parentId">Parent job of a continuation, if any.</param>
/// <param name="batchId">Batch containing this job, if any.</param>
/// <param name="logger">Logger scoped to the job execution.</param>
/// <param name="scheduledAt">Cron occurrence timestamp for recurring jobs, or null otherwise.</param>
/// <param name="recurringJobId">Recurring schedule identifier, or null otherwise.</param>
/// <param name="parentBatchId">Parent batch of a continuation, if any.</param>
/// <param name="queue">Queue from which the job was claimed, or null when omitted.</param>
/// <param name="headers">Custom metadata headers attached when the job was enqueued, or null when none were provided.</param>
/// <param name="checkpointUtf8">Durable checkpoint bytes saved by a previous attempt, if any.</param>
/// <param name="hooks">Optional runtime hooks for progress, checkpointing, and heartbeat signals.</param>
public sealed class JobContext(JobId jobId, string jobName, int attempt, int maxAttempts, JobId? parentId, BatchId? batchId, ILogger logger,
    DateTimeOffset? scheduledAt = null, string? recurringJobId = null, BatchId? parentBatchId = null,
    string? queue = null, IReadOnlyDictionary<string, string>? headers = null,
    ReadOnlyMemory<byte> checkpointUtf8 = default, IJobExecutionHooks? hooks = null)
{
    private const int MinProgressPercent = 0;
    private const int MaxProgressPercent = 100;

    private readonly IJobExecutionHooks? _hooks = hooks;

    private readonly OptionalMetadata? _optional =
        parentId is not null || batchId is not null || parentBatchId is not null
        || scheduledAt is not null || recurringJobId is not null || headers is not null
        || !checkpointUtf8.IsEmpty
            ? new OptionalMetadata(parentId, batchId, parentBatchId, scheduledAt, recurringJobId, headers, checkpointUtf8)
            : null;

    /// <summary>Identifier of the executing job.</summary>
    public JobId JobId { get; } = jobId;

    /// <summary>Registered name of the job type.</summary>
    public string JobName { get; } = jobName;

    /// <summary>One-based index of the current attempt.</summary>
    public int Attempt { get; } = attempt;

    /// <summary>Maximum number of attempts allowed for this job.</summary>
    public int MaxAttempts { get; } = maxAttempts;

    /// <summary>Parent job of a continuation (Part 5 §5.3). Null for root jobs, continuations of a batch, and members of a batch
    /// continuation.</summary>
    public JobId? ParentId => _optional?.ParentId;

    /// <summary>Batch containing this job (Part 5).</summary>
    public BatchId? BatchId => _optional?.BatchId;

    /// <summary>Logger scoped to the job execution.</summary>
    public ILogger Logger { get; } = logger;

    /// <summary>Cron occurrence for which this job was enqueued (Part 4). Null for jobs created outside a recurring schedule.</summary>
    public DateTimeOffset? ScheduledAt => _optional?.ScheduledAt;

    /// <summary>Recurring schedule ID (Part 4). Null for jobs created outside a recurring schedule.</summary>
    public string? RecurringJobId => _optional?.RecurringJobId;

    /// <summary>Parent batch of a continuation (Part 5 §5.3). Null for members of a batch continuation, whose containing batch is BatchId.</summary>
    public BatchId? ParentBatchId => _optional?.ParentBatchId;

    /// <summary>Queue from which the job was claimed. Null when not provided by the caller.</summary>
    public string? Queue { get; } = queue;

    /// <summary>Custom metadata headers attached when the job was enqueued. Null when none were provided.</summary>
    public IReadOnlyDictionary<string, string>? Headers => _optional?.Headers;

    /// <summary>Last durable checkpoint persisted for this job, or empty when none exists.</summary>
    public ReadOnlyMemory<byte> CheckpointUtf8 => _optional?.CheckpointUtf8 ?? default;

    /// <summary>Reports execution progress between 0 and 100 percent.</summary>
    /// <param name="percent">Completion percentage in the inclusive range 0 through 100.</param>
    /// <param name="message">Optional status message describing the current step.</param>
    /// <param name="ct">Token for cancelling the report operation.</param>
    /// <returns>A completed task when no hooks are attached, or the hook task otherwise.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="percent"/> is less than 0 or greater than 100.</exception>
    public ValueTask ReportProgressAsync(int percent, string? message = null, CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(percent, MinProgressPercent);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(percent, MaxProgressPercent);

        return _hooks is null
            ? ValueTask.CompletedTask
            : _hooks.ReportProgressAsync(percent, message, ct);
    }

    /// <summary>Persists a durable checkpoint for this job.</summary>
    /// <param name="checkpointUtf8">UTF-8 encoded checkpoint state.</param>
    /// <param name="ct">Token for cancelling the save operation.</param>
    /// <returns>A completed task when no hooks are attached, or the hook task otherwise.</returns>
    public ValueTask SaveCheckpointAsync(ReadOnlyMemory<byte> checkpointUtf8, CancellationToken ct = default) =>
        _hooks is null
            ? ValueTask.CompletedTask
            : _hooks.SaveCheckpointAsync(checkpointUtf8, ct);

    /// <summary>Signals liveness to the runtime lease/progress tracker when hooks are attached.</summary>
    public void Heartbeat() => _hooks?.PulseHeartbeat();

    private sealed class OptionalMetadata(
        JobId? parentId,
        BatchId? batchId,
        BatchId? parentBatchId,
        DateTimeOffset? scheduledAt,
        string? recurringJobId,
        IReadOnlyDictionary<string, string>? headers,
        ReadOnlyMemory<byte> checkpointUtf8)
    {
        public JobId? ParentId { get; } = parentId;
        public BatchId? BatchId { get; } = batchId;
        public BatchId? ParentBatchId { get; } = parentBatchId;
        public DateTimeOffset? ScheduledAt { get; } = scheduledAt;
        public string? RecurringJobId { get; } = recurringJobId;
        public IReadOnlyDictionary<string, string>? Headers { get; } = headers;
        public ReadOnlyMemory<byte> CheckpointUtf8 { get; } = checkpointUtf8;
    }
}
