using Microsoft.Extensions.Logging;

namespace PgBolt;

public sealed class JobContext(JobId jobId, string jobName, int attempt, int maxAttempts, JobId? parentId, BatchId? batchId, ILogger logger,
    DateTimeOffset? scheduledAt = null, string? recurringJobId = null, BatchId? parentBatchId = null,
    string? queue = null, IReadOnlyDictionary<string, string>? headers = null)
{
    private readonly OptionalMetadata? _optional =
        parentId is not null || batchId is not null || parentBatchId is not null
        || scheduledAt is not null || recurringJobId is not null
        || queue is not null || headers is not null
            ? new OptionalMetadata(parentId, batchId, parentBatchId, scheduledAt, recurringJobId, queue, headers)
            : null;

    public JobId JobId { get; } = jobId;
    public string JobName { get; } = jobName;
    public int Attempt { get; } = attempt;
    public int MaxAttempts { get; } = maxAttempts;

    /// <summary>Parent job of a continuation (Part 5 §5.3). Null for root jobs, continuations of a batch, and members of a batch
    /// continuation.</summary>
    public JobId? ParentId => _optional?.ParentId;

    /// <summary>Batch containing this job (Part 5).</summary>
    public BatchId? BatchId => _optional?.BatchId;

    public ILogger Logger { get; } = logger;

    /// <summary>Cron occurrence for which this job was enqueued (Part 4). Null for jobs created outside a recurring schedule.</summary>
    public DateTimeOffset? ScheduledAt => _optional?.ScheduledAt;

    /// <summary>Recurring schedule ID (Part 4). Null for jobs created outside a recurring schedule.</summary>
    public string? RecurringJobId => _optional?.RecurringJobId;

    /// <summary>Parent batch of a continuation (Part 5 §5.3). Null for members of a batch continuation, whose containing batch is BatchId.</summary>
    public BatchId? ParentBatchId => _optional?.ParentBatchId;

    /// <summary>Queue from which the job was claimed. Null when not provided by the caller.</summary>
    public string? Queue => _optional?.Queue;

    /// <summary>Custom metadata headers attached when the job was enqueued. Null when none were provided.</summary>
    public IReadOnlyDictionary<string, string>? Headers => _optional?.Headers;

    private sealed class OptionalMetadata(
        JobId? parentId,
        BatchId? batchId,
        BatchId? parentBatchId,
        DateTimeOffset? scheduledAt,
        string? recurringJobId,
        string? queue,
        IReadOnlyDictionary<string, string>? headers)
    {
        public JobId? ParentId { get; } = parentId;
        public BatchId? BatchId { get; } = batchId;
        public BatchId? ParentBatchId { get; } = parentBatchId;
        public DateTimeOffset? ScheduledAt { get; } = scheduledAt;
        public string? RecurringJobId { get; } = recurringJobId;
        public string? Queue { get; } = queue;
        public IReadOnlyDictionary<string, string>? Headers { get; } = headers;
    }
}
