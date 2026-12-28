namespace PgBolt;

public readonly record struct EnqueueResult(JobId? Id, bool Created);

public enum CancelResult { NotFound, AlreadyFinished, Cancelled, CancellationRequested }

public enum RequeueResult { NotFound, NotTerminal, Conflict, Requeued }

/// <summary>Filter for listing and bulk-requeuing failed jobs.</summary>
public sealed record FailedJobFilter(
    string? Queue = null,
    string? Type = null,
    DateTimeOffset? FromUtc = null,
    DateTimeOffset? ToUtc = null,
    int Limit = 100,
    JobId? After = null);

/// <summary>Summary of a bulk requeue operation on failed jobs.</summary>
public readonly record struct BulkRequeueResult(int Requeued, int Skipped);
