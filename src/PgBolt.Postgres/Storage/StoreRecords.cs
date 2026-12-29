using System.Text;

namespace PgBolt.Postgres.Storage;

/// <summary>Batch of jobs of one type (§5.1), with per-row arrays and shared scalar values.</summary>
/// <param name="Type">Registered job type name.</param>
/// <param name="Queue">Target queue name.</param>
/// <param name="Priority">Job priority.</param>
/// <param name="MaxAttempts">Maximum allowed execution attempts.</param>
/// <param name="RetryDelaysSeconds">Optional retry backoff schedule in seconds.</param>
/// <param name="TraceParent">Optional W3C <c>traceparent</c> header value.</param>
/// <param name="Delay">Relative delay from database <c>now()</c> when <paramref name="RunAtUtc"/> entries are null.</param>
/// <param name="Ids">Client-generated job IDs.</param>
/// <param name="ArgsJson">Serialized JSON argument strings per row.</param>
/// <param name="RunAtUtc">Per-row UTC run timestamps, or null to use <paramref name="Delay"/>.</param>
/// <param name="UniqueKeys">Optional per-row deduplication keys.</param>
public sealed record EnqueueBatch(
    string Type,
    string Queue,
    short Priority,
    int MaxAttempts,
    int[]? RetryDelaysSeconds,
    string? TraceParent,
    TimeSpan Delay,
    Guid[] Ids,
    string[] ArgsJson,
    DateTime?[] RunAtUtc,
    string?[] UniqueKeys)
{
    /// <summary>Scheduled occurrence time per row, supplied with RecurringIds (Part 4). Null uses the database's now().</summary>
    public DateTime?[]? ScheduledAtUtc { get; init; }

    /// <summary>
    /// Schedule IDs per row (Part 4). Null selects ordinary client enqueue SQL. Otherwise ticks and Trigger use the internal enqueue variant with
    /// recurring_id and scheduled_at (§8).
    /// </summary>
    public string[]? RecurringIds { get; init; }

    // Поля графа (часть 5) задаёт только планировщик workflow (internal init): Awaiting-строка без подписки, notify и учёта
    // total нарушила бы инварианты §4.

    /// <summary>
    /// Parent job or batch per row (Part 5 §6.1, step 2). Code 5 refers to the member's own batch. Supply with the other graph arrays.
    /// </summary>
    public Guid?[]? ParentIds { get; internal init; }

    /// <summary>Per-row jobs.continuation = queue.await_condition, codes 1–5 (Part 5). Non-NULL rows start Awaiting.</summary>
    public short?[]? Continuations { get; internal init; }

    /// <summary>Per-row queue.notify = jobs.notify, true for batch members and jobs with children in the graph (Part 5).</summary>
    public bool[]? Notify { get; internal init; }

    /// <summary>Containing batch per member row in both queue and jobs (Part 5).</summary>
    public Guid?[]? BatchIds { get; internal init; }

    /// <summary>Optional W3C <c>tracestate</c> header propagated to all rows in the batch.</summary>
    public string? TraceState { get; init; }

    /// <summary>Optional serialized W3C baggage propagated to all rows in the batch.</summary>
    public string? Baggage { get; init; }

    /// <summary>Optional per-row JSON-serialized metadata headers.</summary>
    public string?[]? HeadersJson { get; init; }

    /// <summary>Optional deduplication cooldown window applied to rows with a unique key.</summary>
    public TimeSpan? UniqueCooldown { get; init; }

    /// <summary>Completion outcome that starts <see cref="UniqueCooldown"/> suppression.</summary>
    public UniqueCooldownTrigger UniqueCooldownTrigger { get; init; }

    /// <summary>Optional relative deadline applied to root workflow jobs on job-only workflows.</summary>
    internal TimeSpan? DeadlineTimeout { get; init; }

    /// <summary>Direct UTF-8 serialized job arguments (skips UTF-16 string allocation when provided).</summary>
    internal byte[][]? ArgsUtf8 { get; init; }

    /// <summary>Direct UTF-8 serialized headers per row (skips UTF-16 string allocation when provided).</summary>
    internal byte[]?[]? HeadersUtf8 { get; init; }

    internal void Validate()
    {
        if (Ids.Length == 0)
            throw new ArgumentException("Batch is empty.");
        if ((ArgsUtf8 is not null ? ArgsUtf8.Length : ArgsJson.Length) != Ids.Length
            || RunAtUtc.Length != Ids.Length || UniqueKeys.Length != Ids.Length)
            throw new ArgumentException("Batch arrays must have equal length.");
        if (HeadersJson is { } h && h.Length != Ids.Length)
            throw new ArgumentException("Batch arrays must have equal length.");
        if (HeadersUtf8 is { } hu && hu.Length != Ids.Length)
            throw new ArgumentException("Batch arrays must have equal length.");
        if (UniqueCooldown is { } cd && cd < TimeSpan.Zero)
            throw new ArgumentException("UniqueCooldown must be non-negative.");
        if (Delay < TimeSpan.Zero)
            throw new ArgumentException("Delay must be non-negative.");
        if (MaxAttempts < 1)
            throw new ArgumentException("MaxAttempts must be >= 1.");
        foreach (var runAt in RunAtUtc)
            if (runAt is { Kind: not DateTimeKind.Utc })
                throw new ArgumentException("RunAtUtc values must have DateTimeKind.Utc.");
        if (ScheduledAtUtc is { } scheduled && scheduled.Length != Ids.Length || RecurringIds is { } recurring && recurring.Length != Ids.Length)
            throw new ArgumentException("Batch arrays must have equal length.");
        if (ScheduledAtUtc is not null && RecurringIds is null)
            throw new ArgumentException("ScheduledAtUtc requires RecurringIds.");
        if (RecurringIds is not null)
            foreach (var id in RecurringIds)
                if (string.IsNullOrEmpty(id))
                    throw new ArgumentException("RecurringIds values must be non-empty.");
        if (ScheduledAtUtc is not null)
            foreach (var at in ScheduledAtUtc)
                if (at is { Kind: not DateTimeKind.Utc })
                    throw new ArgumentException("ScheduledAtUtc values must have DateTimeKind.Utc.");
        if (ParentIds is not null || Continuations is not null || Notify is not null || BatchIds is not null)
        {
            if (ParentIds is null || Continuations is null || Notify is null || BatchIds is null)
                throw new ArgumentException("Workflow arrays (ParentIds, Continuations, Notify, BatchIds) must be set together.");
            if (ParentIds.Length != Ids.Length || Continuations.Length != Ids.Length || Notify.Length != Ids.Length
                || BatchIds.Length != Ids.Length)
                throw new ArgumentException("Batch arrays must have equal length.");
            if (RecurringIds is not null)
                throw new ArgumentException("Workflow and recurring columns are mutually exclusive.");
        }
    }
}

/// <summary>Per-row result from an enqueue statement.</summary>
/// <param name="Id">Created or existing conflicting job identifier, or null if unavailable.</param>
/// <param name="Created">True when the row was created or already existed by client-supplied ID.</param>
public readonly record struct EnqueueRowResult(Guid? Id, bool Created);

/// <summary>A job leased from PostgreSQL for execution by a worker.</summary>
public sealed record LeasedJob
{
    private volatile string? _argsJson;
    private volatile byte[]? _argsUtf8;

    /// <summary>Initializes a leased job instance with JSON string arguments.</summary>
    /// <param name="Id">Job identifier.</param>
    /// <param name="LeaseId">Fencing lease identifier.</param>
    /// <param name="Type">Registered job type name.</param>
    /// <param name="ArgsJson">Serialized JSON arguments string.</param>
    /// <param name="Attempt">Current attempt number.</param>
    /// <param name="MaxAttempts">Maximum allowed execution attempts.</param>
    /// <param name="RetryDelaysSeconds">Optional retry backoff schedule in seconds.</param>
    /// <param name="ParentId">Optional parent node identifier for continuations.</param>
    /// <param name="BatchId">Optional containing batch identifier.</param>
    /// <param name="TraceParent">Optional W3C <c>traceparent</c> value.</param>
    /// <param name="RecurringId">Optional recurring schedule identifier.</param>
    /// <param name="ScheduledAtUtc">Optional recurring occurrence UTC timestamp.</param>
    /// <param name="Continuation">Optional continuation condition code.</param>
    /// <param name="WaitSeconds">Queue wait time in seconds measured at dequeue.</param>
    /// <param name="HasCooldown">True when the job has a <c>unique_cooldown</c> configured.</param>
    /// <param name="CheckpointUtf8">Optional UTF-8 JSON checkpoint bytes persisted by an earlier attempt.</param>
    public LeasedJob(
        Guid Id,
        Guid LeaseId,
        string Type,
        string ArgsJson,
        int Attempt,
        int MaxAttempts,
        int[]? RetryDelaysSeconds,
        Guid? ParentId,
        Guid? BatchId,
        string? TraceParent,
        string? RecurringId = null,
        DateTime? ScheduledAtUtc = null,
        short? Continuation = null,
        double WaitSeconds = 0,
        bool HasCooldown = false,
        ReadOnlyMemory<byte> CheckpointUtf8 = default)
    {
        this.Id = Id;
        this.LeaseId = LeaseId;
        this.Type = Type;
        _argsJson = ArgsJson;
        this.Attempt = Attempt;
        this.MaxAttempts = MaxAttempts;
        this.RetryDelaysSeconds = RetryDelaysSeconds;
        this.ParentId = ParentId;
        this.BatchId = BatchId;
        this.TraceParent = TraceParent;
        this.RecurringId = RecurringId;
        this.ScheduledAtUtc = ScheduledAtUtc;
        this.Continuation = Continuation;
        this.WaitSeconds = WaitSeconds;
        this.HasCooldown = HasCooldown;
        this.CheckpointUtf8 = CheckpointUtf8;
    }

    internal LeasedJob(
        Guid id,
        Guid leaseId,
        string type,
        byte[] argsUtf8,
        int attempt,
        int maxAttempts,
        int[]? retryDelaysSeconds,
        Guid? parentId,
        Guid? batchId,
        string? traceParent,
        string? recurringId = null,
        DateTime? scheduledAtUtc = null,
        short? continuation = null,
        double waitSeconds = 0,
        bool hasCooldown = false,
        ReadOnlyMemory<byte> checkpointUtf8 = default)
    {
        Id = id;
        LeaseId = leaseId;
        Type = type;
        _argsUtf8 = argsUtf8;
        Attempt = attempt;
        MaxAttempts = maxAttempts;
        RetryDelaysSeconds = retryDelaysSeconds;
        ParentId = parentId;
        BatchId = batchId;
        TraceParent = traceParent;
        RecurringId = recurringId;
        ScheduledAtUtc = scheduledAtUtc;
        Continuation = continuation;
        WaitSeconds = waitSeconds;
        HasCooldown = hasCooldown;
        CheckpointUtf8 = checkpointUtf8;
    }

    /// <summary>Job identifier.</summary>
    public Guid Id { get; init; }

    /// <summary>Fencing lease identifier.</summary>
    public Guid LeaseId { get; init; }

    /// <summary>Registered job type name.</summary>
    public string Type { get; init; }

    /// <summary>Serialized JSON arguments string (lazily decoded from UTF-8 bytes when leased from PostgreSQL).</summary>
    public string ArgsJson
    {
        get
        {
            var json = _argsJson;
            if (json is not null)
            {
                return json;
            }

            var bytes = _argsUtf8;
            json = bytes is null ? string.Empty : Encoding.UTF8.GetString(bytes);
            _argsJson = json;
            return json;
        }
        init
        {
            _argsJson = value;
            _argsUtf8 = null;
        }
    }

    /// <summary>Raw UTF-8 JSON bytes from Postgres jsonb (no UTF-16 decode when leased from DB).</summary>
    public ReadOnlyMemory<byte> ArgsUtf8
    {
        get
        {
            var bytes = _argsUtf8;
            if (bytes is not null)
            {
                return bytes;
            }

            var json = _argsJson;
            bytes = json is null ? [] : Encoding.UTF8.GetBytes(json);
            _argsUtf8 = bytes;
            return bytes;
        }
    }

    /// <summary>Current attempt number.</summary>
    public int Attempt { get; init; }

    /// <summary>Maximum allowed execution attempts.</summary>
    public int MaxAttempts { get; init; }

    /// <summary>Optional retry backoff schedule in seconds.</summary>
    public int[]? RetryDelaysSeconds { get; init; }

    /// <summary>Optional parent node identifier for continuations.</summary>
    public Guid? ParentId { get; init; }

    /// <summary>Optional containing batch identifier.</summary>
    public Guid? BatchId { get; init; }

    /// <summary>Optional W3C <c>traceparent</c> value.</summary>
    public string? TraceParent { get; init; }

    /// <summary>Optional recurring schedule identifier.</summary>
    public string? RecurringId { get; init; }

    /// <summary>Optional recurring occurrence UTC timestamp.</summary>
    public DateTime? ScheduledAtUtc { get; init; }

    /// <summary>Optional continuation condition code.</summary>
    public short? Continuation { get; init; }

    /// <summary>Queue wait time in seconds measured at dequeue.</summary>
    public double WaitSeconds { get; init; }

    /// <summary>Optional W3C <c>tracestate</c> value.</summary>
    public string? TraceState { get; init; }

    /// <summary>Optional serialized W3C baggage.</summary>
    public string? Baggage { get; init; }

    /// <summary>Optional custom metadata headers attached at enqueue time.</summary>
    public IReadOnlyDictionary<string, string>? Headers { get; init; }

    /// <summary>Optional cancellation reason already recorded on the queue row.</summary>
    public string? CancelReason { get; init; }

    /// <summary>True when the job has a <c>unique_cooldown</c> configured.</summary>
    public bool HasCooldown { get; init; }

    /// <summary>Optional UTF-8 JSON checkpoint bytes persisted by an earlier attempt.</summary>
    public ReadOnlyMemory<byte> CheckpointUtf8 { get; init; }

    /// <summary>Value-based equality comparing payload content and lease metadata.</summary>
    /// <param name="other">Other leased job to compare against.</param>
    /// <returns><see langword="true"/> if equal; otherwise <see langword="false"/>.</returns>
    public bool Equals(LeasedJob? other)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }

        if (other is null)
        {
            return false;
        }

        var jsonA = _argsJson;
        var jsonB = other._argsJson;
        var bytesA = _argsUtf8;
        var bytesB = other._argsUtf8;
        var argsEqual = jsonA is not null && jsonB is not null
            ? string.Equals(jsonA, jsonB, StringComparison.Ordinal)
            : bytesA is not null && bytesB is not null
                ? bytesA.AsSpan().SequenceEqual(bytesB)
                : string.Equals(ArgsJson, other.ArgsJson, StringComparison.Ordinal);

        return argsEqual
               && Id == other.Id
               && LeaseId == other.LeaseId
               && string.Equals(Type, other.Type, StringComparison.Ordinal)
               && Attempt == other.Attempt
               && MaxAttempts == other.MaxAttempts
               && EqualityComparer<int[]?>.Default.Equals(RetryDelaysSeconds, other.RetryDelaysSeconds)
               && ParentId == other.ParentId
               && BatchId == other.BatchId
               && string.Equals(TraceParent, other.TraceParent, StringComparison.Ordinal)
               && string.Equals(RecurringId, other.RecurringId, StringComparison.Ordinal)
               && ScheduledAtUtc == other.ScheduledAtUtc
               && Continuation == other.Continuation
               && WaitSeconds.Equals(other.WaitSeconds);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(Id);
        hash.Add(LeaseId);
        hash.Add(Type, StringComparer.Ordinal);
        hash.Add(ArgsJson, StringComparer.Ordinal);
        hash.Add(Attempt);
        hash.Add(MaxAttempts);
        hash.Add(RetryDelaysSeconds);
        hash.Add(ParentId);
        hash.Add(BatchId);
        hash.Add(TraceParent, StringComparer.Ordinal);
        hash.Add(RecurringId, StringComparer.Ordinal);
        hash.Add(ScheduledAtUtc);
        hash.Add(Continuation);
        hash.Add(WaitSeconds);
        return hash.ToHashCode();
    }
}

/// <summary>Dequeue result for a queue with a cluster-wide limit. LimitReached means no capacity remains after dequeue.</summary>
/// <param name="Jobs">Jobs leased in this dequeue call.</param>
/// <param name="LimitReached">True when no cluster concurrency or rate capacity remains.</param>
public sealed record LimitedDequeueResult(IReadOnlyList<LeasedJob> Jobs, bool LimitReached);

/// <summary>Fencing reference identifying a leased job.</summary>
/// <param name="JobId">Job identifier.</param>
/// <param name="LeaseId">Lease fencing token.</param>
/// <param name="HasCooldown">True when acknowledging the job must upsert a cooldown entry.</param>
public readonly record struct LeaseRef(Guid JobId, Guid LeaseId, bool HasCooldown = false);

/// <summary>Per-lease status returned by a heartbeat.</summary>
/// <param name="JobId">Job identifier.</param>
/// <param name="LeaseId">Lease fencing token.</param>
/// <param name="CancelRequested">True if cancellation has been requested for the job.</param>
/// <param name="CancelReason">Optional cancellation reason.</param>
public readonly record struct HeartbeatLease(Guid JobId, Guid LeaseId, bool CancelRequested, string? CancelReason = null);

/// <summary>Heartbeat response (Part 2 §9.2) indicating whether the server row was updated and which listed leases remain live.</summary>
/// <param name="ServerPresent">False if the server row was cleaned up and must be re-registered.</param>
/// <param name="Leases">Leases that were renewed successfully.</param>
public sealed record HeartbeatResult(bool ServerPresent, IReadOnlyList<HeartbeatLease> Leases);

/// <summary>Outcome of failing or retrying a leased job.</summary>
public enum FailOutcome
{
    /// <summary>The lease was already lost or expired.</summary>
    LeaseLost,

    /// <summary>The job was scheduled for another attempt.</summary>
    Retried,

    /// <summary>The job was finalized as cancelled.</summary>
    Cancelled,

    /// <summary>The job reached final failure.</summary>
    Failed,
}

/// <summary>Release outcome (Part 3 §7.1): returned without consuming an attempt, finalized as cancelled, or lease lost.</summary>
public enum ReleaseOutcome
{
    /// <summary>The lease was already lost or expired.</summary>
    LeaseLost,

    /// <summary>The job was returned to the queue without consuming an attempt.</summary>
    Released,

    /// <summary>The job was finalized as cancelled.</summary>
    Cancelled,
}

/// <summary>Summary of a promoter sweep moving scheduled jobs to ready.</summary>
/// <param name="Promoted">Number of jobs made ready.</param>
/// <param name="Queues">Distinct queues that received ready jobs.</param>
public sealed record PromoteResult(int Promoted, IReadOnlyCollection<string> Queues);

/// <summary>Persisted metadata record for a registered job type.</summary>
/// <param name="Name">Registered job type name.</param>
/// <param name="ArgsSchemaJson">JSON Schema describing the argument payload.</param>
/// <param name="DefaultQueue">Default queue name.</param>
/// <param name="DefaultMaxAttempts">Default maximum attempts.</param>
/// <param name="DefaultPriority">Default priority.</param>
/// <param name="DefaultRetryDelaysSeconds">Optional default retry backoff delays in seconds.</param>
public sealed record JobTypeRecord(
    string Name,
    string ArgsSchemaJson,
    string DefaultQueue,
    int DefaultMaxAttempts,
    short DefaultPriority,
    int[]? DefaultRetryDelaysSeconds);

/// <summary>One row of outcome counters to flush (Part 6 §4.1). The bucket is the start of a UTC minute.</summary>
internal readonly record struct OutcomeStatsRow(DateTime BucketUtc, Guid ServerId, string Queue, int Succeeded, int Failed, int Retried);
