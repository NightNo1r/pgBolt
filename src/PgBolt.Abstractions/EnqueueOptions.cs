using System.Data.Common;

namespace PgBolt;

/// <summary>Policy for handling a conflict on <see cref="EnqueueOptions.UniqueKey"/>.</summary>
public enum UniqueConflictPolicy
{
    /// <summary>Keep the existing job and return Created = false.</summary>
    Skip = 0,

    /// <summary>Replace the pending job with the new arguments and options.</summary>
    Replace = 1,
}

/// <summary>Scope within which <see cref="EnqueueOptions.UniqueKey"/> enforces uniqueness.</summary>
public enum UniqueKeyScope
{
    /// <summary>Unique across all queues and job types.</summary>
    Global = 0,

    /// <summary>Unique within the target queue.</summary>
    Queue = 1,

    /// <summary>Unique within the job type.</summary>
    JobType = 2,
}

/// <summary>Determines which completion outcome starts <see cref="EnqueueOptions.UniqueCooldown"/>.</summary>
public enum UniqueCooldownTrigger
{
    /// <summary>Starts cooldown only when the job succeeds.</summary>
    OnSucceeded = 0,

    /// <summary>Starts cooldown when the job reaches any terminal state.</summary>
    OnTerminal = 1,
}

/// <summary>Options controlling how a job is enqueued.</summary>
public sealed record EnqueueOptions
{
    /// <summary>Target queue name, or null to use the job descriptor default.</summary>
    public string? Queue { get; init; }

    /// <summary>Priority override, or null to use the job descriptor default.</summary>
    public short? Priority { get; init; }

    /// <summary>Earliest UTC time the job may run. Mutually exclusive with <see cref="Delay"/>.</summary>
    public DateTimeOffset? RunAt { get; init; }

    /// <summary>Delay measured from the database server's now(). Mutually exclusive with RunAt.</summary>
    public TimeSpan? Delay { get; init; }

    /// <summary>Deduplication key preventing concurrent active jobs with the same key within <see cref="UniqueScope"/>.</summary>
    public string? UniqueKey { get; init; }

    /// <summary>Maximum attempt count override, or null to use the job descriptor default.</summary>
    public int? MaxAttempts { get; init; }

    /// <summary>Custom retry backoff delays overriding the job descriptor default.</summary>
    public IReadOnlyList<TimeSpan>? RetryDelays { get; init; }

    /// <summary>Transaction to enqueue in. Requires an NpgsqlTransaction using READ COMMITTED isolation.</summary>
    public DbTransaction? Transaction { get; init; }

    /// <summary>Custom metadata headers attached to the job (for example, correlation ID or tenant ID).</summary>
    public IReadOnlyDictionary<string, string>? Headers { get; init; }

    /// <summary>Behavior when <see cref="UniqueKey"/> matches an active job.</summary>
    public UniqueConflictPolicy UniqueConflict { get; init; } = UniqueConflictPolicy.Skip;

    /// <summary>Window that suppresses re-enqueueing the same <see cref="UniqueKey"/> after completion.</summary>
    public TimeSpan? UniqueCooldown { get; init; }

    /// <summary>Scope used to evaluate <see cref="UniqueKey"/> uniqueness.</summary>
    public UniqueKeyScope UniqueScope { get; init; } = UniqueKeyScope.Global;

    /// <summary>Outcome that triggers <see cref="UniqueCooldown"/> suppression.</summary>
    public UniqueCooldownTrigger UniqueCooldownTrigger { get; init; } = UniqueCooldownTrigger.OnSucceeded;
}
