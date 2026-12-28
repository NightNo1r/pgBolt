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

public sealed record EnqueueOptions
{
    public string? Queue { get; init; }
    public short? Priority { get; init; }
    public DateTimeOffset? RunAt { get; init; }
    /// <summary>Delay measured from the database server's now(). Mutually exclusive with RunAt.</summary>
    public TimeSpan? Delay { get; init; }
    public string? UniqueKey { get; init; }
    public int? MaxAttempts { get; init; }
    public IReadOnlyList<TimeSpan>? RetryDelays { get; init; }
    /// <summary>Transaction to enqueue in. Requires an NpgsqlTransaction using READ COMMITTED isolation.</summary>
    public DbTransaction? Transaction { get; init; }

    /// <summary>Custom metadata headers attached to the job (for example, correlation ID or tenant ID).</summary>
    public IReadOnlyDictionary<string, string>? Headers { get; init; }

    /// <summary>Behavior when <see cref="UniqueKey"/> matches an active job.</summary>
    public UniqueConflictPolicy UniqueConflict { get; init; } = UniqueConflictPolicy.Skip;

    /// <summary>Window that suppresses re-enqueueing the same <see cref="UniqueKey"/> after completion.</summary>
    public TimeSpan? UniqueCooldown { get; init; }
}
