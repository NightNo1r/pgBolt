namespace PgBolt;

/// <summary>Job defaults from [Job], or from job_types when enqueuing by name.</summary>
public sealed record JobDescriptor(string Name, string Queue, int MaxAttempts, short Priority, int[]? RetryDelaysSeconds)
{
    /// <summary>
    /// Execution timeout in seconds from [Job]. Zero disables the timeout. The init-only property preserves the positional constructor.
    /// </summary>
    public int TimeoutSeconds { get; init; }

    /// <summary>Historical job name aliases from [JobAlias]. The init-only property preserves the positional constructor.</summary>
    public string[]? Aliases { get; init; }

    /// <summary>Compares descriptors by value, including TimeoutSeconds, Aliases, and the contents of RetryDelaysSeconds.</summary>
    public bool SameAs(JobDescriptor other) => Equals(other);

    /// <inheritdoc />
    public bool Equals(JobDescriptor? other)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }

        if (other is null)
        {
            return false;
        }

        return Name == other.Name
            && Queue == other.Queue
            && MaxAttempts == other.MaxAttempts
            && Priority == other.Priority
            && TimeoutSeconds == other.TimeoutSeconds
            && DelaysEqual(RetryDelaysSeconds, other.RetryDelaysSeconds)
            && AliasesEqual(Aliases, other.Aliases);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(Name);
        hash.Add(Queue);
        hash.Add(MaxAttempts);
        hash.Add(Priority);
        hash.Add(TimeoutSeconds);

        if (RetryDelaysSeconds is { } delays)
        {
            hash.Add(delays.Length);
            foreach (var delay in delays)
            {
                hash.Add(delay);
            }
        }
        else
        {
            hash.Add(-1);
        }

        if (Aliases is { } aliases)
        {
            hash.Add(aliases.Length);
            foreach (var alias in aliases)
            {
                hash.Add(alias, StringComparer.Ordinal);
            }
        }
        else
        {
            hash.Add(-1);
        }

        return hash.ToHashCode();
    }

    private static bool DelaysEqual(int[]? left, int[]? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null)
        {
            return false;
        }

        return left.AsSpan().SequenceEqual(right);
    }

    private static bool AliasesEqual(string[]? left, string[]? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null)
        {
            return false;
        }

        return left.AsSpan().SequenceEqual(right, StringComparer.Ordinal);
    }
}
