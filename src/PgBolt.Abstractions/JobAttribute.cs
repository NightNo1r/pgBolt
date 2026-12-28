namespace PgBolt;

/// <summary>Declares a type as a PgBolt job argument contract and configures its default execution metadata.</summary>
/// <param name="name">Unique registered job type name (lowercase ASCII letters, digits, dots, underscores, hyphens; length 1–128).</param>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct, Inherited = false)]
public sealed class JobAttribute(string name) : Attribute
{
    /// <summary>Unique registered job type name.</summary>
    public string Name { get; } = name;

    /// <summary>Default queue name for jobs of this type.</summary>
    public string Queue { get; init; } = "default";

    /// <summary>Default maximum number of execution attempts.</summary>
    public int MaxAttempts { get; init; } = 10;

    /// <summary>Default scheduling priority.</summary>
    public short Priority { get; init; }

    /// <summary>Optional default retry backoff delays in seconds.</summary>
    public int[]? RetryDelaysSeconds { get; init; }

    /// <summary>
    /// Timeout for one execution, in seconds. The default, 0, disables the timeout. The executing server reads its local registry. The timeout is
    /// omitted from job_types. Negative values cause generator error BOLT007. Values above 4294967 seconds produce warning BOLT008 and are capped by
    /// the server at the .NET timer limit (2³² − 2 ms, about 49.7 days).
    /// </summary>
    public int TimeoutSeconds { get; init; }
}

/// <summary>Historical job name alias for safe renaming during rolling deployments.</summary>
/// <param name="name">Previous registered job name accepted during migration.</param>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct, AllowMultiple = true, Inherited = false)]
public sealed class JobAliasAttribute(string name) : Attribute
{
    /// <summary>Previous registered job name alias.</summary>
    public string Name { get; } = name;
}
