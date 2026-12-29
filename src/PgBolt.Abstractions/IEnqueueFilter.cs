namespace PgBolt;

/// <summary>Context passed to <see cref="IEnqueueFilter"/> before a job is written to the database.</summary>
/// <param name="jobName">Registered job type name.</param>
/// <param name="queue">Initial target queue name.</param>
/// <param name="priority">Initial job priority.</param>
/// <param name="runAt">Initial scheduled execution timestamp, if any.</param>
/// <param name="delay">Initial delay from database server time, if any.</param>
/// <param name="uniqueKey">Initial deduplication key, if any.</param>
/// <param name="maxAttempts">Initial maximum attempt count.</param>
/// <param name="retryDelays">Initial custom retry delay schedule, if any.</param>
/// <param name="headers">Optional initial metadata headers copied into a mutable dictionary on first write.</param>
/// <param name="cancellationToken">Token for cancelling the enqueue operation.</param>
public sealed class JobEnqueuingContext(
    string jobName,
    string queue,
    short priority,
    DateTimeOffset? runAt,
    TimeSpan? delay,
    string? uniqueKey,
    int maxAttempts,
    IReadOnlyList<TimeSpan>? retryDelays,
    IReadOnlyDictionary<string, string>? headers = null,
    CancellationToken cancellationToken = default)
{
    private Dictionary<string, string>? _headers = headers is null
        ? null
        : new Dictionary<string, string>(headers, StringComparer.Ordinal);

    /// <summary>Registered job type name.</summary>
    public string JobName { get; } = jobName;

    /// <summary>Mutable target queue name.</summary>
    public string Queue { get; set; } = queue;

    /// <summary>Mutable job priority.</summary>
    public short Priority { get; set; } = priority;

    /// <summary>Mutable scheduled execution timestamp.</summary>
    public DateTimeOffset? RunAt { get; set; } = runAt;

    /// <summary>Mutable delay measured from the database server's now().</summary>
    public TimeSpan? Delay { get; set; } = delay;

    /// <summary>Mutable deduplication key.</summary>
    public string? UniqueKey { get; set; } = uniqueKey;

    /// <summary>Mutable maximum attempt count.</summary>
    public int MaxAttempts { get; set; } = maxAttempts;

    /// <summary>Mutable custom retry backoff delays.</summary>
    public IReadOnlyList<TimeSpan>? RetryDelays { get; set; } = retryDelays;

    /// <summary>Token for cancelling the enqueue operation.</summary>
    public CancellationToken CancellationToken { get; } = cancellationToken;

    /// <summary>Checks whether any headers are present without allocating the dictionary.</summary>
    public bool HasHeaders => _headers is { Count: > 0 };

    /// <summary>Mutable dictionary of job headers, allocated lazily on first access.</summary>
    public IDictionary<string, string> Headers => _headers ??= new Dictionary<string, string>(StringComparer.Ordinal);
}

/// <summary>Continuation delegate invoking the next <see cref="IEnqueueFilter"/> or writing the job to PostgreSQL.</summary>
/// <returns>The enqueue outcome produced by the remainder of the pipeline.</returns>
public delegate ValueTask<EnqueueResult> JobEnqueueDelegate();

/// <summary>Filter invoked during enqueue that can inspect or modify job parameters and headers before persistence.</summary>
public interface IEnqueueFilter
{
    /// <summary>Executes the filter around job persistence.</summary>
    /// <param name="context">Mutable enqueue parameters and headers.</param>
    /// <param name="next">Delegate invoking the next filter or persisting the job.</param>
    /// <returns>The enqueue result.</returns>
    ValueTask<EnqueueResult> InvokeAsync(JobEnqueuingContext context, JobEnqueueDelegate next);
}
