namespace PgBolt;

/// <summary>Context passed to <see cref="IEnqueueFilter"/> before a job is written to the database.</summary>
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

    public string JobName { get; } = jobName;
    public string Queue { get; set; } = queue;
    public short Priority { get; set; } = priority;
    public DateTimeOffset? RunAt { get; set; } = runAt;
    public TimeSpan? Delay { get; set; } = delay;
    public string? UniqueKey { get; set; } = uniqueKey;
    public int MaxAttempts { get; set; } = maxAttempts;
    public IReadOnlyList<TimeSpan>? RetryDelays { get; set; } = retryDelays;
    public CancellationToken CancellationToken { get; } = cancellationToken;

    /// <summary>Checks whether any headers are present without allocating the dictionary.</summary>
    public bool HasHeaders => _headers is { Count: > 0 };

    /// <summary>Mutable dictionary of job headers, allocated lazily on first access.</summary>
    public IDictionary<string, string> Headers => _headers ??= new Dictionary<string, string>(StringComparer.Ordinal);
}

public delegate ValueTask<EnqueueResult> JobEnqueueDelegate();

/// <summary>Filter invoked during enqueue that can inspect or modify job parameters and headers before persistence.</summary>
public interface IEnqueueFilter
{
    ValueTask<EnqueueResult> InvokeAsync(JobEnqueuingContext context, JobEnqueueDelegate next);
}
