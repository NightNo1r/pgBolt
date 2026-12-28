using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace PgBolt.Server;

/// <summary>Server behavior when a dequeued job has no registered executor.</summary>
public enum UnknownJobBehavior
{
    /// <summary>Default behavior: retry according to <see cref="RetryPolicy"/> and eventually fail with NoExecutor.</summary>
    RetryAndFail = 0,

    /// <summary>Release the job back to the queue without consuming an attempt (safe during rolling deployments).</summary>
    Release = 1,
}

/// <summary>Virtual server settings (§3.2). Registration calls <see cref="Validate"/>.</summary>
public sealed class PgBoltServerOptions
{
    /// <summary>
    /// Upper bound for LeaseDuration, ShutdownTimeout, AckFlushInterval, MaxPollInterval, and maintenance intervals. All become .NET timer delays,
    /// limited to 2³² − 2 ms. A one-day cap leaves room for jitter.
    /// </summary>
    internal static readonly TimeSpan MaxInterval = TimeSpan.FromDays(1);

    /// <summary>Maximum .NET timer delay (2³² − 2 ms, about 49.7 days), which bounds DefaultJobTimeout and [Job(TimeoutSeconds)].</summary>
    internal static readonly TimeSpan MaxJobTimeout = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    // Стенд объединяет длительности FetchAsync обоих хостов в одну гистограмму.
    internal Action<TimeSpan, int?>? FetchMeasured { get; set; }

    private readonly List<QueueOptions> _queues = [];
    private readonly List<Type> _filterTypes = [];
    private readonly List<Action<IServiceCollection>> _filterRegistrations = [];

    /// <summary>Registers a scoped filter in AddFilter call order. AddFilter annotates T for AOT.</summary>
    internal IReadOnlyList<Action<IServiceCollection>> FilterRegistrations => _filterRegistrations;

    /// <summary>Number of slots in the shared worker pool.</summary>
    public int Workers { get; set; } = Environment.ProcessorCount * 2;

    /// <summary>Duration for which a claimed job lease remains valid before expiring.</summary>
    public TimeSpan LeaseDuration { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>Interval between heartbeat renewal requests. Must not exceed <c>LeaseDuration / 3</c>.</summary>
    public TimeSpan HeartbeatInterval { get; set; } = TimeSpan.FromSeconds(15);

    /// <summary>Maximum time to wait for running jobs to finish during graceful shutdown.</summary>
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(25);

    /// <summary>Graceful drain window during shutdown before sending cancellation (zero cancels immediately).</summary>
    public TimeSpan DrainBeforeCancel { get; set; } = TimeSpan.Zero;

    /// <summary>Behavior when dequeuing a job whose type has no registered executor.</summary>
    public UnknownJobBehavior UnknownJobBehavior { get; set; } = UnknownJobBehavior.RetryAndFail;

    /// <summary>Maximum concurrent single-job outcome sends (retry/fail/cancel/release).</summary>
    public int MaxConcurrentOutcomeSends { get; set; } = Math.Max(16, Environment.ProcessorCount * 4);

    /// <summary>Creates consumer spans as roots with an ActivityLink to traceparent instead of a parent-child relationship.</summary>
    public bool UseActivityLinks { get; set; }

    /// <summary>Timeout for jobs without <c>[Job(TimeoutSeconds)]</c>. Null disables the default timeout.</summary>
    public TimeSpan? DefaultJobTimeout { get; set; }

    /// <summary>
    /// Optional dead-letter queue name. When set, jobs that reach a confirmed terminal failure outside this queue are
    /// copied onto it with <c>x-pgbolt-dlq-*</c> metadata headers.
    /// </summary>
    public string? DeadLetterQueue { get; set; }

    /// <summary>
    /// Optional maximum idle duration allowed without a handler liveness pulse (<see cref="JobContext.Heartbeat"/>,
    /// progress update, or checkpoint). When exceeded, the server stops renewing the lease and cancels the job with a
    /// timeout.
    /// </summary>
    public TimeSpan? MaxHeartbeatIdleDuration { get; set; }

    /// <summary>
    /// Optional duration threshold above which succeeded jobs emit a warning log entry.
    /// </summary>
    public TimeSpan? SlowJobWarningThreshold { get; set; }

    /// <summary>Retry policy for jobs without <c>retry_delays</c> (§3.4).</summary>
    public RetryPolicy RetryPolicy { get; set; } = RetryPolicy.Default;

    /// <summary>Maximum number of acknowledged jobs flushed in a single batch.</summary>
    public int AckBatchSize { get; set; } = 100;

    /// <summary>Maximum delay before flushing a partial acknowledgment batch.</summary>
    public TimeSpan AckFlushInterval { get; set; } = TimeSpan.FromMilliseconds(20);

    /// <summary>Adds a queue. Registration order determines priority in the shared pool (§4.2).</summary>
    /// <param name="name">Queue name to consume from.</param>
    /// <param name="configure">Optional callback configuring per-queue options.</param>
    /// <returns>The options instance for chaining.</returns>
    public PgBoltServerOptions Queue(string name, Action<QueueOptions>? configure = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        var queue = new QueueOptions(name);
        configure?.Invoke(queue);
        _queues.Add(queue);
        return this;
    }

    /// <summary>Adds a filter for this server. It runs after global filters (§3.6).</summary>
    /// <typeparam name="T">Filter implementation type to execute for this server.</typeparam>
    /// <returns>The options instance for chaining.</returns>
    public PgBoltServerOptions AddFilter<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] T>()
        where T : class, IJobFilter
    {
        _filterTypes.Add(typeof(T));
        _filterRegistrations.Add(static services => services.TryAddScoped<T>());
        return this;
    }

    internal IReadOnlyList<QueueOptions> Queues => _queues;

    internal IReadOnlyList<Type> FilterTypes => _filterTypes;

    /// <summary>Server capacity, <c>Workers + Σ Reserved</c> (§3.3), published in <c>servers.capacity</c>.</summary>
    internal int Capacity
    {
        get
        {
            var capacity = Workers;
            foreach (var queue in _queues)
                capacity += queue.Reserved;
            return capacity;
        }
    }

    internal void Validate(string serverName)
    {
        if (Workers < 0)
            throw Invalid(serverName, nameof(Workers), "must be >= 0");
        if (_queues.Count == 0)
            throw Invalid(serverName, nameof(Queue), "at least one queue must be declared");

        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var queue in _queues)
        {
            if (!names.Add(queue.Name))
                throw Invalid(serverName, nameof(Queue), $"'{queue.Name}' is declared more than once");
            queue.Validate(serverName);
        }

        if (Capacity < 1)
            throw Invalid(serverName, nameof(Workers), "Workers + sum of Reserved must be >= 1");
        if (LeaseDuration <= TimeSpan.Zero)
            throw Invalid(serverName, nameof(LeaseDuration), "must be > 0");
        if (LeaseDuration > MaxInterval)
            throw Invalid(serverName, nameof(LeaseDuration), $"must be <= {MaxInterval}");
        if (HeartbeatInterval <= TimeSpan.Zero)
            throw Invalid(serverName, nameof(HeartbeatInterval), "must be > 0");
        if (HeartbeatInterval.Ticks > LeaseDuration.Ticks / 3)
            throw Invalid(serverName, nameof(HeartbeatInterval), "must be <= LeaseDuration / 3");   // отсюда и H ≤ MaxInterval / 3
        if (ShutdownTimeout < TimeSpan.Zero)
            throw Invalid(serverName, nameof(ShutdownTimeout), "must be >= 0");
        if (ShutdownTimeout > MaxInterval)
            throw Invalid(serverName, nameof(ShutdownTimeout), $"must be <= {MaxInterval}");
        if (DrainBeforeCancel < TimeSpan.Zero)
            throw Invalid(serverName, nameof(DrainBeforeCancel), "must be >= 0");
        if (DrainBeforeCancel > ShutdownTimeout)
            throw Invalid(serverName, nameof(DrainBeforeCancel), "must be <= ShutdownTimeout");
        if (!Enum.IsDefined(UnknownJobBehavior))
            throw Invalid(serverName, nameof(UnknownJobBehavior), "must be a defined UnknownJobBehavior value");
        if (MaxConcurrentOutcomeSends < 1)
            throw Invalid(serverName, nameof(MaxConcurrentOutcomeSends), "must be >= 1");
        if (DefaultJobTimeout is { } timeout && timeout <= TimeSpan.Zero)
            throw Invalid(serverName, nameof(DefaultJobTimeout), "must be null or > 0");
        if (DefaultJobTimeout > MaxJobTimeout)
            throw Invalid(serverName, nameof(DefaultJobTimeout), $"must be null or <= {MaxJobTimeout}");
        if (DeadLetterQueue is not null && string.IsNullOrWhiteSpace(DeadLetterQueue))
            throw Invalid(serverName, nameof(DeadLetterQueue), "must be null or a non-empty queue name");
        if (MaxHeartbeatIdleDuration is { } idle && (idle <= TimeSpan.Zero || idle > MaxInterval))
            throw Invalid(serverName, nameof(MaxHeartbeatIdleDuration), $"must be null or in (0, {MaxInterval}]");
        if (SlowJobWarningThreshold is { } slow && (slow <= TimeSpan.Zero || slow > MaxInterval))
            throw Invalid(serverName, nameof(SlowJobWarningThreshold), $"must be null or in (0, {MaxInterval}]");
        if (RetryPolicy is null)
            throw Invalid(serverName, nameof(RetryPolicy), "must not be null");
        if (AckBatchSize < 1)
            throw Invalid(serverName, nameof(AckBatchSize), "must be >= 1");
        if (AckFlushInterval <= TimeSpan.Zero)
            throw Invalid(serverName, nameof(AckFlushInterval), "must be > 0");
        if (AckFlushInterval > MaxInterval)
            throw Invalid(serverName, nameof(AckFlushInterval), $"must be <= {MaxInterval}");
    }

    internal static InvalidOperationException Invalid(string serverName, string field, string rule) =>
        new($"PgBolt server '{serverName}': {field} {rule}.");
}
