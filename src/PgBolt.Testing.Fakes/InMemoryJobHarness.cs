using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace PgBolt.Testing.Fakes;

/// <summary>Thread-safe <see cref="IJobExecutionHooks"/> recorder capturing progress reports, checkpoints, and heartbeats.</summary>
public sealed class JobExecutionRecorder : IJobExecutionHooks
{
    private readonly Lock _gate = new();
    private readonly List<(int Percent, string? Message)> _progressHistory = [];
    private ReadOnlyMemory<byte> _latestCheckpointUtf8;
    private int _heartbeatCount;

    /// <summary>Snapshot of all reported progress updates in call order.</summary>
    public IReadOnlyList<(int Percent, string? Message)> ProgressHistory
    {
        get
        {
            lock (_gate)
            {
                return _progressHistory.Count == 0 ? [] : _progressHistory.ToArray();
            }
        }
    }

    /// <summary>Most recently persisted checkpoint bytes, or empty if none were saved.</summary>
    public ReadOnlyMemory<byte> LatestCheckpointUtf8
    {
        get
        {
            lock (_gate)
            {
                return _latestCheckpointUtf8;
            }
        }
    }

    /// <summary>Total number of liveness heartbeats pulsed during execution.</summary>
    public int HeartbeatCount
    {
        get
        {
            lock (_gate)
            {
                return _heartbeatCount;
            }
        }
    }

    /// <inheritdoc />
    public ValueTask ReportProgressAsync(int percent, string? message, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            _progressHistory.Add((percent, message));
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask SaveCheckpointAsync(ReadOnlyMemory<byte> checkpointUtf8, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var copy = checkpointUtf8.IsEmpty ? ReadOnlyMemory<byte>.Empty : checkpointUtf8.ToArray();
        lock (_gate)
        {
            _latestCheckpointUtf8 = copy;
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public void PulseHeartbeat()
    {
        lock (_gate)
        {
            _heartbeatCount++;
        }
    }
}

/// <summary>Execution context and middleware options for <see cref="InMemoryJobHarness"/>.</summary>
public sealed record JobHarnessOptions
{
    /// <summary>Explicit job identifier, or null to generate a new <see cref="PgBolt.JobId"/>.</summary>
    public JobId? JobId { get; init; }

    /// <summary>Explicit job name override, or null to resolve from job metadata.</summary>
    public string? JobName { get; init; }

    /// <summary>One-based attempt number exposed via <see cref="JobContext.Attempt"/>.</summary>
    public int Attempt { get; init; } = 1;

    /// <summary>Maximum attempt count exposed via <see cref="JobContext.MaxAttempts"/>.</summary>
    public int MaxAttempts { get; init; } = 10;

    /// <summary>Explicit queue name override, or null to resolve from job metadata.</summary>
    public string? Queue { get; init; }

    /// <summary>Custom metadata headers exposed via <see cref="JobContext.Headers"/>.</summary>
    public IReadOnlyDictionary<string, string>? Headers { get; init; }

    /// <summary>Parent job identifier exposed via <see cref="JobContext.ParentId"/>.</summary>
    public JobId? ParentId { get; init; }

    /// <summary>Containing batch identifier exposed via <see cref="JobContext.BatchId"/>.</summary>
    public BatchId? BatchId { get; init; }

    /// <summary>Parent batch identifier exposed via <see cref="JobContext.ParentBatchId"/>.</summary>
    public BatchId? ParentBatchId { get; init; }

    /// <summary>Cron occurrence timestamp exposed via <see cref="JobContext.ScheduledAt"/>.</summary>
    public DateTimeOffset? ScheduledAt { get; init; }

    /// <summary>Recurring schedule identifier exposed via <see cref="JobContext.RecurringJobId"/>.</summary>
    public string? RecurringJobId { get; init; }

    /// <summary>Logger exposed via <see cref="JobContext.Logger"/>; defaults to <see cref="NullLogger.Instance"/>.</summary>
    public ILogger? Logger { get; init; }

    /// <summary>Optional execution timeout applied to the linked cancellation token.</summary>
    public TimeSpan? Timeout { get; init; }

    /// <summary>Optional single argument upcaster applied before deserialization.</summary>
    public IJobArgsUpcaster? Upcaster { get; init; }

    /// <summary>Optional ordered list of argument upcasters applied after <see cref="Upcaster"/>.</summary>
    public IReadOnlyList<IJobArgsUpcaster>? Upcasters { get; init; }

    /// <summary>Optional JSON serializer options overriding static job metadata.</summary>
    public JsonSerializerOptions? JsonOptions { get; init; }

    /// <summary>Initial durable checkpoint bytes exposed via <see cref="JobContext.CheckpointUtf8"/>.</summary>
    public ReadOnlyMemory<byte> InitialCheckpointUtf8 { get; init; }

    /// <summary>Optional runtime execution hooks wired into <see cref="JobContext"/>.</summary>
    public IJobExecutionHooks? Hooks { get; init; }

    /// <summary>Optional recorder wired into <see cref="JobContext"/> when <see cref="Hooks"/> is null.</summary>
    public JobExecutionRecorder? Recorder { get; init; }

    /// <summary>Optional payload protector used to run a protect/unprotect round-trip before execution.</summary>
    public IJobPayloadProtector? PayloadProtector { get; init; }

    /// <summary>Optional failure handler invoked when execution throws on the final attempt.</summary>
    public IJobFailureHandler? FailureHandler { get; init; }
}

/// <summary>In-process harness for executing <see cref="IJob{TArgs}"/> implementations in unit tests.</summary>
public static class InMemoryJobHarness
{
    private const string AbortedFailureKind = "aborted";
    private const string ExhaustedFailureKind = "exhausted";
    private const string DefaultQueue = "default";

    /// <summary>Resolves <typeparamref name="TJob"/> and optional middleware services from <paramref name="services"/> and executes it.</summary>
    /// <typeparam name="TJob">Job handler type to resolve and execute.</typeparam>
    /// <typeparam name="TArgs">Job argument payload type.</typeparam>
    /// <param name="services">Service provider supplying the job and optional middleware.</param>
    /// <param name="args">Job arguments payload.</param>
    /// <param name="options">Optional execution context and middleware options.</param>
    /// <param name="ct">Token for cancelling execution.</param>
    /// <returns>A task representing the asynchronous job execution.</returns>
    public static Task ExecuteAsync<TJob, TArgs>(
        IServiceProvider services,
        TArgs args,
        JobHarnessOptions? options = null,
        CancellationToken ct = default)
        where TJob : IJob<TArgs>
    {
        ArgumentNullException.ThrowIfNull(services);
        var job = services.GetRequiredService<TJob>();
        var effectiveOptions = options;

        if (options?.Upcaster is null && options?.Upcasters is null)
        {
            var registered = services.GetServices<IJobArgsUpcaster>().ToArray();
            if (registered.Length > 0)
            {
                effectiveOptions = (effectiveOptions ?? new JobHarnessOptions()) with { Upcasters = registered };
            }
        }

        if (options?.PayloadProtector is null && services.GetService<IJobPayloadProtector>() is { } protector)
        {
            effectiveOptions = (effectiveOptions ?? new JobHarnessOptions()) with { PayloadProtector = protector };
        }

        if (options?.FailureHandler is null && services.GetService<IJobFailureHandler>() is { } failureHandler)
        {
            effectiveOptions = (effectiveOptions ?? new JobHarnessOptions()) with { FailureHandler = failureHandler };
        }

        return ExecuteAsync(job, args, effectiveOptions, ct);
    }

    /// <summary>Executes the supplied <paramref name="job"/> instance with an in-memory <see cref="JobContext"/>.</summary>
    /// <typeparam name="TJob">Job handler type to execute.</typeparam>
    /// <typeparam name="TArgs">Job argument payload type.</typeparam>
    /// <param name="job">Job handler instance.</param>
    /// <param name="args">Job arguments payload.</param>
    /// <param name="options">Optional execution context and middleware options.</param>
    /// <param name="ct">Token for cancelling execution.</param>
    /// <returns>A task representing the asynchronous job execution.</returns>
    public static async Task ExecuteAsync<TJob, TArgs>(
        TJob job,
        TArgs args,
        JobHarnessOptions? options = null,
        CancellationToken ct = default)
        where TJob : IJob<TArgs>
    {
        ArgumentNullException.ThrowIfNull(job);

        var opts = options ?? new JobHarnessOptions();
        if (opts.Timeout < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), opts.Timeout, "JobHarnessOptions.Timeout must be non-negative.");
        }

        JobMetadata<TArgs>.TryGet(out var descriptor, out var metadataTypeInfo);
        var jobId = opts.JobId ?? JobId.New();
        var jobName = opts.JobName ?? descriptor?.Name ?? typeof(TArgs).Name;
        var queue = opts.Queue ?? descriptor?.Queue;
        var effectiveArgs = TransformArgs(args, jobName, opts, metadataTypeInfo);

        var context = new JobContext(
            jobId,
            jobName,
            opts.Attempt,
            opts.MaxAttempts,
            opts.ParentId,
            opts.BatchId,
            opts.Logger ?? NullLogger.Instance,
            opts.ScheduledAt,
            opts.RecurringJobId,
            opts.ParentBatchId,
            queue,
            opts.Headers,
            opts.InitialCheckpointUtf8,
            opts.Hooks ?? opts.Recorder);

        try
        {
            if (opts.Timeout is not { } timeout)
            {
                await job.ExecuteAsync(effectiveArgs, context, ct).ConfigureAwait(false);
                return;
            }

            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeoutCts.CancelAfter(timeout);
            await job.ExecuteAsync(effectiveArgs, context, timeoutCts.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (opts.FailureHandler is not null && (opts.Attempt >= opts.MaxAttempts || ex is JobAbortedException) && !(ex is OperationCanceledException && ct.IsCancellationRequested))
        {
            var failureKind = ex is JobAbortedException ? AbortedFailureKind : ExhaustedFailureKind;
            var failureContext = new JobFailureContext(
                jobId,
                jobName,
                queue ?? DefaultQueue,
                opts.Attempt,
                opts.MaxAttempts,
                ex.Message,
                ex.ToString(),
                failureKind,
                opts.BatchId,
                opts.Headers,
                TimeProvider.System.GetUtcNow());
            await opts.FailureHandler.OnJobFailedAsync(failureContext, ct).ConfigureAwait(false);
            throw;
        }
    }

    private static TArgs TransformArgs<TArgs>(
        TArgs args,
        string jobName,
        JobHarnessOptions opts,
        JsonTypeInfo<TArgs>? metadataTypeInfo)
    {
        JsonTypeInfo<TArgs>? typeInfo = null;
        ReadOnlyMemory<byte> payload = default;
        var transformed = false;

        if (opts.PayloadProtector is not null)
        {
            typeInfo = RequireTypeInfo(jobName, metadataTypeInfo, opts.JsonOptions, nameof(IJobPayloadProtector));
            var plain = JsonSerializer.SerializeToUtf8Bytes(args, typeInfo);
            var protectedBytes = opts.PayloadProtector.Protect(jobName, plain);
            payload = opts.PayloadProtector.Unprotect(jobName, protectedBytes);
            transformed = true;
        }

        if (opts.Upcaster is not null && opts.Upcaster.CanUpcast(jobName))
        {
            if (!transformed)
            {
                typeInfo = RequireTypeInfo(jobName, metadataTypeInfo, opts.JsonOptions, nameof(IJobArgsUpcaster));
                payload = JsonSerializer.SerializeToUtf8Bytes(args, typeInfo);
                transformed = true;
            }

            payload = opts.Upcaster.Upcast(jobName, payload);
        }

        if (opts.Upcasters is not null)
        {
            for (var i = 0; i < opts.Upcasters.Count; i++)
            {
                var upcaster = opts.Upcasters[i];
                if (!upcaster.CanUpcast(jobName))
                {
                    continue;
                }

                if (!transformed)
                {
                    typeInfo = RequireTypeInfo(jobName, metadataTypeInfo, opts.JsonOptions, nameof(IJobArgsUpcaster));
                    payload = JsonSerializer.SerializeToUtf8Bytes(args, typeInfo);
                    transformed = true;
                }

                payload = upcaster.Upcast(jobName, payload);
            }
        }

        if (!transformed)
        {
            return args;
        }

        return JsonSerializer.Deserialize(payload.Span, typeInfo!)
            ?? throw new InvalidOperationException($"Transformed arguments for '{jobName}' deserialized to null.");
    }

    private static JsonTypeInfo<TArgs> RequireTypeInfo<TArgs>(
        string jobName,
        JsonTypeInfo<TArgs>? metadataTypeInfo,
        JsonSerializerOptions? jsonOptions,
        string middlewareName) =>
        ResolveTypeInfo(metadataTypeInfo, jsonOptions)
        ?? throw new InvalidOperationException(
            $"Applying {middlewareName} for '{jobName}' requires AOT JsonTypeInfo metadata for '{typeof(TArgs).FullName}'. " +
            "Register [Job] metadata or supply JobHarnessOptions.JsonOptions.");

    private static JsonTypeInfo<TArgs>? ResolveTypeInfo<TArgs>(
        JsonTypeInfo<TArgs>? metadataTypeInfo,
        JsonSerializerOptions? jsonOptions)
    {
        // Explicit JsonSerializerOptions take precedence over static JobMetadata<TArgs>.TypeInfo.
        if (jsonOptions is not null && jsonOptions.TryGetTypeInfo(typeof(TArgs), out var resolved))
        {
            return (JsonTypeInfo<TArgs>)resolved;
        }

        return metadataTypeInfo;
    }
}
