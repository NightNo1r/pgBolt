using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace PgBolt.Testing.Fakes;

/// <summary>Execution context and middleware options for <see cref="InMemoryJobHarness"/>.</summary>
public sealed record JobHarnessOptions
{
    public JobId? JobId { get; init; }
    public string? JobName { get; init; }
    public int Attempt { get; init; } = 1;
    public int MaxAttempts { get; init; } = 10;
    public string? Queue { get; init; }
    public IReadOnlyDictionary<string, string>? Headers { get; init; }
    public JobId? ParentId { get; init; }
    public BatchId? BatchId { get; init; }
    public BatchId? ParentBatchId { get; init; }
    public DateTimeOffset? ScheduledAt { get; init; }
    public string? RecurringJobId { get; init; }
    public ILogger? Logger { get; init; }
    public TimeSpan? Timeout { get; init; }
    public IJobArgsUpcaster? Upcaster { get; init; }
    public JsonSerializerOptions? JsonOptions { get; init; }
}

/// <summary>In-process harness for executing <see cref="IJob{TArgs}"/> implementations in unit tests.</summary>
public static class InMemoryJobHarness
{
    public static Task ExecuteAsync<TJob, TArgs>(
        IServiceProvider services,
        TArgs args,
        JobHarnessOptions? options = null,
        CancellationToken ct = default)
        where TJob : IJob<TArgs>
    {
        ArgumentNullException.ThrowIfNull(services);
        var job = services.GetRequiredService<TJob>();
        var effectiveOptions = options?.Upcaster is null && services.GetService<IJobArgsUpcaster>() is { } upcaster
            ? (options ?? new JobHarnessOptions()) with { Upcaster = upcaster }
            : options;

        return ExecuteAsync(job, args, effectiveOptions, ct);
    }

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
        var jobName = opts.JobName ?? descriptor?.Name ?? typeof(TArgs).Name;
        var queue = opts.Queue ?? descriptor?.Queue;
        var effectiveArgs = ApplyUpcaster(args, jobName, opts.Upcaster, metadataTypeInfo, opts.JsonOptions);

        var context = new JobContext(
            opts.JobId ?? JobId.New(),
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
            opts.Headers);

        if (opts.Timeout is not { } timeout)
        {
            await job.ExecuteAsync(effectiveArgs, context, ct).ConfigureAwait(false);
            return;
        }

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(timeout);
        await job.ExecuteAsync(effectiveArgs, context, timeoutCts.Token).ConfigureAwait(false);
    }

    private static TArgs ApplyUpcaster<TArgs>(
        TArgs args,
        string jobName,
        IJobArgsUpcaster? upcaster,
        JsonTypeInfo<TArgs>? metadataTypeInfo,
        JsonSerializerOptions? jsonOptions)
    {
        if (upcaster is null || !upcaster.CanUpcast(jobName))
        {
            return args;
        }

        var typeInfo = ResolveTypeInfo(metadataTypeInfo, jsonOptions);
        if (typeInfo is null)
        {
            throw new InvalidOperationException(
                $"Applying IJobArgsUpcaster for '{jobName}' requires AOT JsonTypeInfo metadata for '{typeof(TArgs).FullName}'. " +
                "Register [Job] metadata or supply JobHarnessOptions.JsonOptions.");
        }

        var rawUtf8 = JsonSerializer.SerializeToUtf8Bytes(args, typeInfo);
        var upcastUtf8 = upcaster.Upcast(jobName, rawUtf8);
        return JsonSerializer.Deserialize(upcastUtf8.Span, typeInfo)
            ?? throw new InvalidOperationException($"Upcasted arguments for '{jobName}' deserialized to null.");
    }

    private static JsonTypeInfo<TArgs>? ResolveTypeInfo<TArgs>(
        JsonTypeInfo<TArgs>? metadataTypeInfo,
        JsonSerializerOptions? jsonOptions)
    {
        if (metadataTypeInfo is not null)
        {
            return metadataTypeInfo;
        }

        if (jsonOptions is not null && jsonOptions.TryGetTypeInfo(typeof(TArgs), out var resolved))
        {
            return (JsonTypeInfo<TArgs>)resolved;
        }

        return null;
    }
}
