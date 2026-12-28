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
    public IReadOnlyList<IJobArgsUpcaster>? Upcasters { get; init; }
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
        var effectiveOptions = options;
        if (options?.Upcaster is null && options?.Upcasters is null)
        {
            var registered = services.GetServices<IJobArgsUpcaster>().ToArray();
            if (registered.Length > 0)
            {
                effectiveOptions = (options ?? new JobHarnessOptions()) with { Upcasters = registered };
            }
        }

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
        var effectiveArgs = ApplyUpcasters(args, jobName, opts.Upcaster, opts.Upcasters, metadataTypeInfo, opts.JsonOptions);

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

    private static TArgs ApplyUpcasters<TArgs>(
        TArgs args,
        string jobName,
        IJobArgsUpcaster? singleUpcaster,
        IReadOnlyList<IJobArgsUpcaster>? upcasters,
        JsonTypeInfo<TArgs>? metadataTypeInfo,
        JsonSerializerOptions? jsonOptions)
    {
        JsonTypeInfo<TArgs>? typeInfo = null;
        ReadOnlyMemory<byte> payload = default;
        var transformed = false;

        if (singleUpcaster is not null && singleUpcaster.CanUpcast(jobName))
        {
            typeInfo = RequireTypeInfo(jobName, metadataTypeInfo, jsonOptions);
            payload = singleUpcaster.Upcast(jobName, JsonSerializer.SerializeToUtf8Bytes(args, typeInfo));
            transformed = true;
        }

        if (upcasters is not null)
        {
            for (var i = 0; i < upcasters.Count; i++)
            {
                var upcaster = upcasters[i];
                if (!upcaster.CanUpcast(jobName))
                {
                    continue;
                }

                if (!transformed)
                {
                    typeInfo = RequireTypeInfo(jobName, metadataTypeInfo, jsonOptions);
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
            ?? throw new InvalidOperationException($"Upcasted arguments for '{jobName}' deserialized to null.");
    }

    private static JsonTypeInfo<TArgs> RequireTypeInfo<TArgs>(
        string jobName,
        JsonTypeInfo<TArgs>? metadataTypeInfo,
        JsonSerializerOptions? jsonOptions) =>
        ResolveTypeInfo(metadataTypeInfo, jsonOptions)
        ?? throw new InvalidOperationException(
            $"Applying IJobArgsUpcaster for '{jobName}' requires AOT JsonTypeInfo metadata for '{typeof(TArgs).FullName}'. " +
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
