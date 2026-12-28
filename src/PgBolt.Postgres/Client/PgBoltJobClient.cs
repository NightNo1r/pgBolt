using System.Buffers;
using System.Data;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Npgsql;
using PgBolt.Postgres.Client.Workflows;
using PgBolt.Postgres.Diagnostics;
using PgBolt.Postgres.Recurring;
using PgBolt.Postgres.Storage;

namespace PgBolt.Postgres.Client;

internal sealed partial class PgBoltJobClient : IJobClient
{
    private static readonly ConditionalWeakTable<NpgsqlTransaction, object> VerifiedReadCommitted = new();
    private static readonly object VerifiedMarker = new();

    private readonly PgBoltStore _store;
    private readonly JobTypesCache _jobTypes;
    private readonly IWakeupSignal _wakeup;
    private readonly PgBoltInstrumentation _instrumentation;
    private readonly PgBoltClientMetrics _metrics;
    private readonly PgBoltOptions? _options;
    private readonly IReadOnlyList<IEnqueueFilter> _filters;
    private readonly ICancelSignal? _cancelSignal;

    internal PgBoltJobClient(PgBoltStore store, JobTypesCache jobTypes, IWakeupSignal wakeup,
        PgBoltInstrumentation instrumentation, PgBoltClientMetrics metrics)
        : this(store, jobTypes, wakeup, instrumentation, metrics, null, [], null)
    {
    }

    internal PgBoltJobClient(PgBoltStore store, JobTypesCache jobTypes, IWakeupSignal wakeup,
        PgBoltInstrumentation instrumentation, PgBoltClientMetrics metrics,
        PgBoltOptions? options, IReadOnlyList<IEnqueueFilter>? filters, ICancelSignal? cancelSignal)
    {
        _store = store;
        _jobTypes = jobTypes;
        _wakeup = wakeup;
        _instrumentation = instrumentation;
        _metrics = metrics;
        _options = options;
        _filters = filters is { Count: > 0 } ? filters : [];
        _cancelSignal = cancelSignal;
    }

    private ProducerSpan StartSpan(string type, int messageCount) =>
        ProducerSpan.StartEnqueue(_instrumentation, type, messageCount);

    public async ValueTask<EnqueueResult> EnqueueAsync<TArgs>(TArgs args, EnqueueOptions? options = null, CancellationToken ct = default)
    {
        var (descriptor, typeInfo) = JobMetadataAccess.Get<TArgs>();
        var started = Stopwatch.GetTimestamp();
        using var span = StartSpan(descriptor.Name, 1);
        try
        {
            var argsUtf8 = JsonSerializer.SerializeToUtf8Bytes(args, typeInfo);
            var result = await EnqueueSingleCoreAsync(descriptor, argsUtf8, options, span, ct);
            _metrics.EnqueueDuration(options?.Queue ?? descriptor.Queue, descriptor.Name,
                Stopwatch.GetElapsedTime(started).TotalSeconds);
            return result;
        }
        catch (Exception e) { span.Fail(e); _metrics.ClientError("enqueue", e); throw; }
    }

    public async ValueTask<IReadOnlyList<EnqueueResult>> EnqueueManyAsync<TArgs>(
        IReadOnlyList<TArgs> args, EnqueueOptions? options = null,
        Func<TArgs, string?>? uniqueKeySelector = null, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(args);
        if (options?.UniqueKey is not null)
        {
            throw new ArgumentException("EnqueueOptions.UniqueKey is not allowed in EnqueueManyAsync; use uniqueKeySelector.", nameof(options));
        }

        if (options?.UniqueCooldown is { } cd && cd > TimeSpan.Zero)
        {
            throw new ArgumentException("EnqueueOptions.UniqueCooldown is not supported in EnqueueManyAsync; use EnqueueAsync.", nameof(options));
        }

        if (args.Count == 0)
        {
            return [];
        }

        if (_options?.MaxBatchSize is { } maxBatch && args.Count > maxBatch)
        {
            throw new ArgumentException($"EnqueueManyAsync item count ({args.Count}) exceeds MaxBatchSize ({maxBatch}).", nameof(args));
        }

        var (descriptor, typeInfo) = JobMetadataAccess.Get<TArgs>();
        var started = Stopwatch.GetTimestamp();
        using var span = StartSpan(descriptor.Name, args.Count);
        try
        {
            var json = new string[args.Count];
            var keys = new string?[args.Count];
            var maxBytes = _options?.MaxArgsBytes;
            for (var i = 0; i < args.Count; i++)
            {
                var serialized = JsonSerializer.Serialize(args[i], typeInfo);
                if (maxBytes is { } limit && System.Text.Encoding.UTF8.GetByteCount(serialized) > limit)
                {
                    throw new ArgumentException($"Job arguments exceed MaxArgsBytes ({limit} bytes).");
                }

                json[i] = serialized;
                keys[i] = uniqueKeySelector?.Invoke(args[i]);
            }

            var result = await EnqueueCoreAsync(descriptor, json, keys, options, span, ct);
            _metrics.EnqueueDuration(options?.Queue ?? descriptor.Queue, descriptor.Name,
                Stopwatch.GetElapsedTime(started).TotalSeconds);
            return result;
        }
        catch (Exception e) { span.Fail(e); _metrics.ClientError("enqueue_many", e); throw; }
    }

    public async ValueTask<EnqueueResult> EnqueueAsync(string jobName, JsonElement args, EnqueueOptions? options = null, CancellationToken ct = default)
    {
        var started = Stopwatch.GetTimestamp();
        using var span = StartSpan(jobName, 1);
        try
        {
            var descriptor = await _jobTypes.GetDescriptorAsync(jobName, ct);
            var buffer = new ArrayBufferWriter<byte>();
            using (var writer = new Utf8JsonWriter(buffer))
            {
                args.WriteTo(writer);
            }

            var result = await EnqueueSingleCoreAsync(descriptor, buffer.WrittenSpan.ToArray(), options, span, ct);
            _metrics.EnqueueDuration(options?.Queue ?? descriptor.Queue, descriptor.Name,
                Stopwatch.GetElapsedTime(started).TotalSeconds);
            return result;
        }
        catch (Exception e) { span.Fail(e); _metrics.ClientError("enqueue", e); throw; }
    }

    private ValueTask<EnqueueResult> EnqueueSingleCoreAsync(
        JobDescriptor descriptor, byte[] argsUtf8, EnqueueOptions? options, ProducerSpan span, CancellationToken ct)
    {
        if (_options?.MaxArgsBytes is { } maxBytes && argsUtf8.Length > maxBytes)
        {
            throw new ArgumentException($"Job arguments exceed MaxArgsBytes ({maxBytes} bytes).");
        }

        var o = EnqueueOptionsResolver.Resolve(descriptor, options);
        var uniqueKey = options?.UniqueKey;
        var uniqueConflict = options?.UniqueConflict ?? UniqueConflictPolicy.Skip;
        var uniqueCooldown = options?.UniqueCooldown;
        var headers = options?.Headers;

        if (_filters.Count == 0)
        {
            return ExecuteSingleEnqueueAsync(descriptor, argsUtf8, o, uniqueKey, headers, uniqueConflict, uniqueCooldown, span, ct);
        }

        var context = new JobEnqueuingContext(
            descriptor.Name, o.Queue, o.Priority,
            options?.RunAt, options?.Delay, uniqueKey,
            o.MaxAttempts, options?.RetryDelays, headers, ct);

        return RunFilterChainAsync(0, context, () =>
        {
            var updatedOptions = new EnqueueOptions
            {
                Queue = context.Queue,
                Priority = context.Priority,
                RunAt = context.RunAt,
                Delay = context.Delay,
                UniqueKey = context.UniqueKey,
                MaxAttempts = context.MaxAttempts,
                RetryDelays = context.RetryDelays,
                Transaction = options?.Transaction,
                Headers = context.HasHeaders ? (IReadOnlyDictionary<string, string>)context.Headers : null,
                UniqueConflict = uniqueConflict,
                UniqueCooldown = uniqueCooldown,
            };
            var resolved = EnqueueOptionsResolver.Resolve(descriptor, updatedOptions);
            return ExecuteSingleEnqueueAsync(
                descriptor, argsUtf8, resolved, context.UniqueKey, updatedOptions.Headers, uniqueConflict, uniqueCooldown, span, ct);
        });
    }

    private ValueTask<EnqueueResult> RunFilterChainAsync(int index, JobEnqueuingContext context, JobEnqueueDelegate terminal)
    {
        if (index >= _filters.Count)
        {
            return terminal();
        }

        var filter = _filters[index];
        return filter.InvokeAsync(context, () => RunFilterChainAsync(index + 1, context, terminal));
    }

    private async ValueTask<EnqueueResult> ExecuteSingleEnqueueAsync(
        JobDescriptor descriptor, byte[] argsUtf8, ResolvedEnqueue o, string? uniqueKey,
        IReadOnlyDictionary<string, string>? headers, UniqueConflictPolicy uniqueConflict, TimeSpan? uniqueCooldown,
        ProducerSpan span, CancellationToken ct)
    {
        if (uniqueKey is not null && uniqueKey.StartsWith(ReservedUniqueKeys.Prefix, StringComparison.Ordinal))
        {
            throw new ArgumentException($"Unique key '{uniqueKey}' uses the reserved prefix '{ReservedUniqueKeys.Prefix}'.");
        }

        if (uniqueCooldown is { } cd && cd < TimeSpan.Zero)
        {
            throw new ArgumentException("EnqueueOptions.UniqueCooldown must be non-negative.");
        }

        span.SetQueue(o.Queue);
        if (o.Transaction is not null)
        {
            await EnsureReadCommittedAsync(o.Transaction, ct);
        }

        var headersUtf8 = SerializeHeadersUtf8(headers);
        var id = Guid.CreateVersion7();
        var row = await _store.EnqueueSingleAsync(
            id, descriptor.Name, o.Queue, o.Priority, o.MaxAttempts, o.RetryDelaysSeconds,
            span.TraceParent, span.TraceState, span.Baggage, headersUtf8,
            o.Delay, argsUtf8, o.RunAtUtc, uniqueKey, uniqueConflict, uniqueCooldown, o.Transaction, ct);

        if (row.Created)
        {
            _metrics.Enqueued(o.Queue, descriptor.Name, EnqueueResults.Created, 1);
            if (o.Transaction is null)
            {
                _wakeup.Signal(o.Queue);
            }
        }
        else
        {
            _metrics.Enqueued(o.Queue, descriptor.Name, EnqueueResults.Duplicate, 1);
            if (uniqueConflict == UniqueConflictPolicy.Replace && o.Transaction is null && row.Id is not null
                && o.RunAtUtc is null && o.Delay == TimeSpan.Zero)
            {
                _wakeup.Signal(o.Queue);
            }
        }

        return new EnqueueResult(row.Id is { } resultId ? new JobId(resultId) : null, row.Created);
    }

    private static byte[]? SerializeHeadersUtf8(IReadOnlyDictionary<string, string>? headers)
    {
        if (headers is null || headers.Count == 0)
        {
            return null;
        }

        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            foreach (var (k, v) in headers)
            {
                writer.WriteString(k, v);
            }

            writer.WriteEndObject();
        }

        return buffer.WrittenSpan.ToArray();
    }

    private async ValueTask<IReadOnlyList<EnqueueResult>> EnqueueCoreAsync(
        JobDescriptor descriptor, string[] argsJson, string?[] uniqueKeys, EnqueueOptions? options, ProducerSpan span, CancellationToken ct)
    {
        ReservedUniqueKeys.EnsureUserKeys(uniqueKeys);
        var o = EnqueueOptionsResolver.Resolve(descriptor, options);
        span.SetQueue(o.Queue);
        if (o.Transaction is not null)
        {
            await EnsureReadCommittedAsync(o.Transaction, ct);
        }

        var ids = new Guid[argsJson.Length];
        for (var i = 0; i < ids.Length; i++)
        {
            ids[i] = Guid.CreateVersion7();
        }

        var runAt = new DateTime?[argsJson.Length];
        if (o.RunAtUtc is { } at)
        {
            Array.Fill(runAt, at);
        }

        string?[]? headersJson = null;
        if (WorkflowPlanner.SerializeHeaders(options?.Headers) is { } h)
        {
            headersJson = new string?[argsJson.Length];
            Array.Fill(headersJson, h);
        }

        var batch = new EnqueueBatch(descriptor.Name, o.Queue, o.Priority, o.MaxAttempts, o.RetryDelaysSeconds,
            span.TraceParent, o.Delay, ids, argsJson, runAt, uniqueKeys)
        {
            TraceState = span.TraceState,
            Baggage = span.Baggage,
            HeadersJson = headersJson,
            UniqueCooldown = options?.UniqueCooldown,
        };
        var rows = await _store.EnqueueAsync(batch, o.Transaction, ct);

        var created = 0;
        var results = new EnqueueResult[rows.Count];
        for (var i = 0; i < rows.Count; i++)
        {
            var row = rows[i];
            if (row.Created)
            {
                created++;
            }

            results[i] = new EnqueueResult(row.Id is { } id ? new JobId(id) : null, row.Created);
        }

        _metrics.Enqueued(o.Queue, descriptor.Name, EnqueueResults.Created, created);
        _metrics.Enqueued(o.Queue, descriptor.Name, EnqueueResults.Duplicate, rows.Count - created);

        if (o.Transaction is null && created > 0)
        {
            _wakeup.Signal(o.Queue);
        }

        return results;
    }

    /// <summary>
    /// Accepts only READ COMMITTED. Explicitly requesting another level fails immediately. Otherwise reads isolation from the server every time.
    /// Npgsql reports ReadCommitted for BeginTransaction() without a level, and SET TRANSACTION ISOLATION LEVEL can change it without updating
    /// NpgsqlTransaction.IsolationLevel.
    /// </summary>
    internal static async Task EnsureReadCommittedAsync(NpgsqlTransaction tx, CancellationToken ct)
    {
        if (tx.IsolationLevel is not (IsolationLevel.ReadCommitted or IsolationLevel.Unspecified))
            throw new NotSupportedException($"PgBolt transactional enqueue requires READ COMMITTED isolation, got {tx.IsolationLevel}.");

        if (VerifiedReadCommitted.TryGetValue(tx, out _))
            return;

        await using var cmd = new NpgsqlCommand("SELECT current_setting('transaction_isolation')", tx.Connection, tx);
        if (await cmd.ExecuteScalarAsync(ct) is not "read committed")
            throw new NotSupportedException("PgBolt transactional enqueue requires READ COMMITTED isolation.");

        VerifiedReadCommitted.AddOrUpdate(tx, VerifiedMarker);
    }

    public async ValueTask<CancelResult> CancelAsync(JobId id, string? reason = null, CancellationToken ct = default)
    {
        var result = await _store.CancelAsync(id.Value, reason, ct);
        if (result == CancelResult.CancellationRequested)
        {
            _cancelSignal?.Signal(id.Value, TextSanitizer.SanitizeAndTruncate(reason));
        }

        return result;
    }

    public async ValueTask<bool> TriggerAsync(JobId id, CancellationToken ct = default)
    {
        var queue = await _store.TriggerAsync(id.Value, ct);
        if (queue is null)
            return false;
        _wakeup.Signal(queue);
        return true;
    }

    public async ValueTask<RequeueResult> RequeueAsync(JobId id, CancellationToken ct = default)
    {
        var (result, queue) = await _store.RequeueAsync(id.Value, ct);
        if (result == RequeueResult.Requeued && queue is not null)
            _wakeup.Signal(queue);
        return result;
    }

    public ValueTask<JobInfo?> GetAsync(JobId id, CancellationToken ct = default) =>
        new(_store.GetJobAsync(id.Value, ct));

    public ValueTask<IReadOnlyList<JobInfo>> ListFailedAsync(FailedJobFilter? filter = null, CancellationToken ct = default) =>
        new(_store.ListFailedAsync(filter, ct));

    public async ValueTask<BulkRequeueResult> RequeueManyAsync(FailedJobFilter filter, CancellationToken ct = default)
    {
        var (result, queues) = await _store.RequeueManyAsync(filter, ct);
        foreach (var queue in queues)
        {
            _wakeup.Signal(queue);
        }

        return result;
    }

    public ValueTask<IReadOnlyList<JobInfo>> ListBatchJobsAsync(BatchId id, int limit = 100, JobId? after = null,
        CancellationToken ct = default) =>
        new(_store.ListBatchJobsAsync(id.Value, limit, after?.Value, ct));

    public async ValueTask<EnqueueResult> AddToBatchAsync<TArgs>(BatchId batchId, TArgs args, EnqueueOptions? options = null,
        CancellationToken ct = default)
    {
        if (options?.UniqueKey is not null)
        {
            throw new ArgumentException("EnqueueOptions.UniqueKey is not allowed for batch members: a conflict would change the batch total.", nameof(options));
        }

        var (descriptor, typeInfo) = JobMetadataAccess.Get<TArgs>();
        var argsJson = JsonSerializer.Serialize(args, typeInfo);
        if (_options?.MaxArgsBytes is { } maxBytes && System.Text.Encoding.UTF8.GetByteCount(argsJson) > maxBytes)
        {
            throw new ArgumentException($"Job arguments exceed MaxArgsBytes ({maxBytes} bytes).");
        }

        var o = EnqueueOptionsResolver.Resolve(descriptor, options);
        if (o.Transaction is not null)
        {
            await EnsureReadCommittedAsync(o.Transaction, ct);
        }

        using var span = StartSpan(descriptor.Name, 1);
        span.SetQueue(o.Queue);
        try
        {
            var id = Guid.CreateVersion7();
            var (row, activated) = await _store.AddToBatchAsync(
                batchId.Value, id, descriptor.Name, o.Queue, o.Priority, o.MaxAttempts, o.RetryDelaysSeconds,
                span.TraceParent, span.TraceState, span.Baggage, WorkflowPlanner.SerializeHeaders(options?.Headers),
                o.Delay, argsJson, o.RunAtUtc, o.Transaction, ct);
            if (activated && o.Transaction is null)
            {
                _wakeup.Signal(o.Queue);
            }

            _metrics.Enqueued(o.Queue, descriptor.Name, row.Created ? EnqueueResults.Created : EnqueueResults.Duplicate, 1);
            return new EnqueueResult(row.Id is { } rid ? new JobId(rid) : null, row.Created);
        }
        catch (Exception e) { span.Fail(e); _metrics.ClientError("add_to_batch", e); throw; }
    }

    public IWorkflow Workflow(WorkflowOptions? options = null)
    {
        var transaction = options?.Transaction switch
        {
            null => null,
            NpgsqlTransaction t => t,
            _ => throw new ArgumentException("WorkflowOptions.Transaction must be an NpgsqlTransaction.", nameof(options)),
        };
        return new WorkflowBuilder(_store, _jobTypes, _wakeup, transaction, _instrumentation, _metrics, _options);
    }

    public ValueTask<BatchCancelResult> CancelBatchAsync(BatchId id, CancellationToken ct = default) =>
        new(_store.CancelBatchAsync(id.Value, ct));

    public ValueTask<BatchCancelResult> CancelBatchAsync(BatchId id, string? reason, CancellationToken ct = default) =>
        new(_store.CancelBatchAsync(id.Value, reason, ct));

    public ValueTask<BatchInfo?> GetBatchAsync(BatchId id, CancellationToken ct = default) =>
        new(_store.GetBatchAsync(id.Value, ct));
}
