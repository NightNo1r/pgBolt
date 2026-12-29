using System.Buffers;
using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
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

    private const int DefaultMaxHeadersBytes = 16_384;
    private const int BatchMemberChunkSize = 500;

    private readonly PgBoltStore _store;
    private readonly JobTypesCache _jobTypes;
    private readonly IWakeupSignal _wakeup;
    private readonly PgBoltInstrumentation _instrumentation;
    private readonly PgBoltClientMetrics _metrics;
    private readonly PgBoltOptions? _options;
    private readonly IReadOnlyList<IEnqueueFilter> _filters;
    private readonly ICancelSignal? _cancelSignal;
    private readonly IJobPayloadProtector? _payloadProtector;
    private readonly IJobArgsRedactor? _argsRedactor;
    private readonly IDbTransactionUnwrapper _transactionUnwrapper;
    private ConcurrentDictionary<Type, JsonTypeInfo>? _typeInfoCache;

    internal PgBoltJobClient(PgBoltStore store, JobTypesCache jobTypes, IWakeupSignal wakeup,
        PgBoltInstrumentation instrumentation, PgBoltClientMetrics metrics)
        : this(store, jobTypes, wakeup, instrumentation, metrics, null, [], null, null, null, null)
    {
    }

    internal PgBoltJobClient(PgBoltStore store, JobTypesCache jobTypes, IWakeupSignal wakeup,
        PgBoltInstrumentation instrumentation, PgBoltClientMetrics metrics,
        PgBoltOptions? options, IReadOnlyList<IEnqueueFilter>? filters, ICancelSignal? cancelSignal,
        IJobPayloadProtector? payloadProtector = null, IJobArgsRedactor? argsRedactor = null,
        IDbTransactionUnwrapper? transactionUnwrapper = null)
    {
        _store = store;
        _jobTypes = jobTypes;
        _wakeup = wakeup;
        _instrumentation = instrumentation;
        _metrics = metrics;
        _options = options;
        _filters = filters is { Count: > 0 } ? filters : [];
        _cancelSignal = cancelSignal;
        _payloadProtector = payloadProtector;
        _argsRedactor = argsRedactor;
        _transactionUnwrapper = transactionUnwrapper ?? options?.TransactionUnwrapper ?? DefaultDbTransactionUnwrapper.Instance;
    }

    private int MaxHeadersBytes => _options?.MaxHeadersBytes ?? DefaultMaxHeadersBytes;

    private byte[] ProtectArgs(string jobType, byte[] argsUtf8) =>
        _payloadProtector is null
            ? argsUtf8
            : PgBoltPayloadEnvelope.Wrap(_payloadProtector.Protect(jobType, argsUtf8).Span);

    private ProducerSpan StartSpan(string type, int messageCount) =>
        ProducerSpan.StartEnqueue(_instrumentation, type, messageCount);

    public async ValueTask<EnqueueResult> EnqueueAsync<TArgs>(TArgs args, EnqueueOptions? options = null, CancellationToken ct = default)
    {
        var (descriptor, typeInfo) = JobMetadataAccess.Get<TArgs>(_options?.JsonSerializerOptions, ref _typeInfoCache);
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
        catch (Exception e) { span.Fail(e, descriptor.Name, _argsRedactor); _metrics.ClientError("enqueue", e); throw; }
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

        if (options?.UniqueConflict == UniqueConflictPolicy.Replace)
        {
            throw new ArgumentException("UniqueConflictPolicy.Replace is not supported in EnqueueManyAsync; use EnqueueAsync.", nameof(options));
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

        var (descriptor, typeInfo) = JobMetadataAccess.Get<TArgs>(_options?.JsonSerializerOptions, ref _typeInfoCache);
        var started = Stopwatch.GetTimestamp();
        using var span = StartSpan(descriptor.Name, args.Count);
        try
        {
            var argsUtf8 = new byte[args.Count][];
            var keys = new string?[args.Count];
            var maxBytes = _options?.MaxArgsBytes;
            for (var i = 0; i < args.Count; i++)
            {
                var serialized = JsonSerializer.SerializeToUtf8Bytes(args[i], typeInfo);
                if (maxBytes is { } limit && serialized.Length > limit)
                {
                    throw new ArgumentException($"Job arguments exceed MaxArgsBytes ({limit} bytes).");
                }

                argsUtf8[i] = ProtectArgs(descriptor.Name, serialized);
                keys[i] = uniqueKeySelector?.Invoke(args[i]);
            }

            IReadOnlyList<EnqueueResult> result;
            if (_filters.Count == 0)
            {
                result = await EnqueueCoreAsync(descriptor, argsUtf8, keys, options, headersUtf8: null, span, ct);
            }
            else
            {
                result = await EnqueueManyFilteredAsync(descriptor, argsUtf8, keys, options, span, ct);
            }

            _metrics.EnqueueDuration(options?.Queue ?? descriptor.Queue, descriptor.Name,
                Stopwatch.GetElapsedTime(started).TotalSeconds);
            return result;
        }
        catch (Exception e) { span.Fail(e, descriptor.Name, _argsRedactor); _metrics.ClientError("enqueue_many", e); throw; }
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
        catch (Exception e) { span.Fail(e, jobName, _argsRedactor); _metrics.ClientError("enqueue", e); throw; }
    }

    private ValueTask<EnqueueResult> EnqueueSingleCoreAsync(
        JobDescriptor descriptor, byte[] argsUtf8, EnqueueOptions? options, ProducerSpan span, CancellationToken ct)
    {
        if (_options?.MaxArgsBytes is { } maxBytes && argsUtf8.Length > maxBytes)
        {
            throw new ArgumentException($"Job arguments exceed MaxArgsBytes ({maxBytes} bytes).");
        }

        var o = EnqueueOptionsResolver.Resolve(descriptor, options, _transactionUnwrapper);
        var uniqueKey = options?.UniqueKey;
        var uniqueConflict = options?.UniqueConflict ?? UniqueConflictPolicy.Skip;
        var uniqueCooldown = options?.UniqueCooldown;
        var uniqueScope = options?.UniqueScope ?? UniqueKeyScope.Global;
        var uniqueCooldownTrigger = options?.UniqueCooldownTrigger ?? UniqueCooldownTrigger.OnSucceeded;
        var headers = options?.Headers;

        if (_filters.Count == 0)
        {
            return ExecuteSingleEnqueueAsync(descriptor, argsUtf8, o, uniqueKey, uniqueScope, headers,
                uniqueConflict, uniqueCooldown, uniqueCooldownTrigger, span, ct);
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
                UniqueScope = uniqueScope,
                UniqueCooldownTrigger = uniqueCooldownTrigger,
            };
            var resolved = EnqueueOptionsResolver.Resolve(descriptor, updatedOptions, _transactionUnwrapper);
            return ExecuteSingleEnqueueAsync(
                descriptor, argsUtf8, resolved, context.UniqueKey, uniqueScope, updatedOptions.Headers,
                uniqueConflict, uniqueCooldown, uniqueCooldownTrigger, span, ct);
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
        JobDescriptor descriptor, byte[] argsUtf8, ResolvedEnqueue o, string? uniqueKey, UniqueKeyScope uniqueScope,
        IReadOnlyDictionary<string, string>? headers, UniqueConflictPolicy uniqueConflict, TimeSpan? uniqueCooldown,
        UniqueCooldownTrigger uniqueCooldownTrigger, ProducerSpan span, CancellationToken ct)
    {
        if (uniqueKey is not null)
        {
            ReservedUniqueKeys.EnsureUserKey(uniqueKey);
            uniqueKey = EnqueueOptionsResolver.ScopeUniqueKey(uniqueKey, uniqueScope, o.Queue, descriptor.Name);
        }

        if (uniqueCooldown is { } cd && cd < TimeSpan.Zero)
        {
            throw new ArgumentException("EnqueueOptions.UniqueCooldown must be non-negative.");
        }

        var headersUtf8 = SerializeHeadersUtf8(headers);
        EnqueueOptionsResolver.ValidateHeadersSize(headersUtf8, MaxHeadersBytes);
        var protectedArgs = ProtectArgs(descriptor.Name, argsUtf8);

        span.SetQueue(o.Queue);
        if (o.Transaction is not null)
        {
            await EnsureReadCommittedAsync(o.Transaction, ct);
        }

        var id = Guid.CreateVersion7();
        var (row, replaced) = await _store.EnqueueSingleWithReplaceAsync(
            id, descriptor.Name, o.Queue, o.Priority, o.MaxAttempts, o.RetryDelaysSeconds,
            span.TraceParent, span.TraceState, span.Baggage, headersUtf8,
            o.Delay, protectedArgs, o.RunAtUtc, uniqueKey, uniqueConflict, uniqueCooldown, o.Transaction, ct,
            uniqueCooldownTrigger);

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
            if (replaced && o.Transaction is null && o.RunAtUtc is null && o.Delay == TimeSpan.Zero)
            {
                _wakeup.Signal(o.Queue);
            }
        }

        return new EnqueueResult(row.Id is { } resultId ? new JobId(resultId) : null, row.Created, Replaced: replaced);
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

    private readonly record struct ManyGroupKey(
        string Queue, short Priority, int MaxAttempts, RetryDelaysKey Retry, TimeSpan Delay);

    private async ValueTask<IReadOnlyList<EnqueueResult>> EnqueueManyFilteredAsync(
        JobDescriptor descriptor, byte[][] argsUtf8, string?[] keys, EnqueueOptions? options,
        ProducerSpan span, CancellationToken ct)
    {
        var baseResolved = EnqueueOptionsResolver.Resolve(descriptor, options, _transactionUnwrapper);
        var count = argsUtf8.Length;
        var results = new EnqueueResult[count];
        var filteredArgs = new byte[count][];
        var filteredKeys = new string?[count];
        var filteredRunAt = new DateTime?[count];
        var filteredHeaders = new byte[]?[count];
        var groupKeys = new ManyGroupKey[count];
        var hasAnyHeaders = false;
        var singleGroup = true;
        var firstActive = -1;
        var activeCount = 0;

        for (var i = 0; i < count; i++)
        {
            var context = new JobEnqueuingContext(
                descriptor.Name, baseResolved.Queue, baseResolved.Priority,
                options?.RunAt, options?.Delay, keys[i],
                baseResolved.MaxAttempts, options?.RetryDelays, options?.Headers, ct);
            EnqueueOptions? updatedOptions = null;
            ResolvedEnqueue resolved = default;
            var itemIndex = i;

            var filterResult = await RunFilterChainAsync(0, context, () =>
            {
                updatedOptions = new EnqueueOptions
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
                    UniqueConflict = UniqueConflictPolicy.Skip,
                    UniqueCooldown = options?.UniqueCooldown,
                    UniqueScope = options?.UniqueScope ?? UniqueKeyScope.Global,
                    UniqueCooldownTrigger = options?.UniqueCooldownTrigger ?? UniqueCooldownTrigger.OnSucceeded,
                };
                resolved = EnqueueOptionsResolver.Resolve(descriptor, updatedOptions, _transactionUnwrapper);
                return new ValueTask<EnqueueResult>(default(EnqueueResult));
            });

            if (updatedOptions is null)
            {
                filteredArgs[i] = [];
                results[i] = filterResult;
                singleGroup = false;
                continue;
            }

            filteredArgs[i] = argsUtf8[itemIndex];
            filteredKeys[i] = context.UniqueKey;
            filteredRunAt[i] = resolved.RunAtUtc;
            var itemHeaders = SerializeHeadersUtf8(updatedOptions.Headers);
            EnqueueOptionsResolver.ValidateHeadersSize(itemHeaders, MaxHeadersBytes);
            if (itemHeaders is not null)
            {
                hasAnyHeaders = true;
            }

            filteredHeaders[i] = itemHeaders;
            var key = new ManyGroupKey(resolved.Queue, resolved.Priority, resolved.MaxAttempts,
                new RetryDelaysKey(resolved.RetryDelaysSeconds), resolved.Delay);
            groupKeys[i] = key;
            if (firstActive < 0)
            {
                firstActive = i;
            }
            else if (key != groupKeys[firstActive])
            {
                singleGroup = false;
            }

            activeCount++;
        }

        if (activeCount == 0)
        {
            return results;
        }

        if (singleGroup)
        {
            var k = groupKeys[0];
            var batchOpts = new ResolvedEnqueue(k.Queue, k.Priority, k.MaxAttempts, k.Retry.Values, null, k.Delay,
                EnqueueOptionsResolver.UnwrapTransaction(options?.Transaction, _transactionUnwrapper, nameof(EnqueueOptions), nameof(options)));
            return await EnqueueResolvedBatchAsync(descriptor, filteredArgs, filteredKeys, filteredRunAt,
                hasAnyHeaders ? filteredHeaders : null, batchOpts, options?.UniqueCooldown,
                options?.UniqueScope ?? UniqueKeyScope.Global,
                options?.UniqueCooldownTrigger ?? UniqueCooldownTrigger.OnSucceeded, span, ct);
        }

        var groups = new Dictionary<ManyGroupKey, List<int>>();
        for (var i = 0; i < count; i++)
        {
            if (filteredArgs[i].Length == 0)
            {
                continue;
            }

            if (!groups.TryGetValue(groupKeys[i], out var indices))
            {
                indices = [];
                groups[groupKeys[i]] = indices;
            }

            indices.Add(i);
        }

        foreach (var (k, indices) in groups)
        {
            var n = indices.Count;
            var gArgs = new byte[n][];
            var gKeys = new string?[n];
            var gRunAt = new DateTime?[n];
            byte[]?[]? gHeaders = null;
            for (var j = 0; j < n; j++)
            {
                var idx = indices[j];
                gArgs[j] = filteredArgs[idx];
                gKeys[j] = filteredKeys[idx];
                gRunAt[j] = filteredRunAt[idx];
                if (filteredHeaders[idx] is { } h)
                {
                    gHeaders ??= new byte[]?[n];
                    gHeaders[j] = h;
                }
            }

            var batchOpts = new ResolvedEnqueue(k.Queue, k.Priority, k.MaxAttempts, k.Retry.Values, null, k.Delay,
                EnqueueOptionsResolver.UnwrapTransaction(options?.Transaction, _transactionUnwrapper, nameof(EnqueueOptions), nameof(options)));
            var gResults = await EnqueueResolvedBatchAsync(descriptor, gArgs, gKeys, gRunAt, gHeaders,
                batchOpts, options?.UniqueCooldown,
                options?.UniqueScope ?? UniqueKeyScope.Global,
                options?.UniqueCooldownTrigger ?? UniqueCooldownTrigger.OnSucceeded, span, ct);
            for (var j = 0; j < n; j++)
            {
                results[indices[j]] = gResults[j];
            }
        }

        return results;
    }

    private ValueTask<IReadOnlyList<EnqueueResult>> EnqueueCoreAsync(
        JobDescriptor descriptor, byte[][] argsUtf8, string?[] uniqueKeys, EnqueueOptions? options,
        byte[]?[]? headersUtf8, ProducerSpan span, CancellationToken ct)
    {
        var o = EnqueueOptionsResolver.Resolve(descriptor, options, _transactionUnwrapper);
        var runAt = new DateTime?[argsUtf8.Length];
        if (o.RunAtUtc is { } at)
        {
            Array.Fill(runAt, at);
        }

        if (headersUtf8 is null && SerializeHeadersUtf8(options?.Headers) is { } h)
        {
            EnqueueOptionsResolver.ValidateHeadersSize(h, MaxHeadersBytes);
            headersUtf8 = new byte[]?[argsUtf8.Length];
            Array.Fill(headersUtf8, h);
        }

        return EnqueueResolvedBatchAsync(descriptor, argsUtf8, uniqueKeys, runAt, headersUtf8, o,
            options?.UniqueCooldown, options?.UniqueScope ?? UniqueKeyScope.Global,
            options?.UniqueCooldownTrigger ?? UniqueCooldownTrigger.OnSucceeded, span, ct);
    }

    private async ValueTask<IReadOnlyList<EnqueueResult>> EnqueueResolvedBatchAsync(
        JobDescriptor descriptor, byte[][] argsUtf8, string?[] uniqueKeys, DateTime?[] runAt,
        byte[]?[]? headersUtf8, ResolvedEnqueue o, TimeSpan? uniqueCooldown, UniqueKeyScope uniqueScope,
        UniqueCooldownTrigger uniqueCooldownTrigger, ProducerSpan span, CancellationToken ct)
    {
        ReservedUniqueKeys.EnsureUserKeys(uniqueKeys);
        if (uniqueScope != UniqueKeyScope.Global)
        {
            var scoped = new string?[uniqueKeys.Length];
            for (var i = 0; i < uniqueKeys.Length; i++)
            {
                scoped[i] = EnqueueOptionsResolver.ScopeUniqueKey(uniqueKeys[i], uniqueScope, o.Queue, descriptor.Name);
            }

            uniqueKeys = scoped;
        }

        span.SetQueue(o.Queue);
        if (o.Transaction is not null)
        {
            await EnsureReadCommittedAsync(o.Transaction, ct);
        }

        var ids = new Guid[argsUtf8.Length];
        for (var i = 0; i < ids.Length; i++)
        {
            ids[i] = Guid.CreateVersion7();
        }

        var batch = new EnqueueBatch(descriptor.Name, o.Queue, o.Priority, o.MaxAttempts, o.RetryDelaysSeconds,
            span.TraceParent, o.Delay, ids, [], runAt, uniqueKeys)
        {
            ArgsUtf8 = argsUtf8,
            TraceState = span.TraceState,
            Baggage = span.Baggage,
            HeadersUtf8 = headersUtf8,
            UniqueCooldown = uniqueCooldown,
            UniqueCooldownTrigger = uniqueCooldownTrigger,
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
        var started = Stopwatch.GetTimestamp();
        using var span = ProducerSpan.Start(_instrumentation, "requeue", queue: null, jobType: null, messageCount: 1, recurringId: null);
        try
        {
            var (result, queue) = await _store.RequeueAsync(id.Value, ct);
            span.SetQueue(queue);
            if (result == RequeueResult.Requeued && queue is not null)
            {
                _wakeup.Signal(queue);
            }

            _metrics.EnqueueDuration(queue ?? "unknown", "requeue", Stopwatch.GetElapsedTime(started).TotalSeconds);
            return result;
        }
        catch (Exception e) { span.Fail(e, "requeue", _argsRedactor); _metrics.ClientError("requeue", e); throw; }
    }

    public ValueTask<JobInfo?> GetAsync(JobId id, CancellationToken ct = default) =>
        new(_store.GetJobAsync(id.Value, ct));

    public ValueTask<IReadOnlyList<JobInfo>> ListFailedAsync(FailedJobFilter? filter = null, CancellationToken ct = default) =>
        new(_store.ListFailedAsync(filter, ct));

    public async ValueTask<BulkRequeueResult> RequeueManyAsync(FailedJobFilter filter, CancellationToken ct = default)
    {
        var started = Stopwatch.GetTimestamp();
        using var span = ProducerSpan.Start(_instrumentation, "requeue_many", filter?.Queue, filter?.Type, messageCount: 1, recurringId: null);
        try
        {
            var (result, queues) = await _store.RequeueManyAsync(filter!, ct);
            foreach (var queue in queues)
            {
                _wakeup.Signal(queue);
            }

            _metrics.EnqueueDuration(filter?.Queue ?? "all", filter?.Type ?? "requeue_many", Stopwatch.GetElapsedTime(started).TotalSeconds);
            return result;
        }
        catch (Exception e) { span.Fail(e, filter?.Type ?? "requeue_many", _argsRedactor); _metrics.ClientError("requeue_many", e); throw; }
    }

    public ValueTask<bool> DeleteAsync(JobId id, CancellationToken ct = default) =>
        new(_store.DeleteJobAsync(id.Value, ct));

    public ValueTask<int> PurgeFailedAsync(FailedJobFilter? filter = null, int limit = 1000, CancellationToken ct = default) =>
        new(_store.PurgeFailedAsync(filter, limit, ct));

    public async ValueTask<bool> RescheduleAsync(JobId id, DateTimeOffset runAt, CancellationToken ct = default)
    {
        var updated = await _store.RescheduleAsync(id.Value, runAt.UtcDateTime, TimeSpan.Zero, ct);
        if (updated is { Ready: true, Queue: var queue })
        {
            _wakeup.Signal(queue);
        }

        return updated.HasValue;
    }

    public async ValueTask<bool> RescheduleAsync(JobId id, TimeSpan delay, CancellationToken ct = default)
    {
        var updated = await _store.RescheduleAsync(id.Value, runAtUtc: null, delay, ct);
        if (updated is { Ready: true, Queue: var queue })
        {
            _wakeup.Signal(queue);
        }

        return updated.HasValue;
    }

    public ValueTask<IReadOnlyList<JobInfo>> ListBatchJobsAsync(BatchId id, int limit = 100, JobId? after = null,
        CancellationToken ct = default) =>
        new(_store.ListBatchJobsAsync(id.Value, state: null, limit, after?.Value, ct));

    public ValueTask<IReadOnlyList<JobInfo>> ListBatchJobsAsync(BatchId id, JobState? state, int limit = 100, JobId? after = null,
        CancellationToken ct = default) =>
        new(_store.ListBatchJobsAsync(id.Value, state, limit, after?.Value, ct));

    public async ValueTask<BatchId> CreateOpenBatchAsync(BatchOptions? options = null, CancellationToken ct = default) =>
        new(await _store.CreateOpenBatchAsync(options?.Timeout, options?.ParentBatchId?.Value, ct));

    public ValueTask<bool> SealBatchAsync(BatchId batchId, CancellationToken ct = default) =>
        new(_store.SealBatchAsync(batchId.Value, ct));

    public async ValueTask<IReadOnlyList<JobId>> AddManyToBatchAsync<TArgs>(BatchId batchId, IReadOnlyList<TArgs> args,
        EnqueueOptions? options = null, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(args);
        if (options?.UniqueKey is not null)
        {
            throw new ArgumentException("EnqueueOptions.UniqueKey is not allowed for batch members: a conflict would change the batch total.", nameof(options));
        }

        if (args.Count == 0)
        {
            return [];
        }

        var (descriptor, typeInfo) = JobMetadataAccess.Get<TArgs>(_options?.JsonSerializerOptions, ref _typeInfoCache);
        var o = EnqueueOptionsResolver.Resolve(descriptor, options, _transactionUnwrapper);
        var maxBytes = _options?.MaxArgsBytes;
        var baseHeaders = SerializeHeadersUtf8(options?.Headers);
        EnqueueOptionsResolver.ValidateHeadersSize(baseHeaders, MaxHeadersBytes);

        if (o.Transaction is not null)
        {
            await EnsureReadCommittedAsync(o.Transaction, ct);
        }

        using var span = StartSpan(descriptor.Name, args.Count);
        try
        {
            span.SetQueue(o.Queue);
            var allIds = new JobId[args.Count];
            var wakeQueues = new HashSet<string>(StringComparer.Ordinal);

            for (var offset = 0; offset < args.Count; offset += BatchMemberChunkSize)
            {
                var count = Math.Min(BatchMemberChunkSize, args.Count - offset);
                var jobIds = new Guid[count];
                var argsUtf8 = new byte[count][];
                var runAt = new DateTime?[count];
                byte[]?[]? headersUtf8 = null;

                var chunkQueue = o.Queue;
                var chunkPriority = o.Priority;
                var chunkMaxAttempts = o.MaxAttempts;
                var chunkRetry = o.RetryDelaysSeconds;
                var chunkDelay = o.Delay;

                if (_filters.Count == 0)
                {
                    if (o.RunAtUtc is { } at)
                    {
                        Array.Fill(runAt, at);
                    }

                    if (baseHeaders is not null)
                    {
                        headersUtf8 = new byte[]?[count];
                        Array.Fill(headersUtf8, baseHeaders);
                    }

                    for (var i = 0; i < count; i++)
                    {
                        var serialized = JsonSerializer.SerializeToUtf8Bytes(args[offset + i], typeInfo);
                        if (maxBytes is { } limit && serialized.Length > limit)
                        {
                            throw new ArgumentException($"Job arguments exceed MaxArgsBytes ({limit} bytes).");
                        }

                        argsUtf8[i] = ProtectArgs(descriptor.Name, serialized);
                        jobIds[i] = Guid.CreateVersion7();
                    }

                    var (rows, activated) = await _store.AddManyToBatchAsync(
                        batchId.Value, descriptor.Name, chunkQueue, chunkPriority, chunkMaxAttempts, chunkRetry,
                        span.TraceParent, span.TraceState, span.Baggage, headersUtf8, chunkDelay,
                        jobIds, argsUtf8, runAt, o.Transaction, ct);
                    if (activated && o.Transaction is null)
                    {
                        wakeQueues.Add(chunkQueue);
                    }

                    for (var i = 0; i < count; i++)
                    {
                        allIds[offset + i] = new JobId(rows[i].Id ?? jobIds[i]);
                    }
                }
                else
                {
                    for (var i = 0; i < count; i++)
                    {
                        var serialized = JsonSerializer.SerializeToUtf8Bytes(args[offset + i], typeInfo);
                        if (maxBytes is { } limit && serialized.Length > limit)
                        {
                            throw new ArgumentException($"Job arguments exceed MaxArgsBytes ({limit} bytes).");
                        }

                        var context = new JobEnqueuingContext(
                            descriptor.Name, o.Queue, o.Priority,
                            options?.RunAt, options?.Delay, uniqueKey: null,
                            o.MaxAttempts, options?.RetryDelays, options?.Headers, ct);
                        var proceeded = false;
                        await RunFilterChainAsync(0, context, () =>
                        {
                            proceeded = true;
                            return new ValueTask<EnqueueResult>(default(EnqueueResult));
                        });
                        if (!proceeded)
                        {
                            throw new InvalidOperationException(
                                $"IEnqueueFilter skipped batch member '{descriptor.Name}'; batch members cannot be suppressed by a filter.");
                        }

                        if (!string.IsNullOrEmpty(context.UniqueKey))
                        {
                            throw new ArgumentException("EnqueueOptions.UniqueKey is not allowed for batch members: a conflict would change the batch total.", nameof(options));
                        }

                        var updatedOptions = new EnqueueOptions
                        {
                            Queue = context.Queue,
                            Priority = context.Priority,
                            RunAt = context.RunAt,
                            Delay = context.Delay,
                            MaxAttempts = context.MaxAttempts,
                            RetryDelays = context.RetryDelays,
                            Transaction = options?.Transaction,
                            Headers = context.HasHeaders ? (IReadOnlyDictionary<string, string>)context.Headers : null,
                        };
                        var resolved = EnqueueOptionsResolver.Resolve(descriptor, updatedOptions, _transactionUnwrapper);
                        var itemHeaders = SerializeHeadersUtf8(updatedOptions.Headers);
                        EnqueueOptionsResolver.ValidateHeadersSize(itemHeaders, MaxHeadersBytes);
                        var protectedArgs = ProtectArgs(descriptor.Name, serialized);
                        var id = Guid.CreateVersion7();
                        var (row, activated) = await _store.AddToBatchAsync(
                            batchId.Value, id, descriptor.Name, resolved.Queue, resolved.Priority, resolved.MaxAttempts,
                            resolved.RetryDelaysSeconds, span.TraceParent, span.TraceState, span.Baggage,
                            itemHeaders is null ? null : System.Text.Encoding.UTF8.GetString(itemHeaders),
                            resolved.Delay, System.Text.Encoding.UTF8.GetString(protectedArgs), resolved.RunAtUtc,
                            resolved.Transaction, ct);
                        if (activated && resolved.Transaction is null)
                        {
                            wakeQueues.Add(resolved.Queue);
                        }

                        allIds[offset + i] = new JobId(row.Id ?? id);
                    }
                }
            }

            foreach (var queue in wakeQueues)
            {
                _wakeup.Signal(queue);
            }

            _metrics.Enqueued(o.Queue, descriptor.Name, EnqueueResults.Created, allIds.Length);
            return allIds;
        }
        catch (Exception e) { span.Fail(e, descriptor.Name, _argsRedactor); _metrics.ClientError("add_many_to_batch", e); throw; }
    }

    public async ValueTask<EnqueueResult> AddToBatchAsync<TArgs>(BatchId batchId, TArgs args, EnqueueOptions? options = null,
        CancellationToken ct = default)
    {
        if (options?.UniqueKey is not null)
        {
            throw new ArgumentException("EnqueueOptions.UniqueKey is not allowed for batch members: a conflict would change the batch total.", nameof(options));
        }

        var (descriptor, typeInfo) = JobMetadataAccess.Get<TArgs>(_options?.JsonSerializerOptions, ref _typeInfoCache);
        var argsJson = JsonSerializer.Serialize(args, typeInfo);
        if (_options?.MaxArgsBytes is { } maxBytes && System.Text.Encoding.UTF8.GetByteCount(argsJson) > maxBytes)
        {
            throw new ArgumentException($"Job arguments exceed MaxArgsBytes ({maxBytes} bytes).");
        }

        var o = EnqueueOptionsResolver.Resolve(descriptor, options, _transactionUnwrapper);
        using var span = StartSpan(descriptor.Name, 1);
        try
        {
            if (_filters.Count == 0)
            {
                return await ExecuteAddToBatchAsync(batchId, descriptor, argsJson, o, options?.Headers, span, ct);
            }

            var context = new JobEnqueuingContext(
                descriptor.Name, o.Queue, o.Priority,
                options?.RunAt, options?.Delay, uniqueKey: null,
                o.MaxAttempts, options?.RetryDelays, options?.Headers, ct);

            return await RunFilterChainAsync(0, context, () =>
            {
                if (!string.IsNullOrEmpty(context.UniqueKey))
                {
                    throw new ArgumentException("EnqueueOptions.UniqueKey is not allowed for batch members: a conflict would change the batch total.", nameof(options));
                }

                var updatedOptions = new EnqueueOptions
                {
                    Queue = context.Queue,
                    Priority = context.Priority,
                    RunAt = context.RunAt,
                    Delay = context.Delay,
                    MaxAttempts = context.MaxAttempts,
                    RetryDelays = context.RetryDelays,
                    Transaction = options?.Transaction,
                    Headers = context.HasHeaders ? (IReadOnlyDictionary<string, string>)context.Headers : null,
                };
                var resolved = EnqueueOptionsResolver.Resolve(descriptor, updatedOptions, _transactionUnwrapper);
                return ExecuteAddToBatchAsync(batchId, descriptor, argsJson, resolved, updatedOptions.Headers, span, ct);
            });
        }
        catch (Exception e) { span.Fail(e, descriptor.Name, _argsRedactor); _metrics.ClientError("add_to_batch", e); throw; }
    }

    private async ValueTask<EnqueueResult> ExecuteAddToBatchAsync(
        BatchId batchId, JobDescriptor descriptor, string argsJson, ResolvedEnqueue o,
        IReadOnlyDictionary<string, string>? headers, ProducerSpan span, CancellationToken ct)
    {
        var headersUtf8 = SerializeHeadersUtf8(headers);
        EnqueueOptionsResolver.ValidateHeadersSize(headersUtf8, MaxHeadersBytes);
        var protectedArgs = _payloadProtector is null
            ? argsJson
            : System.Text.Encoding.UTF8.GetString(ProtectArgs(descriptor.Name, System.Text.Encoding.UTF8.GetBytes(argsJson)));

        if (o.Transaction is not null)
        {
            await EnsureReadCommittedAsync(o.Transaction, ct);
        }

        span.SetQueue(o.Queue);
        var id = Guid.CreateVersion7();
        var (row, activated) = await _store.AddToBatchAsync(
            batchId.Value, id, descriptor.Name, o.Queue, o.Priority, o.MaxAttempts, o.RetryDelaysSeconds,
            span.TraceParent, span.TraceState, span.Baggage,
            headersUtf8 is null ? null : System.Text.Encoding.UTF8.GetString(headersUtf8),
            o.Delay, protectedArgs, o.RunAtUtc, o.Transaction, ct);
        if (activated && o.Transaction is null)
        {
            _wakeup.Signal(o.Queue);
        }

        _metrics.Enqueued(o.Queue, descriptor.Name, row.Created ? EnqueueResults.Created : EnqueueResults.Duplicate, 1);
        return new EnqueueResult(row.Id is { } rid ? new JobId(rid) : null, row.Created);
    }

    public IWorkflow Workflow(WorkflowOptions? options = null)
    {
        if (options?.Timeout is { } timeout && timeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), timeout, "WorkflowOptions.Timeout must be positive.");
        }

        var transaction = EnqueueOptionsResolver.UnwrapTransaction(
            options?.Transaction, _transactionUnwrapper, nameof(WorkflowOptions), nameof(options));
        return new WorkflowBuilder(_store, _jobTypes, _wakeup, transaction, _instrumentation, _metrics,
            _options, options?.Timeout, _filters, _payloadProtector, _argsRedactor);
    }

    public ValueTask<BatchCancelResult> CancelBatchAsync(BatchId id, CancellationToken ct = default) =>
        new(_store.CancelBatchAsync(id.Value, ct));

    public ValueTask<BatchCancelResult> CancelBatchAsync(BatchId id, string? reason, CancellationToken ct = default) =>
        new(_store.CancelBatchAsync(id.Value, reason, ct));

    public ValueTask<BatchInfo?> GetBatchAsync(BatchId id, CancellationToken ct = default) =>
        new(_store.GetBatchAsync(id.Value, ct));
}
