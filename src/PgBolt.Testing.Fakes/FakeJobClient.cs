using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace PgBolt.Testing.Fakes;

/// <summary>Thread-safe, in-memory <see cref="IJobClient"/> for unit-testing without PostgreSQL.</summary>
public sealed class FakeJobClient : IJobClient
{
    private const string DefaultQueue = "default";
    private const int DefaultMaxAttempts = 10;
    private const string ReservedKeyPrefix = "pgbolt:";

    internal static readonly JsonElement EmptyJsonObject = CreateEmptyJsonObject();

    private readonly Lock _gate = new();
    private readonly TimeProvider _time;
    private readonly JsonSerializerOptions? _jsonOptions;
    private readonly IReadOnlyList<IEnqueueFilter> _filters;

    private readonly Dictionary<JobId, JobEntry> _jobs = [];
    private readonly List<JobId> _jobOrder = [];
    private readonly Dictionary<BatchId, BatchEntry> _batches = [];
    private readonly List<BatchId> _batchOrder = [];
    private readonly Dictionary<string, JobId> _activeUniqueKeys = new(StringComparer.Ordinal);
    private readonly Dictionary<string, DateTimeOffset> _uniqueCooldowns = new(StringComparer.Ordinal);

    /// <summary>Initializes a new <see cref="FakeJobClient"/> instance.</summary>
    /// <param name="time">Optional clock source; defaults to <see cref="TimeProvider.System"/>.</param>
    /// <param name="jsonOptions">Optional JSON serializer options overriding static job metadata.</param>
    /// <param name="enqueueFilters">Optional enqueue filters invoked for enqueued jobs, batch additions, and workflow steps.</param>
    public FakeJobClient(
        TimeProvider? time = null,
        JsonSerializerOptions? jsonOptions = null,
        IEnumerable<IEnqueueFilter>? enqueueFilters = null)
    {
        _time = time ?? TimeProvider.System;
        _jsonOptions = jsonOptions;
        _filters = enqueueFilters is null ? [] : enqueueFilters.ToArray();
    }

    /// <summary>Snapshots of all recorded jobs in insertion order.</summary>
    public IReadOnlyList<FakeJobRecord> Jobs
    {
        get
        {
            lock (_gate)
            {
                var result = new FakeJobRecord[_jobOrder.Count];
                for (var i = 0; i < _jobOrder.Count; i++)
                {
                    result[i] = _jobs[_jobOrder[i]].ToRecord();
                }

                return result;
            }
        }
    }

    /// <summary>Snapshots of all recorded batches in insertion order.</summary>
    public IReadOnlyList<FakeBatchRecord> Batches
    {
        get
        {
            lock (_gate)
            {
                var result = new FakeBatchRecord[_batchOrder.Count];
                for (var i = 0; i < _batchOrder.Count; i++)
                {
                    result[i] = _batches[_batchOrder[i]].ToRecord();
                }

                return result;
            }
        }
    }

    /// <summary>Returns arguments of all enqueued jobs matching <typeparamref name="TArgs"/>.</summary>
    /// <typeparam name="TArgs">Job argument payload type to match.</typeparam>
    /// <returns>Matching job argument instances in insertion order.</returns>
    public IReadOnlyList<TArgs> GetEnqueued<TArgs>()
    {
        var expectedName = JobMetadata<TArgs>.TryGet(out var descriptor, out _)
            ? descriptor.Name
            : typeof(TArgs).Name;
        var typeInfo = ResolveTypeInfo<TArgs>();
        lock (_gate)
        {
            var result = new List<TArgs>();
            foreach (var id in _jobOrder)
            {
                var entry = _jobs[id];
                if (entry.TypedArgs is TArgs typed)
                {
                    result.Add(typed);
                    continue;
                }

                if (entry.TypedArgs is null
                    && string.Equals(entry.Name, expectedName, StringComparison.Ordinal)
                    && typeInfo is not null
                    && entry.Args.ValueKind != JsonValueKind.Undefined)
                {
                    if (entry.Args.Deserialize(typeInfo) is TArgs deserialized)
                    {
                        result.Add(deserialized);
                    }
                }
            }

            return result;
        }
    }

    /// <inheritdoc />
    public ValueTask<EnqueueResult> EnqueueAsync<TArgs>(
        TArgs args,
        EnqueueOptions? options = null,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var (name, queue, maxAttempts, priority, defaultDelays, jsonArgs) = DescribeAndSerialize(args);
        var resolved = ResolveOptions(queue, maxAttempts, priority, defaultDelays, options, nameof(options));
        return EnqueueSingleAsync(name, jsonArgs, args, defaultDelays, resolved, options, ct);
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<EnqueueResult>> EnqueueManyAsync<TArgs>(
        IReadOnlyList<TArgs> args,
        EnqueueOptions? options = null,
        Func<TArgs, string?>? uniqueKeySelector = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(args);
        ct.ThrowIfCancellationRequested();

        // Validate options up front; reject unsupported batch-level uniqueness options before checking args.Count.
        ValidateOptions(options, nameof(options));
        if (options?.UniqueKey is not null)
        {
            throw new ArgumentException("EnqueueManyAsync does not support EnqueueOptions.UniqueKey; use uniqueKeySelector instead.", nameof(options));
        }

        if (options?.UniqueCooldown is { } cd && cd > TimeSpan.Zero)
        {
            throw new ArgumentException("EnqueueOptions.UniqueCooldown is not supported in EnqueueManyAsync; use EnqueueAsync.", nameof(options));
        }

        if (options?.UniqueConflict == UniqueConflictPolicy.Replace)
        {
            throw new ArgumentException("EnqueueOptions.UniqueConflict.Replace is not supported in EnqueueManyAsync; use EnqueueAsync.", nameof(options));
        }

        if (args.Count == 0)
        {
            return ValueTask.FromResult<IReadOnlyList<EnqueueResult>>([]);
        }

        // Prepare payloads and invoke user selector before taking the lock so exceptions leave state untouched.
        var prepared = new (string Name, JsonElement JsonArgs, TArgs Item, IReadOnlyList<TimeSpan>? DefaultDelays, ResolvedEnqueue Resolved, string? UniqueKey)[args.Count];
        for (var i = 0; i < args.Count; i++)
        {
            ct.ThrowIfCancellationRequested();
            var item = args[i];
            var (name, queue, maxAttempts, priority, defaultDelays, jsonArgs) = DescribeAndSerialize(item);
            var resolved = ResolveOptions(queue, maxAttempts, priority, defaultDelays, options, nameof(options));
            var uniqueKey = uniqueKeySelector?.Invoke(item);
            ValidateUniqueKey(uniqueKey, nameof(uniqueKeySelector));
            prepared[i] = (name, jsonArgs, item, defaultDelays, resolved, uniqueKey);
        }

        if (_filters.Count == 0)
        {
            var results = new EnqueueResult[args.Count];
            lock (_gate)
            {
                for (var i = 0; i < prepared.Length; i++)
                {
                    var p = prepared[i];
                    results[i] = EnqueueCoreUnlocked(p.Name, p.JsonArgs, p.Item, p.Resolved, p.UniqueKey, batch: null);
                }
            }

            return ValueTask.FromResult<IReadOnlyList<EnqueueResult>>(results);
        }

        return EnqueueManyFilteredAsync(prepared, options, ct);
    }

    /// <inheritdoc />
    public ValueTask<EnqueueResult> EnqueueAsync(
        string jobName,
        JsonElement args,
        EnqueueOptions? options = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(jobName);
        ct.ThrowIfCancellationRequested();

        var resolved = ResolveOptions(DefaultQueue, DefaultMaxAttempts, defaultPriority: 0, defaultDelays: null, options, nameof(options));
        var clonedArgs = CloneElement(args);
        return EnqueueSingleAsync(jobName, clonedArgs, typedArgs: null, defaultDelays: null, resolved, options, ct);
    }

    /// <inheritdoc />
    public ValueTask<CancelResult> CancelAsync(JobId id, string? reason = null, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_jobs.TryGetValue(id, out var job))
            {
                return ValueTask.FromResult(CancelResult.NotFound);
            }

            if (IsTerminal(job.State))
            {
                return ValueTask.FromResult(CancelResult.AlreadyFinished);
            }

            var now = _time.GetUtcNow();
            if (job.State == JobState.Processing)
            {
                job.CancellationRequested = true;
                job.CancelReason = reason;
                return ValueTask.FromResult(CancelResult.CancellationRequested);
            }

            CancelJobUnlocked(job, reason, now);
            return ValueTask.FromResult(CancelResult.Cancelled);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> TriggerAsync(JobId id, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_jobs.TryGetValue(id, out var job))
            {
                return ValueTask.FromResult(false);
            }

            if (job.State != JobState.Scheduled)
            {
                return ValueTask.FromResult(false);
            }

            var now = _time.GetUtcNow();
            job.State = JobState.Enqueued;
            job.RunAt = now;
            job.Events.Add(new JobEventInfo(JobEventKind.Triggered, now, null, job.Attempt, null, null));
            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public ValueTask<RequeueResult> RequeueAsync(JobId id, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_jobs.TryGetValue(id, out var job))
            {
                return ValueTask.FromResult(RequeueResult.NotFound);
            }

            var result = TryRequeueUnlocked(job, _time.GetUtcNow());
            return ValueTask.FromResult(result);
        }
    }

    /// <inheritdoc />
    public ValueTask<JobInfo?> GetAsync(JobId id, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(_jobs.TryGetValue(id, out var job) ? job.ToRecord().ToJobInfo() : null);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<JobInfo>> ListFailedAsync(FailedJobFilter? filter = null, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var effective = filter ?? new FailedJobFilter();
        lock (_gate)
        {
            var matched = SelectFailedUnlocked(effective);
            var result = new JobInfo[matched.Count];
            for (var i = 0; i < matched.Count; i++)
            {
                result[i] = matched[i].ToRecord().ToJobInfo();
            }

            return ValueTask.FromResult<IReadOnlyList<JobInfo>>(result);
        }
    }

    /// <inheritdoc />
    public ValueTask<BulkRequeueResult> RequeueManyAsync(FailedJobFilter filter, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(filter);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var now = _time.GetUtcNow();
            var matched = SelectFailedUnlocked(filter);
            var requeued = 0;
            var skipped = 0;

            foreach (var job in matched)
            {
                if (TryRequeueUnlocked(job, now) == RequeueResult.Requeued)
                {
                    requeued++;
                }
                else
                {
                    skipped++;
                }
            }

            return ValueTask.FromResult(new BulkRequeueResult(requeued, skipped));
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> DeleteAsync(JobId id, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_jobs.TryGetValue(id, out var job) || !IsTerminal(job.State))
            {
                return ValueTask.FromResult(false);
            }

            RemoveJobUnlocked(job);
            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public ValueTask<int> PurgeFailedAsync(FailedJobFilter? filter = null, int limit = 1000, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var effective = (filter ?? new FailedJobFilter()) with { Limit = limit };
        lock (_gate)
        {
            var matched = SelectFailedUnlocked(effective);
            foreach (var job in matched)
            {
                RemoveJobUnlocked(job);
            }

            return ValueTask.FromResult(matched.Count);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> RescheduleAsync(JobId id, DateTimeOffset runAt, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(RescheduleUnlocked(id, runAt, _time.GetUtcNow()));
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> RescheduleAsync(JobId id, TimeSpan delay, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (delay < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(delay), delay, "Delay must be non-negative.");
        }

        lock (_gate)
        {
            var now = _time.GetUtcNow();
            return ValueTask.FromResult(RescheduleUnlocked(id, now + delay, now));
        }
    }

    /// <inheritdoc />
    public ValueTask<BatchId> CreateOpenBatchAsync(BatchOptions? options = null, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (options?.Timeout is { } timeout && timeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "BatchOptions.Timeout must be positive.");
        }

        lock (_gate)
        {
            BatchEntry? parentBatch = null;
            if (options?.ParentBatchId is { } parentBatchId)
            {
                if (!_batches.TryGetValue(parentBatchId, out parentBatch))
                {
                    throw new ParentNotFoundException(parentBatchId.Value);
                }

                if (parentBatch.CancellationRequested)
                {
                    throw new InvalidOperationException($"Cannot create nested batch in '{parentBatchId}' because cancellation has been requested.");
                }

                if (IsBatchTerminal(parentBatch.State))
                {
                    throw new InvalidOperationException($"Cannot create nested batch in '{parentBatchId}' in state {parentBatch.State}.");
                }
            }

            var now = _time.GetUtcNow();
            var batch = new BatchEntry(
                BatchId.New(),
                BatchState.Building,
                total: 0,
                outerBatchId: options?.ParentBatchId,
                parentId: null,
                parentBatchId: null,
                condition: null,
                now,
                options?.Timeout);

            _batches.Add(batch.Id, batch);
            _batchOrder.Add(batch.Id);

            if (parentBatch is not null)
            {
                RecomputeBatchChainUnlocked(parentBatch, now);
            }

            return ValueTask.FromResult(batch.Id);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> SealBatchAsync(BatchId batchId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_batches.TryGetValue(batchId, out var batch) || batch.State != BatchState.Building)
            {
                return ValueTask.FromResult(false);
            }

            var now = _time.GetUtcNow();
            batch.State = BatchState.Active;

            if (batch.Total == 0)
            {
                batch.State = batch.CancellationRequested ? BatchState.Cancelled : BatchState.Succeeded;
                batch.FinishedAt = now;
                ResolveContinuationsForBatchUnlocked(batch, now);
                if (batch.OuterBatchId is { } outerId && _batches.TryGetValue(outerId, out var outer))
                {
                    RecomputeBatchUnlocked(outer, now);
                }
            }
            else
            {
                RecomputeBatchUnlocked(batch, now);
            }

            return ValueTask.FromResult(true);
        }
    }

    /// <inheritdoc />
    public IWorkflow Workflow(WorkflowOptions? options = null)
    {
        if (options?.Timeout is { } timeout && timeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "WorkflowOptions.Timeout must be positive.");
        }

        return new FakeWorkflow(this, options);
    }

    /// <inheritdoc />
    public ValueTask<BatchCancelResult> CancelBatchAsync(BatchId id, CancellationToken ct = default) =>
        CancelBatchAsync(id, reason: null, ct);

    /// <inheritdoc />
    public ValueTask<BatchCancelResult> CancelBatchAsync(BatchId id, string? reason, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_batches.TryGetValue(id, out var batch))
            {
                return ValueTask.FromResult(BatchCancelResult.NotFound);
            }

            if (IsBatchTerminal(batch.State))
            {
                return ValueTask.FromResult(BatchCancelResult.AlreadyFinished);
            }

            if (batch.CancellationRequested)
            {
                return ValueTask.FromResult(BatchCancelResult.CancellationRequested);
            }

            CancelBatchUnlocked(batch, reason, _time.GetUtcNow());
            return ValueTask.FromResult(BatchCancelResult.CancellationRequested);
        }
    }

    /// <inheritdoc />
    public ValueTask<BatchInfo?> GetBatchAsync(BatchId id, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(_batches.TryGetValue(id, out var batch) ? batch.ToRecord().ToBatchInfo() : null);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<JobInfo>> ListBatchJobsAsync(
        BatchId id,
        int limit = 100,
        JobId? after = null,
        CancellationToken ct = default) =>
        ListBatchJobsAsync(id, state: null, limit, after, ct);

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<JobInfo>> ListBatchJobsAsync(
        BatchId id,
        JobState? state,
        int limit = 100,
        JobId? after = null,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var take = Math.Max(0, limit);
        lock (_gate)
        {
            var matched = new List<JobEntry>();
            foreach (var job in _jobs.Values)
            {
                if (job.BatchId != id)
                {
                    continue;
                }

                if (state is { } filterState && job.State != filterState)
                {
                    continue;
                }

                if (after is { } cursor && job.Id.CompareTo(cursor) <= 0)
                {
                    continue;
                }

                matched.Add(job);
            }

            matched.Sort(static (left, right) => left.Id.CompareTo(right.Id));
            var count = Math.Min(take, matched.Count);
            var result = new JobInfo[count];
            for (var i = 0; i < count; i++)
            {
                result[i] = matched[i].ToRecord().ToJobInfo();
            }

            return ValueTask.FromResult<IReadOnlyList<JobInfo>>(result);
        }
    }

    /// <inheritdoc />
    public ValueTask<EnqueueResult> AddToBatchAsync<TArgs>(
        BatchId batchId,
        TArgs args,
        EnqueueOptions? options = null,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (options?.UniqueKey is not null)
        {
            throw new ArgumentException("EnqueueOptions.UniqueKey is not allowed for batch members: a conflict would change the batch total.", nameof(options));
        }

        var (name, queue, maxAttempts, priority, defaultDelays, jsonArgs) = DescribeAndSerialize(args);
        var resolved = ResolveOptions(queue, maxAttempts, priority, defaultDelays, options, nameof(options));

        if (_filters.Count == 0)
        {
            return ValueTask.FromResult(AddToBatchCore(batchId, name, jsonArgs, args, resolved));
        }

        var context = CreateFilterContext(name, resolved, options, uniqueKey: null, ct);
        return RunFilterChainAsync(0, context, () =>
        {
            if (context.UniqueKey is not null)
            {
                throw new ArgumentException("EnqueueOptions.UniqueKey is not allowed for batch members: a conflict would change the batch total.", nameof(options));
            }

            var updated = ResolveFromFilterContext(context, defaultDelays, options);
            return ValueTask.FromResult(AddToBatchCore(batchId, name, jsonArgs, args, updated));
        });
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<JobId>> AddManyToBatchAsync<TArgs>(
        BatchId batchId,
        IReadOnlyList<TArgs> args,
        EnqueueOptions? options = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(args);
        ct.ThrowIfCancellationRequested();

        ValidateOptions(options, nameof(options));
        if (options?.UniqueKey is not null)
        {
            throw new ArgumentException("EnqueueOptions.UniqueKey is not allowed for batch members: a conflict would change the batch total.", nameof(options));
        }

        if (args.Count == 0)
        {
            return ValueTask.FromResult<IReadOnlyList<JobId>>([]);
        }

        var prepared = new (string Name, JsonElement JsonArgs, TArgs Item, IReadOnlyList<TimeSpan>? DefaultDelays, ResolvedEnqueue Resolved)[args.Count];
        for (var i = 0; i < args.Count; i++)
        {
            ct.ThrowIfCancellationRequested();
            var item = args[i];
            var (name, queue, maxAttempts, priority, defaultDelays, jsonArgs) = DescribeAndSerialize(item);
            var resolved = ResolveOptions(queue, maxAttempts, priority, defaultDelays, options, nameof(options));
            prepared[i] = (name, jsonArgs, item, defaultDelays, resolved);
        }

        if (_filters.Count == 0)
        {
            lock (_gate)
            {
                var batch = RequireWritableBatchUnlocked(batchId);
                var ids = new JobId[prepared.Length];
                for (var i = 0; i < prepared.Length; i++)
                {
                    var p = prepared[i];
                    ids[i] = EnqueueCoreUnlocked(p.Name, p.JsonArgs, p.Item, p.Resolved, uniqueKey: null, batch).Id!.Value;
                }

                return ValueTask.FromResult<IReadOnlyList<JobId>>(ids);
            }
        }

        return AddManyToBatchFilteredAsync(batchId, prepared, options, ct);
    }

    /// <summary>Transitions a non-terminal job to <see cref="JobState.Processing"/> for cancellation/replace tests.</summary>
    /// <param name="id">Identifier of the job to transition.</param>
    /// <returns>True if the job transitioned to <see cref="JobState.Processing"/>; otherwise false.</returns>
    public bool MarkProcessing(JobId id)
    {
        lock (_gate)
        {
            if (!_jobs.TryGetValue(id, out var job))
            {
                return false;
            }

            if (job.State is not (JobState.Scheduled or JobState.Enqueued))
            {
                return false;
            }

            job.State = JobState.Processing;
            job.StartedAt = _time.GetUtcNow();
            job.Attempt++;
            return true;
        }
    }

    /// <summary>Marks a job as <see cref="JobState.Succeeded"/>, updating unique cooldowns, batches, and continuations.</summary>
    /// <param name="id">Identifier of the job to mark succeeded.</param>
    /// <returns>True if the job transitioned to <see cref="JobState.Succeeded"/>; otherwise false.</returns>
    public bool MarkSucceeded(JobId id)
    {
        lock (_gate)
        {
            if (!_jobs.TryGetValue(id, out var job) || IsTerminal(job.State))
            {
                return false;
            }

            var now = _time.GetUtcNow();
            job.State = JobState.Succeeded;
            job.FinishedAt = now;
            if (job.Attempt == 0)
            {
                job.Attempt = 1;
            }

            ReleaseUniqueKeyUnlocked(job, now);
            PropagateJobOutcomeUnlocked(job, now);
            return true;
        }
    }

    /// <summary>Marks a job as <see cref="JobState.Failed"/>, updating unique cooldowns, batches, and continuations.</summary>
    /// <param name="id">Identifier of the job to mark failed.</param>
    /// <param name="error">Optional error message recorded on the failure event.</param>
    /// <returns>True if the job transitioned to <see cref="JobState.Failed"/>; otherwise false.</returns>
    public bool MarkFailed(JobId id, string? error = null)
    {
        lock (_gate)
        {
            if (!_jobs.TryGetValue(id, out var job) || IsTerminal(job.State))
            {
                return false;
            }

            var now = _time.GetUtcNow();
            job.State = JobState.Failed;
            job.FinishedAt = now;
            job.LastError = error;
            if (job.Attempt == 0)
            {
                job.Attempt = 1;
            }

            job.Events.Add(new JobEventInfo(JobEventKind.Failed, now, null, job.Attempt, error, error));
            ReleaseUniqueKeyUnlocked(job, now);
            PropagateJobOutcomeUnlocked(job, now);
            return true;
        }
    }

    /// <summary>Clears all jobs, batches, unique keys, and cooldowns.</summary>
    public void Clear()
    {
        lock (_gate)
        {
            _jobs.Clear();
            _jobOrder.Clear();
            _batches.Clear();
            _batchOrder.Clear();
            _activeUniqueKeys.Clear();
            _uniqueCooldowns.Clear();
        }
    }

    internal IReadOnlyList<IEnqueueFilter> EnqueueFilters => _filters;

    internal WorkflowResult CommitWorkflow(FakeWorkflowPlan plan)
    {
        lock (_gate)
        {
            var now = _time.GetUtcNow();

            // Validate external After(...) parents before mutating any state.
            foreach (var parentId in plan.ExternalJobParents)
            {
                if (!_jobs.ContainsKey(parentId))
                {
                    throw new ParentNotFoundException(parentId.Value);
                }
            }

            foreach (var parentBatchId in plan.ExternalBatchParents)
            {
                if (!_batches.ContainsKey(parentBatchId))
                {
                    throw new ParentNotFoundException(parentBatchId.Value);
                }
            }

            // Validate unique keys against active keys, active cooldowns, and sibling workflow steps before mutating state.
            var graphKeys = new HashSet<string>(StringComparer.Ordinal);
            var replacements = new Dictionary<int, JobEntry>();
            for (var i = 0; i < plan.Jobs.Count; i++)
            {
                var jobStep = plan.Jobs[i];
                if (jobStep.UniqueKey is not { } key)
                {
                    continue;
                }

                var scopedKey = BuildScopedKey(key, UniqueKeyScope.Global, jobStep.Queue, jobStep.Name);
                if (!graphKeys.Add(scopedKey))
                {
                    throw new UniqueKeyConflictException(key, existingId: null);
                }

                if (IsCooldownActiveUnlocked(scopedKey, now))
                {
                    throw new UniqueKeyConflictException(key, existingId: null);
                }

                if (_activeUniqueKeys.TryGetValue(scopedKey, out var existingId))
                {
                    if (jobStep.UniqueConflict == UniqueConflictPolicy.Replace
                        && _jobs.TryGetValue(existingId, out var existing)
                        && existing.State is JobState.Scheduled or JobState.Enqueued
                        && string.Equals(existing.Name, jobStep.Name, StringComparison.Ordinal))
                    {
                        replacements.Add(i, existing);
                        continue;
                    }

                    throw new UniqueKeyConflictException(key, existingId);
                }
            }

            var jobIds = new JobId[plan.Jobs.Count];
            var batchIds = new BatchId[plan.Batches.Count];

            for (var i = 0; i < plan.Batches.Count; i++)
            {
                var spec = plan.Batches[i];
                var batch = new BatchEntry(
                    spec.Id,
                    spec.InitialState,
                    spec.Total,
                    spec.OuterBatchId,
                    spec.ParentId,
                    spec.ParentBatchId,
                    spec.Condition,
                    now,
                    spec.Timeout);
                _batches.Add(batch.Id, batch);
                _batchOrder.Add(batch.Id);
                batchIds[i] = batch.Id;
            }

            for (var i = 0; i < plan.Jobs.Count; i++)
            {
                var spec = plan.Jobs[i];
                var runAt = spec.InitialState == JobState.Awaiting
                    ? (DateTimeOffset?)null
                    : spec.RunAt ?? (spec.Delay.HasValue ? now + spec.Delay.Value : now);
                var state = spec.InitialState == JobState.Awaiting
                    ? JobState.Awaiting
                    : runAt > now ? JobState.Scheduled : JobState.Enqueued;

                if (replacements.TryGetValue(i, out var existing))
                {
                    existing.Queue = spec.Queue;
                    existing.Priority = spec.Priority;
                    existing.MaxAttempts = spec.MaxAttempts;
                    existing.RetryDelays = spec.RetryDelays;
                    existing.RunAt = runAt;
                    existing.State = state;
                    existing.Args = spec.Args;
                    existing.TypedArgs = spec.TypedArgs;
                    existing.Headers = spec.Headers;
                    existing.UniqueCooldown = spec.UniqueCooldown;
                    existing.UniqueCooldownTrigger = UniqueCooldownTrigger.OnSucceeded;
                    jobIds[i] = existing.Id;
                    continue;
                }

                var scopedKey = spec.UniqueKey is { } key
                    ? BuildScopedKey(key, UniqueKeyScope.Global, spec.Queue, spec.Name)
                    : null;
                var entry = new JobEntry(
                    spec.Id,
                    spec.Name,
                    spec.Queue,
                    spec.Priority,
                    state,
                    spec.MaxAttempts,
                    spec.RetryDelays,
                    now,
                    runAt,
                    spec.UniqueKey,
                    scopedKey,
                    UniqueKeyScope.Global,
                    spec.UniqueCooldown,
                    UniqueCooldownTrigger.OnSucceeded,
                    spec.Args,
                    spec.TypedArgs,
                    spec.Headers,
                    spec.ParentId,
                    spec.ParentBatchId,
                    spec.BatchId,
                    spec.Continuation);

                _jobs.Add(entry.Id, entry);
                _jobOrder.Add(entry.Id);
                if (scopedKey is not null)
                {
                    _activeUniqueKeys[scopedKey] = entry.Id;
                }

                jobIds[i] = entry.Id;
            }

            // Recompute exact batch totals (including continuations created inside batch scopes).
            foreach (var batchId in batchIds)
            {
                RecomputeBatchUnlocked(_batches[batchId], now);
            }

            // Re-evaluate already-terminal external parents so continuations activate or cancel immediately.
            foreach (var parentId in plan.ExternalJobParents)
            {
                var parent = _jobs[parentId];
                if (IsTerminal(parent.State))
                {
                    ResolveContinuationsForJobUnlocked(parent, now);
                }
            }

            foreach (var parentBatchId in plan.ExternalBatchParents)
            {
                var parentBatch = _batches[parentBatchId];
                if (IsBatchTerminal(parentBatch.State))
                {
                    ResolveContinuationsForBatchUnlocked(parentBatch, now);
                }
            }

            return new WorkflowResult(jobIds, batchIds);
        }
    }

    internal (string Name, string Queue, int MaxAttempts, short Priority, IReadOnlyList<TimeSpan>? DefaultDelays, JsonElement JsonArgs)
        DescribeAndSerialize<TArgs>(TArgs args)
    {
        var typeInfo = ResolveTypeInfo<TArgs>();
        var jsonArgs = SerializeWithTypeInfo(args, typeInfo);
        if (JobMetadata<TArgs>.TryGet(out var descriptor, out _))
        {
            return (descriptor.Name, descriptor.Queue, descriptor.MaxAttempts, descriptor.Priority, ToTimeSpanList(descriptor.RetryDelaysSeconds), jsonArgs);
        }

        return (typeof(TArgs).Name, DefaultQueue, DefaultMaxAttempts, 0, null, jsonArgs);
    }

    private ValueTask<EnqueueResult> EnqueueSingleAsync(
        string name,
        JsonElement jsonArgs,
        object? typedArgs,
        IReadOnlyList<TimeSpan>? defaultDelays,
        ResolvedEnqueue resolved,
        EnqueueOptions? options,
        CancellationToken ct)
    {
        if (_filters.Count == 0)
        {
            return ValueTask.FromResult(EnqueueCore(name, jsonArgs, typedArgs, resolved, options?.UniqueKey, batch: null));
        }

        var context = CreateFilterContext(name, resolved, options, options?.UniqueKey, ct);
        return RunFilterChainAsync(0, context, () =>
        {
            var updated = ResolveFromFilterContext(context, defaultDelays, options);
            return ValueTask.FromResult(EnqueueCore(name, jsonArgs, typedArgs, updated, context.UniqueKey, batch: null));
        });
    }

    private async ValueTask<IReadOnlyList<EnqueueResult>> EnqueueManyFilteredAsync<TArgs>(
        (string Name, JsonElement JsonArgs, TArgs Item, IReadOnlyList<TimeSpan>? DefaultDelays, ResolvedEnqueue Resolved, string? UniqueKey)[] prepared,
        EnqueueOptions? options,
        CancellationToken ct)
    {
        var results = new EnqueueResult[prepared.Length];
        for (var i = 0; i < prepared.Length; i++)
        {
            var p = prepared[i];
            var context = CreateFilterContext(p.Name, p.Resolved, options, p.UniqueKey, ct);
            results[i] = await RunFilterChainAsync(0, context, () =>
            {
                var updated = ResolveFromFilterContext(context, p.DefaultDelays, options);
                return ValueTask.FromResult(EnqueueCore(p.Name, p.JsonArgs, p.Item, updated, context.UniqueKey, batch: null));
            }).ConfigureAwait(false);
        }

        return results;
    }

    private async ValueTask<IReadOnlyList<JobId>> AddManyToBatchFilteredAsync<TArgs>(
        BatchId batchId,
        (string Name, JsonElement JsonArgs, TArgs Item, IReadOnlyList<TimeSpan>? DefaultDelays, ResolvedEnqueue Resolved)[] prepared,
        EnqueueOptions? options,
        CancellationToken ct)
    {
        var resolvedItems = new (string Name, JsonElement JsonArgs, TArgs Item, ResolvedEnqueue Resolved)[prepared.Length];
        for (var i = 0; i < prepared.Length; i++)
        {
            var p = prepared[i];
            var context = CreateFilterContext(p.Name, p.Resolved, options, uniqueKey: null, ct);
            var proceeded = false;
            var updated = p.Resolved;
            await RunFilterChainAsync(0, context, () =>
            {
                proceeded = true;
                if (context.UniqueKey is not null)
                {
                    throw new ArgumentException("EnqueueOptions.UniqueKey is not allowed for batch members: a conflict would change the batch total.", nameof(options));
                }

                updated = ResolveFromFilterContext(context, p.DefaultDelays, options);
                return ValueTask.FromResult(new EnqueueResult(Id: null, Created: true));
            }).ConfigureAwait(false);

            if (!proceeded)
            {
                throw new InvalidOperationException(
                    $"IEnqueueFilter skipped batch member '{p.Name}'; batch members cannot be suppressed by a filter.");
            }

            resolvedItems[i] = (p.Name, p.JsonArgs, p.Item, updated);
        }

        lock (_gate)
        {
            var batch = RequireWritableBatchUnlocked(batchId);
            var ids = new JobId[resolvedItems.Length];
            for (var i = 0; i < resolvedItems.Length; i++)
            {
                var item = resolvedItems[i];
                ids[i] = EnqueueCoreUnlocked(item.Name, item.JsonArgs, item.Item, item.Resolved, uniqueKey: null, batch).Id!.Value;
            }

            return ids;
        }
    }

    private BatchEntry RequireWritableBatchUnlocked(BatchId batchId)
    {
        if (!_batches.TryGetValue(batchId, out var batch))
        {
            throw new ParentNotFoundException(batchId.Value);
        }

        if (batch.CancellationRequested)
        {
            throw new InvalidOperationException($"Cannot add jobs to batch '{batchId}' because cancellation has been requested.");
        }

        if (IsBatchTerminal(batch.State))
        {
            throw new InvalidOperationException($"Cannot add jobs to batch '{batchId}' in state {batch.State}.");
        }

        return batch;
    }

    private EnqueueResult AddToBatchCore(
        BatchId batchId,
        string name,
        JsonElement jsonArgs,
        object? typedArgs,
        ResolvedEnqueue resolved)
    {
        lock (_gate)
        {
            var batch = RequireWritableBatchUnlocked(batchId);
            return EnqueueCoreUnlocked(name, jsonArgs, typedArgs, resolved, uniqueKey: null, batch);
        }
    }

    internal ValueTask<EnqueueResult> RunFilterChainAsync(int index, JobEnqueuingContext context, JobEnqueueDelegate terminal)
    {
        if (index >= _filters.Count)
        {
            return terminal();
        }

        var filter = _filters[index];
        return filter.InvokeAsync(context, () => RunFilterChainAsync(index + 1, context, terminal));
    }

    private static JobEnqueuingContext CreateFilterContext(
        string name,
        ResolvedEnqueue resolved,
        EnqueueOptions? options,
        string? uniqueKey,
        CancellationToken ct) =>
        new(
            name,
            resolved.Queue,
            resolved.Priority,
            options?.RunAt,
            options?.Delay,
            uniqueKey,
            resolved.MaxAttempts,
            options?.RetryDelays ?? resolved.RetryDelays,
            options?.Headers,
            ct);

    private static ResolvedEnqueue ResolveFromFilterContext(
        JobEnqueuingContext context,
        IReadOnlyList<TimeSpan>? defaultDelays,
        EnqueueOptions? originalOptions)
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
            Transaction = originalOptions?.Transaction,
            Headers = context.HasHeaders ? (IReadOnlyDictionary<string, string>)context.Headers : null,
            UniqueConflict = originalOptions?.UniqueConflict ?? UniqueConflictPolicy.Skip,
            UniqueCooldown = originalOptions?.UniqueCooldown,
            UniqueScope = originalOptions?.UniqueScope ?? UniqueKeyScope.Global,
            UniqueCooldownTrigger = originalOptions?.UniqueCooldownTrigger ?? UniqueCooldownTrigger.OnSucceeded,
        };

        return ResolveOptions(DefaultQueue, DefaultMaxAttempts, defaultPriority: 0, defaultDelays, updatedOptions, "options");
    }

    private EnqueueResult EnqueueCore(
        string name,
        JsonElement jsonArgs,
        object? typedArgs,
        ResolvedEnqueue resolved,
        string? uniqueKey,
        BatchEntry? batch)
    {
        lock (_gate)
        {
            return EnqueueCoreUnlocked(name, jsonArgs, typedArgs, resolved, uniqueKey, batch);
        }
    }

    private EnqueueResult EnqueueCoreUnlocked(
        string name,
        JsonElement jsonArgs,
        object? typedArgs,
        ResolvedEnqueue resolved,
        string? uniqueKey,
        BatchEntry? batch)
    {
        var now = _time.GetUtcNow();
        var runAt = resolved.RunAt ?? (resolved.Delay.HasValue ? now + resolved.Delay.Value : now);
        var state = batch?.State == BatchState.Awaiting
            ? JobState.Awaiting
            : runAt > now ? JobState.Scheduled : JobState.Enqueued;

        if (uniqueKey is not null)
        {
            var scopedKey = BuildScopedKey(uniqueKey, resolved.UniqueScope, resolved.Queue, name);
            if (IsCooldownActiveUnlocked(scopedKey, now))
            {
                return new EnqueueResult(Id: null, Created: false, Replaced: false);
            }

            if (_activeUniqueKeys.TryGetValue(scopedKey, out var existingId) && _jobs.TryGetValue(existingId, out var existing))
            {
                // Match PgBoltStore.ReplaceUniqueTemplate: replace only when the existing job is unclaimed and has the same job type.
                if (resolved.UniqueConflict == UniqueConflictPolicy.Replace
                    && existing.State is JobState.Scheduled or JobState.Enqueued
                    && string.Equals(existing.Name, name, StringComparison.Ordinal))
                {
                    existing.Queue = resolved.Queue;
                    existing.Priority = resolved.Priority;
                    existing.MaxAttempts = resolved.MaxAttempts;
                    existing.RetryDelays = resolved.RetryDelays;
                    existing.RunAt = runAt;
                    existing.State = runAt > now ? JobState.Scheduled : JobState.Enqueued;
                    existing.Args = jsonArgs;
                    existing.TypedArgs = typedArgs;
                    existing.Headers = resolved.Headers;
                    existing.UniqueCooldown = resolved.UniqueCooldown;
                    existing.UniqueCooldownTrigger = resolved.UniqueCooldownTrigger;
                    return new EnqueueResult(existingId, Created: false, Replaced: true);
                }

                return new EnqueueResult(existingId, Created: false, Replaced: false);
            }
        }

        var jobId = JobId.New();
        var entryScopedKey = uniqueKey is not null
            ? BuildScopedKey(uniqueKey, resolved.UniqueScope, resolved.Queue, name)
            : null;
        var entry = new JobEntry(
            jobId,
            name,
            resolved.Queue,
            resolved.Priority,
            state,
            resolved.MaxAttempts,
            resolved.RetryDelays,
            now,
            state == JobState.Awaiting ? null : runAt,
            uniqueKey,
            entryScopedKey,
            resolved.UniqueScope,
            resolved.UniqueCooldown,
            resolved.UniqueCooldownTrigger,
            jsonArgs,
            typedArgs,
            resolved.Headers,
            parentId: null,
            parentBatchId: null,
            batch?.Id,
            continuation: null);

        _jobs.Add(jobId, entry);
        _jobOrder.Add(jobId);

        if (entryScopedKey is not null)
        {
            _activeUniqueKeys[entryScopedKey] = jobId;
        }

        if (batch is not null)
        {
            batch.Total++;
            RecomputeBatchChainUnlocked(batch, now);
        }

        return new EnqueueResult(jobId, Created: true, Replaced: false);
    }

    private void RemoveJobUnlocked(JobEntry job)
    {
        _jobs.Remove(job.Id);
        _jobOrder.Remove(job.Id);
        if (job.ScopedUniqueKey is { } scopedKey
            && _activeUniqueKeys.TryGetValue(scopedKey, out var holder)
            && holder == job.Id)
        {
            _activeUniqueKeys.Remove(scopedKey);
        }
    }

    private bool RescheduleUnlocked(JobId id, DateTimeOffset runAt, DateTimeOffset now)
    {
        if (!_jobs.TryGetValue(id, out var job) || job.State != JobState.Scheduled)
        {
            return false;
        }

        job.RunAt = runAt;
        job.State = runAt <= now ? JobState.Enqueued : JobState.Scheduled;
        return true;
    }

    private RequeueResult TryRequeueUnlocked(JobEntry job, DateTimeOffset now)
    {
        if (job.State is not (JobState.Failed or JobState.Cancelled))
        {
            return RequeueResult.NotTerminal;
        }

        if (job.ScopedUniqueKey is { } key && _activeUniqueKeys.TryGetValue(key, out var holder) && holder != job.Id)
        {
            return RequeueResult.Conflict;
        }

        job.State = JobState.Enqueued;
        job.RunAt = now;
        job.StartedAt = null;
        job.FinishedAt = null;
        job.CancellationRequested = false;
        job.CancelReason = null;
        job.LastError = null;
        job.Events.Add(new JobEventInfo(JobEventKind.Requeued, now, null, job.Attempt, null, null));

        if (job.ScopedUniqueKey is { } uniqueKey)
        {
            _uniqueCooldowns.Remove(uniqueKey);
            _activeUniqueKeys[uniqueKey] = job.Id;
        }

        if (job.BatchId is { } batchId && _batches.TryGetValue(batchId, out var batch))
        {
            ReopenBatchChainUnlocked(batch);
            RecomputeBatchChainUnlocked(batch, now);
        }

        return RequeueResult.Requeued;
    }

    private List<JobEntry> SelectFailedUnlocked(FailedJobFilter filter)
    {
        var take = Math.Max(0, filter.Limit);
        var matched = new List<JobEntry>();

        foreach (var job in _jobs.Values)
        {
            if (job.State != JobState.Failed)
            {
                continue;
            }

            if (filter.Queue is { } queue && !string.Equals(job.Queue, queue, StringComparison.Ordinal))
            {
                continue;
            }

            if (filter.Type is { } type && !string.Equals(job.Name, type, StringComparison.Ordinal))
            {
                continue;
            }

            if (filter.FromUtc is { } from && (job.FinishedAt is null || job.FinishedAt < from))
            {
                continue;
            }

            if (filter.ToUtc is { } to && (job.FinishedAt is null || job.FinishedAt > to))
            {
                continue;
            }

            if (filter.BatchId is { } batchId && job.BatchId != batchId)
            {
                continue;
            }

            if (filter.After is { } after && job.Id.CompareTo(after) >= 0)
            {
                continue;
            }

            matched.Add(job);
        }

        // Match PgBoltStore.ListFailedAsync: ORDER BY j.id DESC with job_id < @after_id cursor.
        matched.Sort(static (left, right) => right.Id.CompareTo(left.Id));
        if (matched.Count > take)
        {
            matched.RemoveRange(take, matched.Count - take);
        }

        return matched;
    }

    private void CancelJobUnlocked(JobEntry job, string? reason, DateTimeOffset now)
    {
        job.State = JobState.Cancelled;
        job.FinishedAt = now;
        job.CancellationRequested = true;
        job.CancelReason = reason;
        job.Events.Add(new JobEventInfo(JobEventKind.Cancelled, now, null, job.Attempt, reason, null));
        ReleaseUniqueKeyUnlocked(job, now);
        PropagateJobOutcomeUnlocked(job, now);
    }

    private void CancelBatchUnlocked(BatchEntry batch, string? reason, DateTimeOffset now)
    {
        batch.CancellationRequested = true;
        batch.CancelReason = reason;

        // Cancel all direct member jobs first.
        foreach (var job in _jobs.Values)
        {
            if (job.BatchId != batch.Id || IsTerminal(job.State))
            {
                continue;
            }

            if (job.State == JobState.Processing)
            {
                job.CancellationRequested = true;
                job.CancelReason = reason;
                continue;
            }

            CancelJobUnlocked(job, reason, now);
        }

        // Recursively cancel nested batches.
        foreach (var nested in _batches.Values)
        {
            if (nested.OuterBatchId != batch.Id || IsBatchTerminal(nested.State))
            {
                continue;
            }

            CancelBatchUnlocked(nested, reason, now);
        }

        RecomputeBatchUnlocked(batch, now);
    }

    private void PropagateJobOutcomeUnlocked(JobEntry job, DateTimeOffset now)
    {
        ResolveContinuationsForJobUnlocked(job, now);

        if (job.BatchId is { } batchId && _batches.TryGetValue(batchId, out var batch))
        {
            RecomputeBatchUnlocked(batch, now);
        }
    }

    private void ResolveContinuationsForJobUnlocked(JobEntry parent, DateTimeOffset now)
    {
        if (TryToOutcome(parent.State) is { } outcome)
        {
            ResolveContinuationsUnlocked(parent.Id, parentBatchId: null, outcome, GetCancelReason("job", outcome), now);
        }
    }

    private void ResolveContinuationsForBatchUnlocked(BatchEntry parentBatch, DateTimeOffset now)
    {
        if (TryToOutcome(parentBatch.State) is { } outcome)
        {
            ResolveContinuationsUnlocked(parentJobId: null, parentBatch.Id, outcome, GetCancelReason("batch", outcome), now);
        }
    }

    private void ResolveContinuationsUnlocked(
        JobId? parentJobId,
        BatchId? parentBatchId,
        TerminalOutcome outcome,
        string? cancelReason,
        DateTimeOffset now)
    {
        foreach (var child in _jobs.Values)
        {
            if (child.State != JobState.Awaiting
                || child.Continuation is not { } condition
                || !MatchesParent(child.ParentId, child.ParentBatchId, parentJobId, parentBatchId))
            {
                continue;
            }

            if (ShouldTrigger(condition, outcome))
            {
                ActivateJobUnlocked(child, now);
            }
            else if (cancelReason is not null)
            {
                CancelJobUnlocked(child, cancelReason, now);
            }
        }

        foreach (var childBatch in _batches.Values)
        {
            if (childBatch.State != BatchState.Awaiting
                || childBatch.Condition is not { } condition
                || !MatchesParent(childBatch.ParentId, childBatch.ParentBatchId, parentJobId, parentBatchId))
            {
                continue;
            }

            if (ShouldTrigger(condition, outcome))
            {
                ActivateBatchUnlocked(childBatch, now);
            }
            else if (cancelReason is not null)
            {
                CancelBatchUnlocked(childBatch, cancelReason, now);
            }
        }
    }

    private static bool MatchesParent(JobId? childParentId, BatchId? childParentBatchId, JobId? parentJobId, BatchId? parentBatchId) =>
        parentJobId is not null ? childParentId == parentJobId : childParentBatchId == parentBatchId;

    // Matches PgBoltStore.Resolver.cs: Succeeded cancels OnFailed/OnCancelled; Cancelled cancels OnSuccess/OnFailed;
    // Failed leaves OnSuccess/OnCancelled Awaiting so requeuing the failed parent can still activate them.
    private static string? GetCancelReason(string parentKind, TerminalOutcome outcome) =>
        outcome switch
        {
            TerminalOutcome.Succeeded => $"Parent {parentKind} succeeded.",
            TerminalOutcome.Cancelled => $"Parent {parentKind} was cancelled.",
            _ => null,
        };

    private void ActivateJobUnlocked(JobEntry job, DateTimeOffset now)
    {
        job.State = JobState.Enqueued;
        job.RunAt = now;
    }

    private void ActivateBatchUnlocked(BatchEntry batch, DateTimeOffset now)
    {
        batch.State = BatchState.Active;
        foreach (var job in _jobs.Values)
        {
            if (job.BatchId == batch.Id && job.State == JobState.Awaiting && job.ParentId is null && job.ParentBatchId is null)
            {
                ActivateJobUnlocked(job, now);
            }
        }

        foreach (var nested in _batches.Values)
        {
            if (nested.OuterBatchId == batch.Id && nested.State == BatchState.Awaiting && nested.ParentId is null && nested.ParentBatchId is null)
            {
                ActivateBatchUnlocked(nested, now);
            }
        }
    }

    private void RecomputeBatchUnlocked(BatchEntry batch, DateTimeOffset now)
    {
        var total = 0;
        var succeeded = 0;
        var failed = 0;
        var cancelled = 0;

        foreach (var job in _jobs.Values)
        {
            if (job.BatchId != batch.Id)
            {
                continue;
            }

            total++;
            switch (job.State)
            {
                case JobState.Succeeded:
                    succeeded++;
                    break;
                case JobState.Failed:
                    failed++;
                    break;
                case JobState.Cancelled:
                    cancelled++;
                    break;
            }
        }

        foreach (var nested in _batches.Values)
        {
            if (nested.OuterBatchId != batch.Id)
            {
                continue;
            }

            total++;
            switch (nested.State)
            {
                case BatchState.Succeeded:
                    succeeded++;
                    break;
                case BatchState.Failed:
                    failed++;
                    break;
                case BatchState.Cancelled:
                    cancelled++;
                    break;
            }
        }

        batch.Total = total;
        batch.Succeeded = succeeded;
        batch.Failed = failed;
        batch.Cancelled = cancelled;

        if (batch.State == BatchState.Building)
        {
            return;
        }

        if (total == 0 || succeeded + failed + cancelled < total)
        {
            return;
        }

        var nextState = cancelled > 0
            ? BatchState.Cancelled
            : failed > 0
                ? BatchState.Failed
                : BatchState.Succeeded;

        var wasTerminal = IsBatchTerminal(batch.State);
        batch.State = nextState;
        batch.FinishedAt = now;

        if (!wasTerminal)
        {
            ResolveContinuationsForBatchUnlocked(batch, now);
            if (batch.OuterBatchId is { } outerId && _batches.TryGetValue(outerId, out var outer))
            {
                RecomputeBatchUnlocked(outer, now);
            }
        }
    }

    private void RecomputeBatchChainUnlocked(BatchEntry batch, DateTimeOffset now)
    {
        BatchEntry? current = batch;
        while (current is not null)
        {
            RecomputeBatchUnlocked(current, now);
            current = current.OuterBatchId is { } outerId && _batches.TryGetValue(outerId, out var outer)
                ? outer
                : null;
        }
    }

    private void ReopenBatchChainUnlocked(BatchEntry batch)
    {
        BatchEntry? current = batch;
        while (current is not null)
        {
            if (IsBatchTerminal(current.State))
            {
                current.State = BatchState.Active;
                current.FinishedAt = null;
                current.CancellationRequested = false;
                current.CancelReason = null;
            }

            current = current.OuterBatchId is { } outerId && _batches.TryGetValue(outerId, out var outer)
                ? outer
                : null;
        }
    }

    private void ReleaseUniqueKeyUnlocked(JobEntry job, DateTimeOffset now)
    {
        if (job.ScopedUniqueKey is not { } scopedKey)
        {
            return;
        }

        if (_activeUniqueKeys.TryGetValue(scopedKey, out var holder) && holder == job.Id)
        {
            _activeUniqueKeys.Remove(scopedKey);
        }

        var shouldApplyCooldown = job.UniqueCooldownTrigger == UniqueCooldownTrigger.OnTerminal
            || job.State == JobState.Succeeded;
        if (shouldApplyCooldown && job.UniqueCooldown is { } cooldown && cooldown > TimeSpan.Zero)
        {
            _uniqueCooldowns[scopedKey] = now + cooldown;
        }
    }

    internal static string BuildScopedKey(string uniqueKey, UniqueKeyScope scope, string queue, string jobName) =>
        scope switch
        {
            UniqueKeyScope.Queue => $"q:{queue.Length}:{queue}:{uniqueKey}",
            UniqueKeyScope.JobType => $"t:{jobName.Length}:{jobName}:{uniqueKey}",
            _ => $"g:{uniqueKey}",
        };

    private bool IsCooldownActiveUnlocked(string key, DateTimeOffset now)
    {
        if (!_uniqueCooldowns.TryGetValue(key, out var expiresAt))
        {
            return false;
        }

        if (now < expiresAt)
        {
            return true;
        }

        _uniqueCooldowns.Remove(key);
        return false;
    }

    private JsonTypeInfo<TArgs>? ResolveTypeInfo<TArgs>()
    {
        // Explicit JsonSerializerOptions take precedence over static JobMetadata<TArgs>.TypeInfo.
        if (_jsonOptions is not null && _jsonOptions.TryGetTypeInfo(typeof(TArgs), out var resolved))
        {
            return (JsonTypeInfo<TArgs>)resolved;
        }

        if (JobMetadata<TArgs>.TryGet(out _, out var metadataTypeInfo) && metadataTypeInfo is not null)
        {
            return metadataTypeInfo;
        }

        return null;
    }

    private static JsonElement SerializeWithTypeInfo<TArgs>(TArgs args, JsonTypeInfo<TArgs>? typeInfo)
    {
        if (typeInfo is not null)
        {
            return JsonSerializer.SerializeToElement(args, typeInfo);
        }

        if (args is JsonElement element)
        {
            return CloneElement(element);
        }

        return EmptyJsonObject;
    }

    private static JsonElement CloneElement(JsonElement element) =>
        element.ValueKind == JsonValueKind.Undefined ? EmptyJsonObject : element.Clone();

    private static bool IsTerminal(JobState state) =>
        state is JobState.Succeeded or JobState.Failed or JobState.Cancelled;

    private static bool IsBatchTerminal(BatchState state) =>
        state is BatchState.Succeeded or BatchState.Failed or BatchState.Cancelled;

    private static TerminalOutcome? TryToOutcome(JobState state) =>
        state switch
        {
            JobState.Succeeded => TerminalOutcome.Succeeded,
            JobState.Failed => TerminalOutcome.Failed,
            JobState.Cancelled => TerminalOutcome.Cancelled,
            _ => null,
        };

    private static TerminalOutcome? TryToOutcome(BatchState state) =>
        state switch
        {
            BatchState.Succeeded => TerminalOutcome.Succeeded,
            BatchState.Failed => TerminalOutcome.Failed,
            BatchState.Cancelled => TerminalOutcome.Cancelled,
            _ => null,
        };

    private static bool ShouldTrigger(ContinuationCondition condition, TerminalOutcome outcome) =>
        condition switch
        {
            ContinuationCondition.OnSuccess => outcome == TerminalOutcome.Succeeded,
            ContinuationCondition.OnAnyFinished => true,
            ContinuationCondition.OnFailed => outcome == TerminalOutcome.Failed,
            ContinuationCondition.OnCancelled => outcome == TerminalOutcome.Cancelled,
            _ => false,
        };

    private enum TerminalOutcome
    {
        Succeeded,
        Failed,
        Cancelled,
    }

    internal static void ValidateOptions(EnqueueOptions? options, string paramName)
    {
        if (options is null)
        {
            return;
        }

        ValidateScheduleAndBounds(nameof(EnqueueOptions), options.RunAt, options.Delay, options.MaxAttempts, options.Queue, options.RetryDelays, paramName);

        if (!Enum.IsDefined(options.UniqueConflict))
        {
            throw new ArgumentOutOfRangeException(paramName, options.UniqueConflict, "Unknown UniqueConflictPolicy value.");
        }

        if (!Enum.IsDefined(options.UniqueScope))
        {
            throw new ArgumentOutOfRangeException(paramName, options.UniqueScope, "Unknown UniqueKeyScope value.");
        }

        if (!Enum.IsDefined(options.UniqueCooldownTrigger))
        {
            throw new ArgumentOutOfRangeException(paramName, options.UniqueCooldownTrigger, "Unknown UniqueCooldownTrigger value.");
        }

        if (options.UniqueCooldown < TimeSpan.Zero)
        {
            throw new ArgumentException("EnqueueOptions.UniqueCooldown must be non-negative.", paramName);
        }

        ValidateUniqueKey(options.UniqueKey, paramName);
    }

    internal static void ValidateUniqueKey(string? uniqueKey, string paramName)
    {
        if (uniqueKey is not null && uniqueKey.StartsWith(ReservedKeyPrefix, StringComparison.Ordinal))
        {
            throw new ArgumentException($"UniqueKey cannot start with reserved prefix '{ReservedKeyPrefix}'.", paramName);
        }
    }

    internal static void ValidateRetryDelays(IReadOnlyList<TimeSpan>? retryDelays, string typeName, string paramName)
    {
        if (retryDelays is null)
        {
            return;
        }

        for (var i = 0; i < retryDelays.Count; i++)
        {
            if (retryDelays[i] < TimeSpan.Zero)
            {
                throw new ArgumentException($"{typeName}.RetryDelays entries must be non-negative.", paramName);
            }
        }
    }

    internal static void ValidateScheduleAndBounds(
        string typeName,
        DateTimeOffset? runAt,
        TimeSpan? delay,
        int? maxAttempts,
        string? queue,
        IReadOnlyList<TimeSpan>? retryDelays,
        string paramName)
    {
        if (runAt is not null && delay is not null)
        {
            throw new ArgumentException($"{typeName}.RunAt and {typeName}.Delay are mutually exclusive.", paramName);
        }

        if (delay < TimeSpan.Zero)
        {
            throw new ArgumentException($"{typeName}.Delay must be non-negative.", paramName);
        }

        if (maxAttempts < 1)
        {
            throw new ArgumentException($"{typeName}.MaxAttempts must be >= 1.", paramName);
        }

        if (queue is { Length: 0 })
        {
            throw new ArgumentException($"{typeName}.Queue must not be empty.", paramName);
        }

        ValidateRetryDelays(retryDelays, typeName, paramName);
    }

    private static ResolvedEnqueue ResolveOptions(
        string defaultQueue,
        int defaultMaxAttempts,
        short defaultPriority,
        IReadOnlyList<TimeSpan>? defaultDelays,
        EnqueueOptions? options,
        string paramName)
    {
        ValidateOptions(options, paramName);

        return new ResolvedEnqueue(
            options?.Queue ?? defaultQueue,
            options?.Priority ?? defaultPriority,
            options?.MaxAttempts ?? defaultMaxAttempts,
            CopyDelays(options?.RetryDelays) ?? defaultDelays,
            options?.RunAt,
            options?.Delay,
            CopyHeaders(options?.Headers),
            options?.UniqueConflict ?? UniqueConflictPolicy.Skip,
            options?.UniqueCooldown,
            options?.UniqueScope ?? UniqueKeyScope.Global,
            options?.UniqueCooldownTrigger ?? UniqueCooldownTrigger.OnSucceeded);
    }

    internal static IReadOnlyList<TimeSpan>? CopyDelays(IReadOnlyList<TimeSpan>? delays)
    {
        if (delays is null)
        {
            return null;
        }

        var copy = new TimeSpan[delays.Count];
        for (var i = 0; i < delays.Count; i++)
        {
            copy[i] = delays[i];
        }

        return copy;
    }

    internal static IReadOnlyDictionary<string, string>? CopyHeaders(IReadOnlyDictionary<string, string>? headers)
    {
        if (headers is null)
        {
            return null;
        }

        var copy = new Dictionary<string, string>(headers.Count, StringComparer.Ordinal);
        foreach (var pair in headers)
        {
            copy[pair.Key] = pair.Value;
        }

        return copy;
    }

    internal static IReadOnlyList<TimeSpan>? ToTimeSpanList(int[]? seconds)
    {
        if (seconds is null)
        {
            return null;
        }

        var result = new TimeSpan[seconds.Length];
        for (var i = 0; i < seconds.Length; i++)
        {
            result[i] = TimeSpan.FromSeconds(seconds[i]);
        }

        return result;
    }

    private static JsonElement CreateEmptyJsonObject()
    {
        using var doc = JsonDocument.Parse("{}");
        return doc.RootElement.Clone();
    }

    private readonly record struct ResolvedEnqueue(
        string Queue,
        short Priority,
        int MaxAttempts,
        IReadOnlyList<TimeSpan>? RetryDelays,
        DateTimeOffset? RunAt,
        TimeSpan? Delay,
        IReadOnlyDictionary<string, string>? Headers,
        UniqueConflictPolicy UniqueConflict,
        TimeSpan? UniqueCooldown,
        UniqueKeyScope UniqueScope,
        UniqueCooldownTrigger UniqueCooldownTrigger);

    private sealed class JobEntry(
        JobId id,
        string name,
        string queue,
        short priority,
        JobState state,
        int maxAttempts,
        IReadOnlyList<TimeSpan>? retryDelays,
        DateTimeOffset createdAt,
        DateTimeOffset? runAt,
        string? uniqueKey,
        string? scopedUniqueKey,
        UniqueKeyScope uniqueScope,
        TimeSpan? uniqueCooldown,
        UniqueCooldownTrigger uniqueCooldownTrigger,
        JsonElement args,
        object? typedArgs,
        IReadOnlyDictionary<string, string>? headers,
        JobId? parentId,
        BatchId? parentBatchId,
        BatchId? batchId,
        ContinuationCondition? continuation)
    {
        public JobId Id { get; } = id;
        public string Name { get; set; } = name;
        public string Queue { get; set; } = queue;
        public short Priority { get; set; } = priority;
        public JobState State { get; set; } = state;
        public int Attempt { get; set; }
        public int MaxAttempts { get; set; } = maxAttempts;
        public IReadOnlyList<TimeSpan>? RetryDelays { get; set; } = retryDelays;
        public DateTimeOffset CreatedAt { get; } = createdAt;
        public DateTimeOffset? RunAt { get; set; } = runAt;
        public DateTimeOffset? StartedAt { get; set; }
        public DateTimeOffset? FinishedAt { get; set; }
        public string? UniqueKey { get; } = uniqueKey;
        public string? ScopedUniqueKey { get; } = scopedUniqueKey;
        public UniqueKeyScope UniqueScope { get; } = uniqueScope;
        public TimeSpan? UniqueCooldown { get; set; } = uniqueCooldown;
        public UniqueCooldownTrigger UniqueCooldownTrigger { get; set; } = uniqueCooldownTrigger;
        public bool CancellationRequested { get; set; }
        public JsonElement Args { get; set; } = args;
        public object? TypedArgs { get; set; } = typedArgs;
        public IReadOnlyDictionary<string, string>? Headers { get; set; } = headers;
        public List<JobEventInfo> Events { get; } = [];
        public JobId? ParentId { get; } = parentId;
        public BatchId? ParentBatchId { get; } = parentBatchId;
        public BatchId? BatchId { get; } = batchId;
        public ContinuationCondition? Continuation { get; } = continuation;
        public string? CancelReason { get; set; }
        public string? LastError { get; set; }
        public int? Progress { get; set; }
        public string? ProgressMessage { get; set; }

        public FakeJobRecord ToRecord() =>
            new(
                Id,
                Name,
                Queue,
                Priority,
                State,
                Attempt,
                MaxAttempts,
                RetryDelays,
                CreatedAt,
                RunAt,
                StartedAt,
                FinishedAt,
                UniqueKey,
                UniqueCooldown,
                CancellationRequested,
                Args,
                TypedArgs,
                Headers,
                Events.Count == 0 ? [] : Events.ToArray(),
                RecurringJobId: null,
                ScheduledAt: null,
                ParentId,
                ParentBatchId,
                BatchId,
                Continuation,
                CancelReason,
                LastError,
                Progress,
                ProgressMessage,
                UniqueScope,
                UniqueCooldownTrigger);
    }

    private sealed class BatchEntry(
        BatchId id,
        BatchState initialState,
        int total,
        BatchId? outerBatchId,
        JobId? parentId,
        BatchId? parentBatchId,
        ContinuationCondition? condition,
        DateTimeOffset createdAt,
        TimeSpan? timeout)
    {
        public BatchId Id { get; } = id;
        public BatchState State { get; set; } = initialState;
        public int Total { get; set; } = total;
        public int Succeeded { get; set; }
        public int Failed { get; set; }
        public int Cancelled { get; set; }
        public BatchId? OuterBatchId { get; } = outerBatchId;
        public JobId? ParentId { get; } = parentId;
        public BatchId? ParentBatchId { get; } = parentBatchId;
        public ContinuationCondition? Condition { get; } = condition;
        public bool CancellationRequested { get; set; }
        public DateTimeOffset CreatedAt { get; } = createdAt;
        public DateTimeOffset? FinishedAt { get; set; }
        public string? CancelReason { get; set; }
        public TimeSpan? Timeout { get; } = timeout;

        public FakeBatchRecord ToRecord() =>
            new(
                Id,
                State,
                Total,
                Succeeded,
                Failed,
                Cancelled,
                OuterBatchId,
                ParentId,
                ParentBatchId,
                Condition,
                CancellationRequested,
                CreatedAt,
                FinishedAt,
                CancelReason,
                Timeout);
    }
}
