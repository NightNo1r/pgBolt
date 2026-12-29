using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Npgsql;
using PgBolt.Postgres.Diagnostics;
using PgBolt.Postgres.Recurring;
using PgBolt.Postgres.Storage;

namespace PgBolt.Postgres.Client.Workflows;

/// <summary>
/// Builds a workflow graph synchronously on one thread. Each step gets an ID when created. SubmitAsync writes the graph in one transaction
/// through PgBoltStore.SubmitWorkflowAsync.
/// </summary>
internal sealed class WorkflowBuilder(PgBoltStore store, JobTypesCache jobTypes, IWakeupSignal wakeup, NpgsqlTransaction? transaction,
    PgBoltInstrumentation instrumentation, PgBoltClientMetrics metrics, PgBoltOptions? pgBoltOptions = null,
    TimeSpan? timeout = null, IReadOnlyList<IEnqueueFilter>? filters = null,
    IJobPayloadProtector? payloadProtector = null, IJobArgsRedactor? argsRedactor = null) : IWorkflow
{
    private readonly IReadOnlyList<IEnqueueFilter> _filters = filters is { Count: > 0 } ? filters : [];
    private ConcurrentDictionary<Type, JsonTypeInfo>? _typeInfoCache;
    private readonly List<JobNode> _jobs = [];
    private readonly List<BatchNode> _batches = [];
    private readonly List<ExternalNode> _external = [];
    private readonly HashSet<string> _uniqueKeys = new(StringComparer.Ordinal);
    private readonly WorkflowScope _root = new(null);
    private bool _submitted;
    private bool _broken;

    public IJobStep Enqueue<TArgs>(TArgs args, StepOptions? options = null) => EnqueueIn(_root, args, options, null, default);

    public IJobStep Enqueue(string jobName, JsonElement args, StepOptions? options = null) =>
        EnqueueIn(_root, jobName, args, options, null, default);

    public IBatchStep StartBatch(Action<IBatchBuilder> build) => StartBatchIn(_root, null, default, build);

    public INodeStep After(JobId existing) => AddExternal(existing.Value, isBatch: false);

    public INodeStep After(BatchId existing) => AddExternal(existing.Value, isBatch: true);

    public ValueTask<WorkflowResult> SubmitAsync(CancellationToken ct = default) => new(SubmitCoreAsync(ct));

    internal IJobStep EnqueueIn<TArgs>(WorkflowScope scope, TArgs args, StepOptions? options, WorkflowNode? parent,
        ContinuationCondition condition)
    {
        EnsureUsable(scope);
        var (descriptor, typeInfo) = JobMetadataAccess.Get<TArgs>(pgBoltOptions?.JsonSerializerOptions, ref _typeInfoCache);
        return AddJob(scope, parent, condition, descriptor, null, JsonSerializer.Serialize(args, typeInfo), options);
    }

    internal IJobStep EnqueueIn(WorkflowScope scope, string jobName, JsonElement args, StepOptions? options, WorkflowNode? parent,
        ContinuationCondition condition)
    {
        EnsureUsable(scope);
        ArgumentException.ThrowIfNullOrEmpty(jobName);
        return AddJob(scope, parent, condition, null, jobName, args.GetRawText(), options);
    }

    /// <summary>Serializes all items before adding the first member, so a failure leaves the entire list out of the batch.</summary>
    internal IReadOnlyList<IJobStep> EnqueueManyIn<TArgs>(WorkflowScope scope, IReadOnlyList<TArgs> args, StepOptions? options)
    {
        EnsureUsable(scope);
        ArgumentNullException.ThrowIfNull(args);
        var (descriptor, typeInfo) = JobMetadataAccess.Get<TArgs>(pgBoltOptions?.JsonSerializerOptions, ref _typeInfoCache);
        var json = new string[args.Count];
        for (var i = 0; i < json.Length; i++)
            json[i] = JsonSerializer.Serialize(args[i], typeInfo);
        var steps = new IJobStep[json.Length];
        for (var i = 0; i < steps.Length; i++)
            steps[i] = AddJob(scope, null, default, descriptor, null, json[i], options);
        return steps;
    }

    internal IBatchStep StartBatchIn(WorkflowScope scope, WorkflowNode? parent, ContinuationCondition condition, Action<IBatchBuilder> build)
    {
        EnsureUsable(scope);
        ArgumentNullException.ThrowIfNull(build);
        EnsureCondition(condition);
        var node = new BatchNode(Guid.CreateVersion7(), scope, parent, condition);
        Attach(node, parent);
        _batches.Add(node);
        node.Body.Open = true;
        try
        {
            build(new BatchBuilder(this, node));
        }
        catch
        {
            _broken = true;   // недостроенный batch уже в графе
            throw;
        }
        finally
        {
            node.Body.Open = false;
        }
        if (node.Members == 0)
        {
            _broken = true;
            throw new ArgumentException("A workflow batch must have at least one member.", nameof(build));
        }
        return new BatchStep(this, node);
    }

    private ExternalStep AddExternal(Guid id, bool isBatch)
    {
        EnsureUsable(_root);
        var node = new ExternalNode(id, _root, isBatch);
        _external.Add(node);
        return new ExternalStep(this, node);
    }

    private JobStep AddJob(WorkflowScope scope, WorkflowNode? parent, ContinuationCondition condition, JobDescriptor? descriptor,
        string? jobName, string argsJson, StepOptions? options)
    {
        EnsureCondition(condition);
        ValidateOptions(scope, parent, options);
        if (pgBoltOptions?.MaxArgsBytes is { } maxBytes && System.Text.Encoding.UTF8.GetByteCount(argsJson) > maxBytes)
            throw new ArgumentException($"Job arguments exceed MaxArgsBytes ({maxBytes} bytes).");
        var node = new JobNode(Guid.CreateVersion7(), scope, parent, condition, descriptor, jobName, argsJson, options);
        Attach(node, parent);
        _jobs.Add(node);
        return new JobStep(this, node);
    }

    private static void Attach(WorkflowNode node, WorkflowNode? parent)
    {
        if (parent is not null)
            parent.HasChildren = true;
        if (node.Scope.Batch is { } batch)
            batch.Members++;
    }

    private void EnsureUsable(WorkflowScope scope)
    {
        if (_submitted)
            throw new InvalidOperationException("The workflow has already been submitted; create a new one with IJobClient.Workflow().");
        if (_broken)
            throw new InvalidOperationException("The workflow is unusable after a failed batch definition; create a new one.");
        if (!scope.Open)
            throw new InvalidOperationException("The batch is closed: its members can be added only inside its build lambda.");
    }

    private static void EnsureCondition(ContinuationCondition condition)
    {
        if (!Enum.IsDefined(condition))
            throw new ArgumentOutOfRangeException(nameof(condition), condition, "Unknown continuation condition.");
    }

    /// <summary>
    /// Validates step options. RunAt and Delay require a parentless step outside a waiting batch. UniqueKey is disallowed on members and must be
    /// unique in the graph.
    /// </summary>
    private void ValidateOptions(WorkflowScope scope, WorkflowNode? parent, StepOptions? options)
    {
        if (options is null)
            return;
        EnqueueOptionsResolver.ValidateValues(nameof(StepOptions), options.RunAt, options.Delay, options.MaxAttempts, options.Queue,
            nameof(options));
        if (options.RetryDelays is { } delays && delays.Any(d => d < TimeSpan.Zero))
            throw new ArgumentException("StepOptions.RetryDelays must be non-negative.", nameof(options));
        if (options.UniqueCooldown is { } cooldown && cooldown < TimeSpan.Zero)
            throw new ArgumentException("StepOptions.UniqueCooldown must be non-negative.", nameof(options));
        if (options.Headers is { Count: > 0 } headers && pgBoltOptions is not null)
        {
            var headersJson = WorkflowPlanner.SerializeHeaders(headers);
            if (headersJson is not null && Encoding.UTF8.GetByteCount(headersJson) > pgBoltOptions.MaxHeadersBytes)
            {
                throw new ArgumentException($"Job headers exceed MaxHeadersBytes ({pgBoltOptions.MaxHeadersBytes} bytes).", nameof(options));
            }
        }
        if ((options.RunAt is not null || options.Delay is not null) && (parent is not null || scope.Batch is { Awaiting: true }))
            throw new ArgumentException(
                "StepOptions.RunAt and StepOptions.Delay are allowed only for root jobs and members of batches without a parent: " +
                "continuations start when their condition resolves.", nameof(options));
        if (options.UniqueKey is not { } key)
            return;
        if (scope.Batch is not null)
            throw new ArgumentException("StepOptions.UniqueKey is not allowed for batch members: a conflict would change the batch total.",
                nameof(options));
        ReservedUniqueKeys.EnsureUserKey(key);
        if (!_uniqueKeys.Add(key))
            throw new ArgumentException($"Unique key '{key}' is used by more than one step of the workflow.", nameof(options));
    }

    private async Task<WorkflowResult> SubmitCoreAsync(CancellationToken ct)
    {
        var started = Stopwatch.GetTimestamp();
        using var span = ProducerSpan.Start(instrumentation, operation: "workflow submit", queue: null, jobType: null, _jobs.Count, recurringId: null);
        try
        {
            EnsureUsable(_root);
            _submitted = true;
            if (_batches.Exists(b => b.Body.Open))
                throw new InvalidOperationException("SubmitAsync cannot be called inside a batch build lambda.");
            if (_jobs.Count == 0 && _batches.Count == 0)
                throw new ArgumentException("The workflow has no steps.");
            foreach (var e in _external)
                if (!e.HasChildren)
                    throw new ArgumentException($"After({e.Id}) has no continuations.");

            var dynamic = new Dictionary<string, JobDescriptor>(StringComparer.Ordinal);
            foreach (var job in _jobs)
            {
                if (job.Descriptor is not null || dynamic.ContainsKey(job.JobName!))
                    continue;
                dynamic[job.JobName!] = await jobTypes.GetDescriptorAsync(job.JobName!, ct);
            }
            if (transaction is not null)
                await PgBoltJobClient.EnsureReadCommittedAsync(transaction, ct);

            if (_filters.Count > 0)
            {
                await ApplyFiltersAsync(dynamic, ct);
            }

            if (payloadProtector is not null)
            {
                for (var i = 0; i < _jobs.Count; i++)
                {
                    var job = _jobs[i];
                    var descriptor = job.Descriptor ?? dynamic[job.JobName!];
                    var protectedBytes = payloadProtector.Protect(descriptor.Name, Encoding.UTF8.GetBytes(job.ArgsJson));
                    job.ArgsJson = Encoding.UTF8.GetString(PgBoltPayloadEnvelope.Wrap(protectedBytes.Span));
                }
            }

            if (pgBoltOptions?.MaxWorkflowNodes is { } maxNodes && _jobs.Count + _batches.Count > maxNodes)
                throw new ArgumentException($"Workflow exceeds MaxWorkflowNodes ({maxNodes}).");
            if (pgBoltOptions?.MaxWorkflowDepth is { } maxDepth)
                ValidateMaxDepth(maxDepth);

            var (plan, readyQueues) = WorkflowPlanner.Build(_batches, _jobs, _external, dynamic,
                span.TraceParent, span.TraceState, span.Baggage, timeout);
            string? singleQueue = null;
            if (plan.Jobs.Count > 0)
            {
                var firstQueue = plan.Jobs[0].Queue;
                var sameQueue = true;
                for (var i = 1; i < plan.Jobs.Count; i++)
                {
                    if (plan.Jobs[i].Queue != firstQueue)
                    {
                        sameQueue = false;
                        break;
                    }
                }
                if (sameQueue)
                {
                    singleQueue = firstQueue;
                    span.SetQueue(firstQueue);
                }
            }
            await store.SubmitWorkflowAsync(plan, transaction, ct);
            if (plan.Jobs.Count == 1)
            {
                var single = plan.Jobs[0];
                metrics.Enqueued(single.Queue, single.Type, EnqueueResults.Created, single.Ids.Length);
            }
            else if (plan.Jobs.Count > 1)
            {
                var counts = new Dictionary<(string Queue, string Type), int>(plan.Jobs.Count);
                for (var i = 0; i < plan.Jobs.Count; i++)
                {
                    var group = plan.Jobs[i];
                    var key = (group.Queue, group.Type);
                    counts[key] = counts.GetValueOrDefault(key) + group.Ids.Length;
                }
                foreach (var ((queue, type), count) in counts)
                    metrics.Enqueued(queue, type, EnqueueResults.Created, count);
            }
            metrics.EnqueueDuration(singleQueue ?? "workflow", "workflow", Stopwatch.GetElapsedTime(started).TotalSeconds);
            if (transaction is null)
                foreach (var queue in readyQueues)
                    wakeup.Signal(queue);

            var jobIds = new JobId[_jobs.Count];
            for (var i = 0; i < _jobs.Count; i++)
                jobIds[i] = new JobId(_jobs[i].Id);
            var batchIds = new BatchId[_batches.Count];
            for (var i = 0; i < _batches.Count; i++)
                batchIds[i] = new BatchId(_batches[i].Id);
            return new WorkflowResult(jobIds, batchIds);
        }
        catch (Exception e) { span.Fail(e, "workflow", argsRedactor); metrics.ClientError("workflow_submit", e); throw; }
    }

    private async Task ApplyFiltersAsync(Dictionary<string, JobDescriptor> dynamic, CancellationToken ct)
    {
        _uniqueKeys.Clear();
        for (var i = 0; i < _jobs.Count; i++)
        {
            var job = _jobs[i];
            var descriptor = job.Descriptor ?? dynamic[job.JobName!];
            var o = job.Options;
            var context = new JobEnqueuingContext(
                descriptor.Name,
                o?.Queue ?? descriptor.Queue,
                o?.Priority ?? descriptor.Priority,
                o?.RunAt,
                o?.Delay,
                o?.UniqueKey,
                o?.MaxAttempts ?? descriptor.MaxAttempts,
                o?.RetryDelays,
                o?.Headers,
                ct);

            var proceeded = false;
            await RunFilterChainAsync(0, context, () =>
            {
                proceeded = true;
                return new ValueTask<EnqueueResult>(default(EnqueueResult));
            });

            if (!proceeded)
            {
                throw new InvalidOperationException(
                    $"IEnqueueFilter skipped workflow step '{descriptor.Name}'; workflow steps cannot be suppressed by a filter.");
            }

            var updated = new StepOptions
            {
                Queue = context.Queue,
                Priority = context.Priority,
                RunAt = context.RunAt,
                Delay = context.Delay,
                UniqueKey = context.UniqueKey,
                MaxAttempts = context.MaxAttempts,
                RetryDelays = context.RetryDelays,
                Headers = context.HasHeaders ? (IReadOnlyDictionary<string, string>)context.Headers : null,
                UniqueConflict = o?.UniqueConflict ?? UniqueConflictPolicy.Skip,
                UniqueCooldown = o?.UniqueCooldown,
            };
            ValidateOptions(job.Scope, job.Parent, updated);
            job.Options = updated;
        }
    }

    private ValueTask<EnqueueResult> RunFilterChainAsync(int index, JobEnqueuingContext context, JobEnqueueDelegate terminal)
    {
        if (index >= _filters.Count)
        {
            return terminal();
        }

        return _filters[index].InvokeAsync(context, () => RunFilterChainAsync(index + 1, context, terminal));
    }

    private void ValidateMaxDepth(int maxDepth)
    {
        var memo = new Dictionary<Guid, int>(_jobs.Count + _batches.Count);
        foreach (var j in _jobs)
        {
            if (Depth(j, memo) > maxDepth)
            {
                throw new ArgumentException($"Workflow exceeds MaxWorkflowDepth ({maxDepth}).");
            }
        }

        foreach (var b in _batches)
        {
            if (Depth(b, memo) > maxDepth)
            {
                throw new ArgumentException($"Workflow exceeds MaxWorkflowDepth ({maxDepth}).");
            }
        }

        static int Depth(WorkflowNode node, Dictionary<Guid, int> memo)
        {
            if (memo.TryGetValue(node.Id, out var cached))
            {
                return cached;
            }

            WorkflowNode? parent = node switch
            {
                JobNode j => j.Parent ?? j.Scope.Batch,
                BatchNode b => b.Parent ?? b.Scope.Batch,
                _ => null,
            };

            var depth = parent is null ? 1 : 1 + Depth(parent, memo);
            memo[node.Id] = depth;
            return depth;
        }
    }
}

/// <summary>Node methods add continuations to the node's scope regardless of the calling scope.</summary>
internal abstract class NodeStep(WorkflowBuilder workflow, WorkflowNode node) : INodeStep
{
    public IJobStep ContinueWith<TArgs>(TArgs args, ContinuationCondition condition = ContinuationCondition.OnSuccess,
        StepOptions? options = null) =>
        workflow.EnqueueIn(node.Scope, args, options, node, condition);

    public IJobStep ContinueWith(string jobName, JsonElement args, ContinuationCondition condition = ContinuationCondition.OnSuccess,
        StepOptions? options = null) =>
        workflow.EnqueueIn(node.Scope, jobName, args, options, node, condition);

    public IBatchStep ContinueWithBatch(Action<IBatchBuilder> build, ContinuationCondition condition = ContinuationCondition.OnSuccess) =>
        workflow.StartBatchIn(node.Scope, node, condition, build);

    public ValueTask<WorkflowResult> SubmitAsync(CancellationToken ct = default) => workflow.SubmitAsync(ct);
}

internal sealed class JobStep(WorkflowBuilder workflow, JobNode node) : NodeStep(workflow, node), IJobStep
{
    public JobId Id { get; } = new(node.Id);
}

internal sealed class BatchStep(WorkflowBuilder workflow, BatchNode node) : NodeStep(workflow, node), IBatchStep
{
    public BatchId Id { get; } = new(node.Id);
}

internal sealed class ExternalStep(WorkflowBuilder workflow, ExternalNode node) : NodeStep(workflow, node);

/// <summary>Steps added in a batch body become members of that batch.</summary>
internal sealed class BatchBuilder(WorkflowBuilder workflow, BatchNode batch) : IBatchBuilder
{
    public IJobStep Enqueue<TArgs>(TArgs args, StepOptions? options = null) => workflow.EnqueueIn(batch.Body, args, options, null, default);

    public IJobStep Enqueue(string jobName, JsonElement args, StepOptions? options = null) =>
        workflow.EnqueueIn(batch.Body, jobName, args, options, null, default);

    public IBatchStep StartBatch(Action<IBatchBuilder> build) => workflow.StartBatchIn(batch.Body, null, default, build);

    public IReadOnlyList<IJobStep> EnqueueMany<TArgs>(IReadOnlyList<TArgs> args, StepOptions? options = null) =>
        workflow.EnqueueManyIn(batch.Body, args, options);
}
