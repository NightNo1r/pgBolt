using System.Text.Json;

namespace PgBolt.Testing.Fakes;

internal sealed record PlannedJobSpec(
    JobId Id,
    string Name,
    string Queue,
    short Priority,
    JobState InitialState,
    int MaxAttempts,
    IReadOnlyList<TimeSpan>? RetryDelays,
    DateTimeOffset? RunAt,
    TimeSpan? Delay,
    string? UniqueKey,
    UniqueConflictPolicy UniqueConflict,
    TimeSpan? UniqueCooldown,
    JsonElement Args,
    object? TypedArgs,
    IReadOnlyDictionary<string, string>? Headers,
    JobId? ParentId,
    BatchId? ParentBatchId,
    BatchId? BatchId,
    ContinuationCondition? Continuation);

internal sealed record PlannedBatchSpec(
    BatchId Id,
    BatchState InitialState,
    int Total,
    BatchId? OuterBatchId,
    JobId? ParentId,
    BatchId? ParentBatchId,
    ContinuationCondition? Condition,
    TimeSpan? Timeout);

internal sealed record FakeWorkflowPlan(
    IReadOnlyList<PlannedJobSpec> Jobs,
    IReadOnlyList<PlannedBatchSpec> Batches,
    IReadOnlyList<JobId> ExternalJobParents,
    IReadOnlyList<BatchId> ExternalBatchParents);

internal sealed class FakeWorkflow : IWorkflow
{
    private readonly FakeJobClient _client;
    private readonly WorkflowOptions? _options;
    private readonly List<PlannedJobSpec> _jobs = [];
    private readonly List<PlannedBatchSpec> _batches = [];
    private readonly List<JobId> _externalJobParents = [];
    private readonly List<BatchId> _externalBatchParents = [];
    private readonly List<NodeStep> _afterNodes = [];

    private bool _submitted;
    private bool _poisoned;
    private int _openBatchDepth;

    public FakeWorkflow(FakeJobClient client, WorkflowOptions? options)
    {
        _client = client;
        _options = options;
    }

    public IJobStep Enqueue<TArgs>(TArgs args, StepOptions? options = null)
    {
        EnsureUsable();
        return AddJob(
            args,
            options,
            batchId: null,
            enclosingScope: null,
            parentJobId: null,
            parentBatchId: null,
            continuation: null,
            isAwaitingScope: false);
    }

    public IJobStep Enqueue(string jobName, JsonElement args, StepOptions? options = null)
    {
        EnsureUsable();
        return AddDynamicJob(
            jobName,
            args,
            options,
            batchId: null,
            enclosingScope: null,
            parentJobId: null,
            parentBatchId: null,
            continuation: null,
            isAwaitingScope: false);
    }

    public IBatchStep StartBatch(Action<IBatchBuilder> build)
    {
        ArgumentNullException.ThrowIfNull(build);
        EnsureUsable();
        return AddBatch(
            build,
            outerBatchId: null,
            enclosingScope: null,
            parentJobId: null,
            parentBatchId: null,
            continuation: null,
            isAwaitingScope: false);
    }

    public INodeStep After(JobId existing)
    {
        EnsureUsable();
        _externalJobParents.Add(existing);
        var step = new NodeStep(this, parentJobId: existing, parentBatchId: null, batchId: null, enclosingScope: null);
        _afterNodes.Add(step);
        return step;
    }

    public INodeStep After(BatchId existing)
    {
        EnsureUsable();
        _externalBatchParents.Add(existing);
        var step = new NodeStep(this, parentJobId: null, parentBatchId: existing, batchId: null, enclosingScope: null);
        _afterNodes.Add(step);
        return step;
    }

    public ValueTask<WorkflowResult> SubmitAsync(CancellationToken ct = default)
    {
        if (_openBatchDepth > 0)
        {
            throw new InvalidOperationException("Cannot call SubmitAsync inside a batch builder callback.");
        }

        EnsureUsable();
        _submitted = true;
        ct.ThrowIfCancellationRequested();

        if (_jobs.Count == 0 && _batches.Count == 0)
        {
            throw new ArgumentException("Workflow must contain at least one step.");
        }

        foreach (var after in _afterNodes)
        {
            if (!after.HasContinuation)
            {
                throw new ArgumentException("After(...) step must have at least one continuation.");
            }
        }

        var plan = new FakeWorkflowPlan(_jobs, _batches, _externalJobParents, _externalBatchParents);
        if (_client.EnqueueFilters.Count == 0)
        {
            return ValueTask.FromResult(_client.CommitWorkflow(plan));
        }

        return SubmitFilteredAsync(plan, ct);
    }

    private async ValueTask<WorkflowResult> SubmitFilteredAsync(FakeWorkflowPlan plan, CancellationToken ct)
    {
        var updatedJobs = new PlannedJobSpec[plan.Jobs.Count];
        for (var i = 0; i < plan.Jobs.Count; i++)
        {
            ct.ThrowIfCancellationRequested();
            var spec = plan.Jobs[i];
            var context = new JobEnqueuingContext(
                spec.Name,
                spec.Queue,
                spec.Priority,
                spec.RunAt,
                spec.Delay,
                spec.UniqueKey,
                spec.MaxAttempts,
                spec.RetryDelays,
                spec.Headers,
                ct);

            var proceeded = false;
            var updatedSpec = spec;
            await _client.RunFilterChainAsync(0, context, () =>
            {
                proceeded = true;
                var isAwaiting = spec.InitialState == JobState.Awaiting;
                var isBatchMember = spec.BatchId is not null;

                FakeJobClient.ValidateScheduleAndBounds(
                    nameof(StepOptions),
                    context.RunAt,
                    context.Delay,
                    context.MaxAttempts,
                    context.Queue,
                    context.RetryDelays,
                    "options");

                if (isBatchMember && context.UniqueKey is not null)
                {
                    throw new ArgumentException("StepOptions.UniqueKey is not supported on batch members.", "options");
                }

                if (isAwaiting && (context.RunAt is not null || context.Delay is not null))
                {
                    throw new ArgumentException("StepOptions.RunAt and Delay are only supported on root steps.", "options");
                }

                FakeJobClient.ValidateUniqueKey(context.UniqueKey, "options");

                updatedSpec = spec with
                {
                    Queue = context.Queue,
                    Priority = context.Priority,
                    MaxAttempts = context.MaxAttempts,
                    RetryDelays = FakeJobClient.CopyDelays(context.RetryDelays),
                    RunAt = context.RunAt,
                    Delay = context.Delay,
                    UniqueKey = context.UniqueKey,
                    Headers = context.HasHeaders ? FakeJobClient.CopyHeaders((IReadOnlyDictionary<string, string>)context.Headers) : null,
                };
                return ValueTask.FromResult(new EnqueueResult(spec.Id, Created: true));
            }).ConfigureAwait(false);

            if (!proceeded)
            {
                throw new InvalidOperationException(
                    $"IEnqueueFilter skipped workflow step '{spec.Name}'; workflow steps cannot be suppressed by a filter.");
            }

            updatedJobs[i] = updatedSpec;
        }

        return _client.CommitWorkflow(plan with { Jobs = updatedJobs });
    }

    private JobStep AddJob<TArgs>(
        TArgs args,
        StepOptions? options,
        BatchId? batchId,
        BatchBuilder? enclosingScope,
        JobId? parentJobId,
        BatchId? parentBatchId,
        ContinuationCondition? continuation,
        bool isAwaitingScope)
    {
        var isAwaiting = isAwaitingScope || parentJobId is not null || parentBatchId is not null;
        var (name, queue, maxAttempts, priority, defaultDelays, jsonArgs) = _client.DescribeAndSerialize(args);
        ValidateStepOptions(options, batchId is not null, isAwaiting);
        return AppendJobSpec(
            name,
            options?.Queue ?? queue,
            options?.Priority ?? priority,
            options?.MaxAttempts ?? maxAttempts,
            FakeJobClient.CopyDelays(options?.RetryDelays) ?? defaultDelays,
            options,
            jsonArgs,
            args,
            batchId,
            enclosingScope,
            parentJobId,
            parentBatchId,
            continuation,
            isAwaiting);
    }

    private JobStep AddDynamicJob(
        string jobName,
        JsonElement args,
        StepOptions? options,
        BatchId? batchId,
        BatchBuilder? enclosingScope,
        JobId? parentJobId,
        BatchId? parentBatchId,
        ContinuationCondition? continuation,
        bool isAwaitingScope)
    {
        ArgumentException.ThrowIfNullOrEmpty(jobName);
        var isAwaiting = isAwaitingScope || parentJobId is not null || parentBatchId is not null;
        ValidateStepOptions(options, batchId is not null, isAwaiting);
        var cloned = args.ValueKind == JsonValueKind.Undefined ? FakeJobClient.EmptyJsonObject : args.Clone();
        return AppendJobSpec(
            jobName,
            options?.Queue ?? "default",
            options?.Priority ?? 0,
            options?.MaxAttempts ?? 10,
            FakeJobClient.CopyDelays(options?.RetryDelays),
            options,
            cloned,
            typedArgs: null,
            batchId,
            enclosingScope,
            parentJobId,
            parentBatchId,
            continuation,
            isAwaiting);
    }

    private JobStep AppendJobSpec(
        string name,
        string queue,
        short priority,
        int maxAttempts,
        IReadOnlyList<TimeSpan>? retryDelays,
        StepOptions? options,
        JsonElement jsonArgs,
        object? typedArgs,
        BatchId? batchId,
        BatchBuilder? enclosingScope,
        JobId? parentJobId,
        BatchId? parentBatchId,
        ContinuationCondition? continuation,
        bool isAwaiting)
    {
        var initialState = isAwaiting ? JobState.Awaiting : JobState.Enqueued;
        var id = JobId.New();

        _jobs.Add(new PlannedJobSpec(
            id,
            name,
            queue,
            priority,
            initialState,
            maxAttempts,
            retryDelays,
            options?.RunAt,
            options?.Delay,
            options?.UniqueKey,
            options?.UniqueConflict ?? UniqueConflictPolicy.Skip,
            options?.UniqueCooldown,
            jsonArgs,
            typedArgs,
            FakeJobClient.CopyHeaders(options?.Headers),
            parentJobId,
            parentBatchId,
            batchId,
            continuation));

        return new JobStep(this, id, batchId, enclosingScope);
    }

    private BatchStep AddBatch(
        Action<IBatchBuilder> build,
        BatchId? outerBatchId,
        BatchBuilder? enclosingScope,
        JobId? parentJobId,
        BatchId? parentBatchId,
        ContinuationCondition? continuation,
        bool isAwaitingScope)
    {
        var batchId = BatchId.New();
        var isAwaiting = isAwaitingScope || parentJobId is not null || parentBatchId is not null;
        var initialState = isAwaiting ? BatchState.Awaiting : BatchState.Active;
        var batchIndex = _batches.Count;
        var placeholder = new PlannedBatchSpec(
            batchId,
            initialState,
            Total: 0,
            outerBatchId,
            parentJobId,
            parentBatchId,
            continuation,
            outerBatchId is null ? _options?.Timeout : null);
        _batches.Add(placeholder);

        var builder = new BatchBuilder(this, batchId, isAwaiting);
        _openBatchDepth++;
        try
        {
            build(builder);
            if (builder.DirectMemberCount == 0)
            {
                throw new ArgumentException("Batch must contain at least one member.");
            }
        }
        catch
        {
            // Match PgBolt's contract: any failure inside StartBatch/ContinueWithBatch poisons the workflow.
            _poisoned = true;
            throw;
        }
        finally
        {
            builder.Close();
            _openBatchDepth--;
        }

        _batches[batchIndex] = placeholder with { Total = builder.DirectMemberCount };
        return new BatchStep(this, batchId, outerBatchId, enclosingScope);
    }

    private void EnsureUsable()
    {
        if (_submitted)
        {
            throw new InvalidOperationException("Workflow has already been submitted.");
        }

        if (_poisoned)
        {
            throw new InvalidOperationException("Workflow is unusable after a batch builder failure.");
        }
    }

    private static void ValidateCondition(ContinuationCondition condition)
    {
        if (!Enum.IsDefined(condition))
        {
            throw new ArgumentOutOfRangeException(nameof(condition), condition, "Unknown ContinuationCondition value.");
        }
    }

    private static void ValidateStepOptions(StepOptions? options, bool isBatchMember, bool isAwaiting)
    {
        if (options is null)
        {
            return;
        }

        FakeJobClient.ValidateScheduleAndBounds(
            nameof(StepOptions),
            options.RunAt,
            options.Delay,
            options.MaxAttempts,
            options.Queue,
            options.RetryDelays,
            nameof(options));

        if (isBatchMember && options.UniqueKey is not null)
        {
            throw new ArgumentException("StepOptions.UniqueKey is not supported on batch members.", nameof(options));
        }

        if (isAwaiting && (options.RunAt is not null || options.Delay is not null))
        {
            throw new ArgumentException("StepOptions.RunAt and Delay are only supported on root steps.", nameof(options));
        }

        if (!Enum.IsDefined(options.UniqueConflict))
        {
            throw new ArgumentOutOfRangeException(nameof(options), options.UniqueConflict, "Unknown UniqueConflictPolicy value.");
        }

        if (options.UniqueCooldown < TimeSpan.Zero)
        {
            throw new ArgumentException("StepOptions.UniqueCooldown must be non-negative.", nameof(options));
        }

        FakeJobClient.ValidateUniqueKey(options.UniqueKey, nameof(options));
    }

    private sealed class BatchBuilder(FakeWorkflow workflow, BatchId batchId, bool isAwaiting) : IBatchBuilder
    {
        private bool _closed;

        public int DirectMemberCount { get; private set; }

        public IJobStep Enqueue<TArgs>(TArgs args, StepOptions? options = null)
        {
            EnsureOpen();
            workflow.EnsureUsable();
            var step = workflow.AddJob(
                args,
                options,
                batchId,
                enclosingScope: this,
                parentJobId: null,
                parentBatchId: null,
                continuation: null,
                isAwaitingScope: isAwaiting);
            DirectMemberCount++;
            return step;
        }

        public IJobStep Enqueue(string jobName, JsonElement args, StepOptions? options = null)
        {
            EnsureOpen();
            workflow.EnsureUsable();
            var step = workflow.AddDynamicJob(
                jobName,
                args,
                options,
                batchId,
                enclosingScope: this,
                parentJobId: null,
                parentBatchId: null,
                continuation: null,
                isAwaitingScope: isAwaiting);
            DirectMemberCount++;
            return step;
        }

        public IReadOnlyList<IJobStep> EnqueueMany<TArgs>(IReadOnlyList<TArgs> args, StepOptions? options = null)
        {
            ArgumentNullException.ThrowIfNull(args);
            EnsureOpen();
            workflow.EnsureUsable();
            ValidateStepOptions(options, isBatchMember: true, isAwaiting);

            var prepared = new (string Name, string Queue, int MaxAttempts, short Priority, IReadOnlyList<TimeSpan>? DefaultDelays, JsonElement JsonArgs)[args.Count];
            for (var i = 0; i < args.Count; i++)
            {
                prepared[i] = workflow._client.DescribeAndSerialize(args[i]);
            }

            var steps = new IJobStep[args.Count];
            for (var i = 0; i < args.Count; i++)
            {
                var p = prepared[i];
                var step = workflow.AppendJobSpec(
                    p.Name,
                    options?.Queue ?? p.Queue,
                    options?.Priority ?? p.Priority,
                    options?.MaxAttempts ?? p.MaxAttempts,
                    FakeJobClient.CopyDelays(options?.RetryDelays) ?? p.DefaultDelays,
                    options,
                    p.JsonArgs,
                    args[i],
                    batchId,
                    enclosingScope: this,
                    parentJobId: null,
                    parentBatchId: null,
                    continuation: null,
                    isAwaiting);

                DirectMemberCount++;
                steps[i] = step;
            }

            return steps;
        }

        public IBatchStep StartBatch(Action<IBatchBuilder> build)
        {
            ArgumentNullException.ThrowIfNull(build);
            EnsureOpen();
            workflow.EnsureUsable();
            var step = workflow.AddBatch(
                build,
                outerBatchId: batchId,
                enclosingScope: this,
                parentJobId: null,
                parentBatchId: null,
                continuation: null,
                isAwaitingScope: isAwaiting);
            DirectMemberCount++;
            return step;
        }

        public void Close() => _closed = true;

        internal void EnsureOpen()
        {
            if (_closed)
            {
                throw new InvalidOperationException("Batch scope is closed.");
            }
        }
    }

    private class NodeStep(
        FakeWorkflow workflow,
        JobId? parentJobId,
        BatchId? parentBatchId,
        BatchId? batchId,
        BatchBuilder? enclosingScope) : INodeStep
    {
        public bool HasContinuation { get; private set; }

        public IJobStep ContinueWith<TArgs>(
            TArgs args,
            ContinuationCondition condition = ContinuationCondition.OnSuccess,
            StepOptions? options = null)
        {
            ValidateCondition(condition);
            enclosingScope?.EnsureOpen();
            workflow.EnsureUsable();
            var step = workflow.AddJob(
                args,
                options,
                batchId,
                enclosingScope,
                parentJobId,
                parentBatchId,
                condition,
                isAwaitingScope: true);
            HasContinuation = true;
            return step;
        }

        public IJobStep ContinueWith(
            string jobName,
            JsonElement args,
            ContinuationCondition condition = ContinuationCondition.OnSuccess,
            StepOptions? options = null)
        {
            ValidateCondition(condition);
            enclosingScope?.EnsureOpen();
            workflow.EnsureUsable();
            var step = workflow.AddDynamicJob(
                jobName,
                args,
                options,
                batchId,
                enclosingScope,
                parentJobId,
                parentBatchId,
                condition,
                isAwaitingScope: true);
            HasContinuation = true;
            return step;
        }

        public IBatchStep ContinueWithBatch(
            Action<IBatchBuilder> build,
            ContinuationCondition condition = ContinuationCondition.OnSuccess)
        {
            ArgumentNullException.ThrowIfNull(build);
            ValidateCondition(condition);
            enclosingScope?.EnsureOpen();
            workflow.EnsureUsable();
            var step = workflow.AddBatch(
                build,
                outerBatchId: batchId,
                enclosingScope,
                parentJobId,
                parentBatchId,
                condition,
                isAwaitingScope: true);
            HasContinuation = true;
            return step;
        }

        public ValueTask<WorkflowResult> SubmitAsync(CancellationToken ct = default) => workflow.SubmitAsync(ct);
    }

    private sealed class JobStep(FakeWorkflow workflow, JobId id, BatchId? batchId, BatchBuilder? enclosingScope)
        : NodeStep(workflow, parentJobId: id, parentBatchId: null, batchId, enclosingScope), IJobStep
    {
        public JobId Id { get; } = id;
    }

    private sealed class BatchStep(FakeWorkflow workflow, BatchId id, BatchId? outerBatchId, BatchBuilder? enclosingScope)
        : NodeStep(workflow, parentJobId: null, parentBatchId: id, batchId: outerBatchId, enclosingScope), IBatchStep
    {
        public BatchId Id { get; } = id;
    }
}
