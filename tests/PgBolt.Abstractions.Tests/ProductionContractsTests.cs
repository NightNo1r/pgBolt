using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;

namespace PgBolt.Abstractions.Tests;

public sealed class ProductionContractsTests
{
    [Fact]
    public void JobContext_exposes_queue_and_headers()
    {
        var id = JobId.New();
        var empty = new JobContext(id, "n", 1, 3, null, null, NullLogger.Instance);
        Assert.Null(empty.Queue);
        Assert.Null(empty.Headers);

        var headers = new Dictionary<string, string> { ["trace"] = "abc" };
        var populated = new JobContext(id, "n", 1, 3, null, null, NullLogger.Instance, queue: "mail", headers: headers);
        Assert.Equal("mail", populated.Queue);
        Assert.Equal("abc", populated.Headers!["trace"]);

        Assert.Equal("only-q", new JobContext(id, "n", 1, 3, null, null, NullLogger.Instance, queue: "only-q").Queue);
        Assert.Null(new JobContext(id, "n", 1, 3, null, null, NullLogger.Instance, queue: "only-q").Headers);
        Assert.Same(headers, new JobContext(id, "n", 1, 3, null, null, NullLogger.Instance, headers: headers).Headers);
    }

    [Fact]
    public void EnqueueOptions_and_workflow_options_expose_new_properties()
    {
        var headers = new Dictionary<string, string> { ["tenant"] = "t1" };
        var opts = new EnqueueOptions
        {
            Headers = headers,
            UniqueConflict = UniqueConflictPolicy.Replace,
            UniqueCooldown = TimeSpan.FromMinutes(5),
        };
        Assert.Same(headers, opts.Headers);
        Assert.Equal(UniqueConflictPolicy.Replace, opts.UniqueConflict);
        Assert.Equal(TimeSpan.FromMinutes(5), opts.UniqueCooldown);
        Assert.Equal(UniqueConflictPolicy.Skip, new EnqueueOptions().UniqueConflict);
        Assert.Equal(0, (int)UniqueConflictPolicy.Skip);
        Assert.Equal(1, (int)UniqueConflictPolicy.Replace);

        var stepOpts = new StepOptions { Headers = headers };
        Assert.Same(headers, stepOpts.Headers);

        var wfOpts = new WorkflowOptions { Timeout = TimeSpan.FromHours(1) };
        Assert.Equal(TimeSpan.FromHours(1), wfOpts.Timeout);
    }

    [Fact]
    public void ContinuationCondition_values_match_expected_codes()
    {
        Assert.Equal(0, (int)ContinuationCondition.OnSuccess);
        Assert.Equal(1, (int)ContinuationCondition.OnAnyFinished);
        Assert.Equal(2, (int)ContinuationCondition.OnFailed);
        Assert.Equal(3, (int)ContinuationCondition.OnCancelled);
    }

    [Fact]
    public void JobAliasAttribute_allows_multiple_and_carries_name()
    {
        var usage = (AttributeUsageAttribute)Attribute.GetCustomAttribute(typeof(JobAliasAttribute), typeof(AttributeUsageAttribute))!;
        Assert.True(usage.AllowMultiple);
        Assert.False(usage.Inherited);
        Assert.Equal(AttributeTargets.Class | AttributeTargets.Struct, usage.ValidOn);

        var attr = new JobAliasAttribute("old.job");
        Assert.Equal("old.job", attr.Name);
    }

    [Fact]
    public void JobDescriptor_Aliases_participate_in_equality_and_hash()
    {
        var a = new JobDescriptor("x", "q", 3, 1, [1]) { Aliases = ["old.a", "old.b"] };
        var b = new JobDescriptor("x", "q", 3, 1, [1]) { Aliases = ["old.a", "old.b"] };
        var c = new JobDescriptor("x", "q", 3, 1, [1]) { Aliases = ["old.a", "old.c"] };
        var d = new JobDescriptor("x", "q", 3, 1, [1]);
        var e = new JobDescriptor("x", "q", 3, 1, [1]) { Aliases = [] };

        Assert.True(a.SameAs(b));
        Assert.Equal(a.GetHashCode(), b.GetHashCode());
        Assert.False(a.SameAs(c));
        Assert.False(a.SameAs(d));
        Assert.False(d.SameAs(e));
    }

    [Fact]
    public void RecurringJobInfo_paused_fields_default_to_null()
    {
        using var doc = JsonDocument.Parse("{}");
        var now = DateTimeOffset.UtcNow;
        var info = new RecurringJobInfo(
            "r", "job", doc.RootElement.Clone(), "* * * * *", "UTC",
            MisfirePolicy.FireOnce, TimeSpan.FromDays(1), OverlapPolicy.Skip,
            null, null, null, null, null, false, null, null, null, null, now, now);

        Assert.Null(info.PausedAt);
        Assert.Null(info.PausedBy);

        var paused = info with { Paused = true, PausedAt = now, PausedBy = "admin" };
        Assert.Equal(now, paused.PausedAt);
        Assert.Equal("admin", paused.PausedBy);
    }

    [Fact]
    public async Task IJobClient_default_interface_methods_delegate_or_throw()
    {
        var ct = TestContext.Current.CancellationToken;
        var id = BatchId.New();
        IJobClient client = new MinimalJobClient();

        Assert.Equal(BatchCancelResult.CancellationRequested, await client.CancelBatchAsync(id, "stop", ct));
        await Assert.ThrowsAsync<NotSupportedException>(() => client.ListFailedAsync(ct: ct).AsTask());
        await Assert.ThrowsAsync<NotSupportedException>(() => client.RequeueManyAsync(new FailedJobFilter(), ct).AsTask());
        await Assert.ThrowsAsync<NotSupportedException>(() => client.ListBatchJobsAsync(id, ct: ct).AsTask());
        await Assert.ThrowsAsync<NotSupportedException>(() => client.AddToBatchAsync(id, 42, ct: ct).AsTask());

        var bulk = new BulkRequeueResult(3, 1);
        Assert.Equal((3, 1), (bulk.Requeued, bulk.Skipped));
    }

    [Fact]
    public async Task IRecurringJobManager_default_interface_methods_delegate_or_throw()
    {
        var ct = TestContext.Current.CancellationToken;
        var triggeredId = JobId.New();
        IRecurringJobManager manager = new MinimalRecurringManager(triggeredId);

        Assert.True(await manager.PauseAsync("r", "ops", ct));
        Assert.True(await manager.ResumeAsync("r", "ops", ct));
        Assert.Equal(new EnqueueResult(triggeredId, true), await manager.TriggerAsync("r", argsOverride: null, ct: ct));
        await Assert.ThrowsAsync<NotSupportedException>(() => manager.ListAsync(ct).AsTask());
    }

    [Fact]
    public void JobEnqueuingContext_handles_lazy_headers_and_mutation()
    {
        var ctx = new JobEnqueuingContext("job", "default", 0, null, null, null, 5, null);
        Assert.False(ctx.HasHeaders);
        ctx.Headers["k"] = "v";
        Assert.True(ctx.HasHeaders);
        Assert.Equal("v", ctx.Headers["k"]);

        var copied = new JobEnqueuingContext("job", "default", 0, null, null, null, 5, null, new Dictionary<string, string> { ["a"] = "1" }, TestContext.Current.CancellationToken);
        Assert.True(copied.HasHeaders);
        Assert.Equal("1", copied.Headers["a"]);
        Assert.Equal(TestContext.Current.CancellationToken, copied.CancellationToken);
    }

    [Fact]
    public async Task JobFailureContext_and_handler_carry_failure_details()
    {
        var ct = TestContext.Current.CancellationToken;
        var id = JobId.New();
        var batchId = BatchId.New();
        var failedAt = DateTimeOffset.UtcNow;
        var headers = new Dictionary<string, string> { ["k"] = "v" };
        var failure = new JobFailureContext(id, "mail.send", "mail", 5, 5, "boom", "trace", "Aborted", batchId, headers, failedAt);

        JobFailureContext? observed = null;
        IJobFailureHandler handler = new RecordingFailureHandler(ctx => observed = ctx);
        await handler.OnJobFailedAsync(failure, ct);

        Assert.Equal(failure, observed);
        Assert.Equal((id, "mail.send", "mail", 5, 5, "boom", "trace", "Aborted", batchId, failedAt),
            (failure.JobId, failure.JobName, failure.Queue, failure.Attempt, failure.MaxAttempts, failure.ErrorMessage,
                failure.ExceptionDetails, failure.FailureKind, failure.BatchId, failure.FailedAt));
        Assert.Same(headers, failure.Headers);
    }

    [Fact]
    public void JobPayloadProtector_round_trips_bytes()
    {
        IJobPayloadProtector protector = new XorProtector(0x5A);
        ReadOnlyMemory<byte> plain = new byte[] { 1, 2, 3, 4 };
        var protectedBytes = protector.Protect("orders.pay", plain);
        Assert.NotEqual(plain.ToArray(), protectedBytes.ToArray());

        var restored = protector.Unprotect("orders.pay", protectedBytes);
        Assert.Equal(plain.ToArray(), restored.ToArray());
    }

    [Fact]
    public async Task JobContext_hooks_progress_checkpoint_and_heartbeat()
    {
        var ct = TestContext.Current.CancellationToken;
        var id = JobId.New();

        // Without hooks or checkpoint, OptionalMetadata stays unallocated.
        var empty = new JobContext(id, "n", 1, 3, null, null, NullLogger.Instance, queue: "q");
        Assert.True(empty.CheckpointUtf8.IsEmpty);
        await empty.ReportProgressAsync(50, "half", ct);
        await empty.SaveCheckpointAsync(new byte[] { 1 }, ct);
        empty.Heartbeat();

        var optionalField = typeof(JobContext).GetField("_optional",
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic);
        Assert.NotNull(optionalField);
        Assert.Null(optionalField.GetValue(empty));

        // Passing only hooks still avoids allocating OptionalMetadata.
        var hooks = new RecordingExecutionHooks();
        var hooked = new JobContext(id, "n", 1, 3, null, null, NullLogger.Instance, hooks: hooks);
        Assert.Null(optionalField.GetValue(hooked));

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => hooked.ReportProgressAsync(-1, ct: ct).AsTask());
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => hooked.ReportProgressAsync(101, ct: ct).AsTask());
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => empty.ReportProgressAsync(-1, ct: ct).AsTask());
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => empty.ReportProgressAsync(101, ct: ct).AsTask());

        await hooked.ReportProgressAsync(0, "start", ct);
        await hooked.ReportProgressAsync(100, "done", ct);
        Assert.Equal([(0, "start"), (100, "done")], hooks.ProgressReports);

        var checkpoint = new byte[] { 10, 20, 30 };
        await hooked.SaveCheckpointAsync(checkpoint, ct);
        Assert.Equal(checkpoint, hooks.SavedCheckpoint.ToArray());

        hooked.Heartbeat();
        Assert.Equal(1, hooks.Heartbeats);

        var withCheckpoint = new JobContext(id, "n", 1, 3, null, null, NullLogger.Instance, checkpointUtf8: checkpoint);
        Assert.Equal(checkpoint, withCheckpoint.CheckpointUtf8.ToArray());
        Assert.NotNull(optionalField.GetValue(withCheckpoint));
    }

    [Fact]
    public void Enterprise_options_and_records_expose_defaults()
    {
        var enqueueResult = new EnqueueResult(JobId.New(), true);
        Assert.False(enqueueResult.Replaced);
        Assert.True((enqueueResult with { Replaced = true }).Replaced);

        var batchId = BatchId.New();
        Assert.Null(new FailedJobFilter().BatchId);
        Assert.Equal(batchId, new FailedJobFilter(BatchId: batchId).BatchId);

        Assert.Equal(0, (int)UniqueKeyScope.Global);
        Assert.Equal(1, (int)UniqueKeyScope.Queue);
        Assert.Equal(2, (int)UniqueKeyScope.JobType);
        Assert.Equal(0, (int)UniqueCooldownTrigger.OnSucceeded);
        Assert.Equal(1, (int)UniqueCooldownTrigger.OnTerminal);

        var enqueueOpts = new EnqueueOptions();
        Assert.Equal(UniqueKeyScope.Global, enqueueOpts.UniqueScope);
        Assert.Equal(UniqueCooldownTrigger.OnSucceeded, enqueueOpts.UniqueCooldownTrigger);

        var customEnqueueOpts = new EnqueueOptions
        {
            UniqueScope = UniqueKeyScope.Queue,
            UniqueCooldownTrigger = UniqueCooldownTrigger.OnTerminal,
        };
        Assert.Equal(UniqueKeyScope.Queue, customEnqueueOpts.UniqueScope);
        Assert.Equal(UniqueCooldownTrigger.OnTerminal, customEnqueueOpts.UniqueCooldownTrigger);

        var stepOpts = new StepOptions();
        Assert.Equal(UniqueConflictPolicy.Skip, stepOpts.UniqueConflict);
        Assert.Null(stepOpts.UniqueCooldown);

        var customStepOpts = new StepOptions
        {
            UniqueConflict = UniqueConflictPolicy.Replace,
            UniqueCooldown = TimeSpan.FromSeconds(30),
        };
        Assert.Equal(UniqueConflictPolicy.Replace, customStepOpts.UniqueConflict);
        Assert.Equal(TimeSpan.FromSeconds(30), customStepOpts.UniqueCooldown);

        var defaultBatchOpts = new BatchOptions();
        Assert.Null(defaultBatchOpts.Timeout);
        Assert.Null(defaultBatchOpts.ParentBatchId);
        var batchOpts = new BatchOptions(TimeSpan.FromMinutes(10), batchId);
        Assert.Equal(TimeSpan.FromMinutes(10), batchOpts.Timeout);
        Assert.Equal(batchId, batchOpts.ParentBatchId);

        using var doc = JsonDocument.Parse("{}");
        var info = new JobInfo(JobId.New(), "n", "q", 0, JobState.Processing, 1, 3, DateTimeOffset.UtcNow, null, null, null,
            null, null, false, doc.RootElement.Clone(), []);
        Assert.Null(info.Progress);
        Assert.Null(info.ProgressMessage);
        var progressed = info with { Progress = 42, ProgressMessage = "working" };
        Assert.Equal((42, "working"), (progressed.Progress, progressed.ProgressMessage));
    }

    [Fact]
    public void QueueSettings_preserves_pause_and_rate_limit_semantics()
    {
        var baseSettings = new QueueSettings(
            "mail", 4, 1, "srv-1",
            OverrideConcurrencySet: false, OverrideMaxConcurrency: null, OverrideConcurrencyUpdatedBy: null, OverrideConcurrencyUpdatedAt: null,
            OverrideWeightSet: false, OverrideWeight: null, OverrideWeightUpdatedBy: null, OverrideWeightUpdatedAt: null);
        Assert.False(baseSettings.Paused);
        Assert.Null(baseSettings.ClusterMaxJobsPerSecond);

        var zeroLimit = baseSettings with { OverrideConcurrencySet = true, OverrideMaxConcurrency = 0 };
        Assert.True(zeroLimit.Paused);
        Assert.False(zeroLimit.ExplicitlyPaused);
        Assert.Equal(zeroLimit, zeroLimit with { ExplicitlyPaused = zeroLimit.ExplicitlyPaused });
        Assert.False((zeroLimit with { OverrideMaxConcurrency = 5 }).Paused);

        var explicitPause = new QueueSettings(
            "mail", 4, 1, "srv-1",
            false, null, null, null, false, null, null, null,
            ExplicitlyPaused: true, ClusterMaxJobsPerSecond: 12.5);
        Assert.True(explicitPause.Paused);
        Assert.True(explicitPause.ExplicitlyPaused);
        Assert.Equal(12.5, explicitPause.ClusterMaxJobsPerSecond);

        var resumed = explicitPause with { ExplicitlyPaused = false };
        Assert.False(resumed.Paused);
        Assert.Equal(12.5, resumed.ClusterMaxJobsPerSecond);
    }

    [Fact]
    public async Task New_default_interface_methods_delegate_or_throw()
    {
        var ct = TestContext.Current.CancellationToken;
        var jobId = JobId.New();
        var batchId = BatchId.New();

        IJobClient client = new MinimalJobClient();
        await Assert.ThrowsAsync<NotSupportedException>(() => client.DeleteAsync(jobId, ct).AsTask());
        await Assert.ThrowsAsync<NotSupportedException>(() => client.PurgeFailedAsync(ct: ct).AsTask());
        await Assert.ThrowsAsync<NotSupportedException>(() => client.RescheduleAsync(jobId, DateTimeOffset.UtcNow, ct).AsTask());
        await Assert.ThrowsAsync<NotSupportedException>(() => client.RescheduleAsync(jobId, TimeSpan.FromMinutes(1), ct).AsTask());
        await Assert.ThrowsAsync<NotSupportedException>(() => client.CreateOpenBatchAsync(ct: ct).AsTask());
        await Assert.ThrowsAsync<NotSupportedException>(() => client.AddManyToBatchAsync<int>(batchId, [1, 2], ct: ct).AsTask());
        await Assert.ThrowsAsync<NotSupportedException>(() => client.SealBatchAsync(batchId, ct).AsTask());
        await Assert.ThrowsAsync<NotSupportedException>(() => client.ListBatchJobsAsync(batchId, state: null, ct: ct).AsTask());
        await Assert.ThrowsAsync<NotSupportedException>(() => client.ListBatchJobsAsync(batchId, state: JobState.Failed, ct: ct).AsTask());

        IJobClient batchClient = new BatchListingJobClient();
        Assert.Empty(await batchClient.ListBatchJobsAsync(batchId, state: null, ct: ct));
        await Assert.ThrowsAsync<NotSupportedException>(() => batchClient.ListBatchJobsAsync(batchId, state: JobState.Failed, ct: ct).AsTask());

        IQueueSettingsManager settings = new MinimalQueueSettingsManager();
        await Assert.ThrowsAsync<NotSupportedException>(() => settings.PauseQueueAsync("mail", ct).AsTask());
        await Assert.ThrowsAsync<NotSupportedException>(() => settings.ResumeQueueAsync("mail", ct).AsTask());
        await Assert.ThrowsAsync<NotSupportedException>(() => settings.SetClusterRateLimitAsync("mail", 5.0, ct).AsTask());
    }

    private sealed class RecordingFailureHandler(Action<JobFailureContext> record) : IJobFailureHandler
    {
        public ValueTask OnJobFailedAsync(JobFailureContext context, CancellationToken ct)
        {
            record(context);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class XorProtector(byte key) : IJobPayloadProtector
    {
        public ReadOnlyMemory<byte> Protect(string jobType, ReadOnlyMemory<byte> plainUtf8) => Transform(plainUtf8);
        public ReadOnlyMemory<byte> Unprotect(string jobType, ReadOnlyMemory<byte> storedUtf8) => Transform(storedUtf8);

        private ReadOnlyMemory<byte> Transform(ReadOnlyMemory<byte> input)
        {
            var output = new byte[input.Length];
            var span = input.Span;
            for (var i = 0; i < span.Length; i++)
            {
                output[i] = (byte)(span[i] ^ key);
            }

            return output;
        }
    }

    private sealed class RecordingExecutionHooks : IJobExecutionHooks
    {
        public List<(int Percent, string? Message)> ProgressReports { get; } = [];
        public ReadOnlyMemory<byte> SavedCheckpoint { get; private set; }
        public int Heartbeats { get; private set; }

        public ValueTask ReportProgressAsync(int percent, string? message, CancellationToken ct)
        {
            ProgressReports.Add((percent, message));
            return ValueTask.CompletedTask;
        }

        public ValueTask SaveCheckpointAsync(ReadOnlyMemory<byte> checkpointUtf8, CancellationToken ct)
        {
            SavedCheckpoint = checkpointUtf8;
            return ValueTask.CompletedTask;
        }

        public void PulseHeartbeat() => Heartbeats++;
    }

    private sealed class BatchListingJobClient : IJobClient
    {
        public ValueTask<EnqueueResult> EnqueueAsync<TArgs>(TArgs args, EnqueueOptions? options = null, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<IReadOnlyList<EnqueueResult>> EnqueueManyAsync<TArgs>(IReadOnlyList<TArgs> args, EnqueueOptions? options = null, Func<TArgs, string?>? uniqueKeySelector = null, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<EnqueueResult> EnqueueAsync(string jobName, JsonElement args, EnqueueOptions? options = null, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<CancelResult> CancelAsync(JobId id, string? reason = null, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<bool> TriggerAsync(JobId id, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<RequeueResult> RequeueAsync(JobId id, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<JobInfo?> GetAsync(JobId id, CancellationToken ct = default) => throw new NotImplementedException();
        public IWorkflow Workflow(WorkflowOptions? options = null) => throw new NotImplementedException();
        public ValueTask<BatchCancelResult> CancelBatchAsync(BatchId id, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<BatchInfo?> GetBatchAsync(BatchId id, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<IReadOnlyList<JobInfo>> ListBatchJobsAsync(BatchId id, int limit = 100, JobId? after = null, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<JobInfo>>([]);
    }

    private sealed class MinimalQueueSettingsManager : IQueueSettingsManager
    {
        public ValueTask<IReadOnlyList<QueueSettings>> ListAsync(CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<QueueSettings?> GetAsync(string queue, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask SetConcurrencyOverrideAsync(string queue, int? maxConcurrency, string? updatedBy = null, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask ResetConcurrencyOverrideAsync(string queue, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask SetWeightOverrideAsync(string queue, int? weight, string? updatedBy = null, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask ResetWeightOverrideAsync(string queue, CancellationToken ct = default) => throw new NotImplementedException();
        public void InvalidateCache() { }
    }

    private sealed class MinimalJobClient : IJobClient
    {
        public ValueTask<EnqueueResult> EnqueueAsync<TArgs>(TArgs args, EnqueueOptions? options = null, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<IReadOnlyList<EnqueueResult>> EnqueueManyAsync<TArgs>(IReadOnlyList<TArgs> args, EnqueueOptions? options = null, Func<TArgs, string?>? uniqueKeySelector = null, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<EnqueueResult> EnqueueAsync(string jobName, JsonElement args, EnqueueOptions? options = null, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<CancelResult> CancelAsync(JobId id, string? reason = null, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<bool> TriggerAsync(JobId id, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<RequeueResult> RequeueAsync(JobId id, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<JobInfo?> GetAsync(JobId id, CancellationToken ct = default) => throw new NotImplementedException();
        public IWorkflow Workflow(WorkflowOptions? options = null) => throw new NotImplementedException();
        public ValueTask<BatchCancelResult> CancelBatchAsync(BatchId id, CancellationToken ct = default) => ValueTask.FromResult(BatchCancelResult.CancellationRequested);
        public ValueTask<BatchInfo?> GetBatchAsync(BatchId id, CancellationToken ct = default) => throw new NotImplementedException();
    }

    private sealed class MinimalRecurringManager(JobId triggeredId) : IRecurringJobManager
    {
        public ValueTask AddOrUpdateAsync<TArgs>(string id, string cron, TArgs args, RecurringJobOptions? options = null, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask AddOrUpdateAsync(string id, string jobName, string cron, JsonElement args, RecurringJobOptions? options = null, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<bool> RemoveAsync(string id, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<bool> PauseAsync(string id, CancellationToken ct = default) => ValueTask.FromResult(true);
        public ValueTask<bool> ResumeAsync(string id, CancellationToken ct = default) => ValueTask.FromResult(true);
        public ValueTask<EnqueueResult?> TriggerAsync(string id, CancellationToken ct = default) => ValueTask.FromResult<EnqueueResult?>(new EnqueueResult(triggeredId, true));
        public ValueTask<RecurringJobInfo?> GetAsync(string id, CancellationToken ct = default) => throw new NotImplementedException();
    }
}
