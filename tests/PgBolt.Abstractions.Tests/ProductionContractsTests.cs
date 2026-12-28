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
