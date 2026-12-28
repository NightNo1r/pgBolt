using System.Text.Json;
using Microsoft.Extensions.Time.Testing;

namespace PgBolt.Testing.Fakes.Tests;

public sealed class FakeJobClientTests
{
    private static readonly DateTimeOffset BaseTime = new(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task EnqueueTyped_WithJobMetadata_UsesDefaultsAndSerializesArgs()
    {
        var time = new FakeTimeProvider(BaseTime);
        var client = new FakeJobClient(time);

        var res = await client.EnqueueAsync(new SendEmailArgs("a@example.com", "Hi"), ct: TestContext.Current.CancellationToken);

        Assert.True(res.Created);
        Assert.NotNull(res.Id);

        var info = await client.GetAsync(res.Id!.Value, TestContext.Current.CancellationToken);
        Assert.NotNull(info);
        Assert.Equal("send-email", info.Name);
        Assert.Equal("emails", info.Queue);
        Assert.Equal(5, info.MaxAttempts);
        Assert.Equal((short)3, info.Priority);
        Assert.Equal(JobState.Enqueued, info.State);
        Assert.Equal(BaseTime, info.CreatedAt);
        Assert.Equal(BaseTime, info.RunAt);
        Assert.Equal("a@example.com", info.Args.GetProperty("To").GetString());

        var typed = Assert.Single(client.GetEnqueued<SendEmailArgs>());
        Assert.Equal("a@example.com", typed.To);
        Assert.Equal("Hi", typed.Subject);

        var record = Assert.Single(client.Jobs);
        Assert.Equal([TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(30)], record.RetryDelays);
    }

    [Fact]
    public async Task EnqueueTyped_WithoutMetadata_StoresTypedArgsAndFallbackDefaults()
    {
        var client = new FakeJobClient(new FakeTimeProvider(BaseTime));

        var res = await client.EnqueueAsync(new PlainArgs("hello"), ct: TestContext.Current.CancellationToken);
        Assert.True(res.Created);

        var info = await client.GetAsync(res.Id!.Value, TestContext.Current.CancellationToken);
        Assert.NotNull(info);
        Assert.Equal(nameof(PlainArgs), info.Name);
        Assert.Equal("default", info.Queue);
        Assert.Equal(10, info.MaxAttempts);
        Assert.Equal("hello", Assert.Single(client.GetEnqueued<PlainArgs>()).Payload);
    }

    [Fact]
    public async Task EnqueueDynamic_DeserializesInGetEnqueuedWhenTypeInfoRegistered()
    {
        var client = new FakeJobClient();
        var args = JsonSerializer.SerializeToElement(new SendEmailArgs("dyn@example.com", "Body"), TestJsonContext.Default.SendEmailArgs);

        var res = await client.EnqueueAsync("send-email", args, new EnqueueOptions { Queue = "vip", Priority = 9 }, TestContext.Current.CancellationToken);
        Assert.True(res.Created);

        var info = await client.GetAsync(res.Id!.Value, TestContext.Current.CancellationToken);
        Assert.NotNull(info);
        Assert.Equal("vip", info.Queue);
        Assert.Equal((short)9, info.Priority);
        Assert.Equal("dyn@example.com", Assert.Single(client.GetEnqueued<SendEmailArgs>()).To);
    }

    [Fact]
    public async Task Enqueue_DelayAndHeaders_CopiesHeadersDefensivelyAndSchedules()
    {
        var time = new FakeTimeProvider(BaseTime);
        var client = new FakeJobClient(time);
        var headers = new Dictionary<string, string> { ["trace-id"] = "abc" };

        var res = await client.EnqueueAsync(
            new SendEmailArgs("a@b.com", "Later"),
            new EnqueueOptions { Delay = TimeSpan.FromMinutes(5), Headers = headers },
            TestContext.Current.CancellationToken);

        headers["trace-id"] = "mutated";

        var record = Assert.Single(client.Jobs);
        Assert.Equal(JobState.Scheduled, record.State);
        Assert.Equal(BaseTime.AddMinutes(5), record.RunAt);
        Assert.Equal("abc", record.Headers!["trace-id"]);
        Assert.Equal(res.Id, record.Id);
    }

    [Fact]
    public async Task Enqueue_InvalidOptions_ThrowsArgumentException()
    {
        var client = new FakeJobClient();
        var ct = TestContext.Current.CancellationToken;

        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await client.EnqueueAsync(new PlainArgs("x"), new EnqueueOptions { RunAt = BaseTime, Delay = TimeSpan.FromSeconds(1) }, ct));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await client.EnqueueAsync(new PlainArgs("x"), new EnqueueOptions { Delay = TimeSpan.FromSeconds(-1) }, ct));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await client.EnqueueAsync(new PlainArgs("x"), new EnqueueOptions { MaxAttempts = 0 }, ct));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await client.EnqueueAsync(new PlainArgs("x"), new EnqueueOptions { Queue = "" }, ct));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await client.EnqueueAsync(new PlainArgs("x"), new EnqueueOptions { UniqueCooldown = TimeSpan.FromSeconds(-5) }, ct));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await client.EnqueueAsync(new PlainArgs("x"), new EnqueueOptions { RetryDelays = [TimeSpan.FromSeconds(-1)] }, ct));
    }

    [Fact]
    public async Task EnqueueMany_WithUniqueKeySelector_DeduplicatesPerItem()
    {
        var client = new FakeJobClient();
        var items = new[]
        {
            new ProcessItemArgs(1, "a"),
            new ProcessItemArgs(1, "dup"),
            new ProcessItemArgs(2, "b"),
        };

        var results = await client.EnqueueManyAsync(items, uniqueKeySelector: x => $"item:{x.Index}", ct: TestContext.Current.CancellationToken);

        Assert.Equal(3, results.Count);
        Assert.True(results[0].Created);
        Assert.False(results[1].Created);
        Assert.Equal(results[0].Id, results[1].Id);
        Assert.True(results[2].Created);
        Assert.Equal(2, client.Jobs.Count);

        var empty = await client.EnqueueManyAsync<ProcessItemArgs>([], ct: TestContext.Current.CancellationToken);
        Assert.Empty(empty);
    }

    [Fact]
    public async Task UniqueKey_SkipReplaceAndCooldown_BehavesAsSpecified()
    {
        var time = new FakeTimeProvider(BaseTime);
        var client = new FakeJobClient(time);
        var ct = TestContext.Current.CancellationToken;

        var first = await client.EnqueueAsync(
            new SendEmailArgs("first@example.com", "1"),
            new EnqueueOptions { UniqueKey = "k1", UniqueCooldown = TimeSpan.FromMinutes(10) },
            ct);
        Assert.True(first.Created);

        var skipped = await client.EnqueueAsync(
            new SendEmailArgs("second@example.com", "2"),
            new EnqueueOptions { UniqueKey = "k1", UniqueConflict = UniqueConflictPolicy.Skip },
            ct);
        Assert.False(skipped.Created);
        Assert.Equal(first.Id, skipped.Id);
        Assert.Equal("first@example.com", Assert.Single(client.GetEnqueued<SendEmailArgs>()).To);

        var replaced = await client.EnqueueAsync(
            new SendEmailArgs("third@example.com", "3"),
            new EnqueueOptions { UniqueKey = "k1", UniqueConflict = UniqueConflictPolicy.Replace, Priority = 7, UniqueCooldown = TimeSpan.FromMinutes(10) },
            ct);
        Assert.False(replaced.Created);
        Assert.Equal(first.Id, replaced.Id);
        Assert.Equal("third@example.com", Assert.Single(client.GetEnqueued<SendEmailArgs>()).To);
        Assert.Equal((short)7, Assert.Single(client.Jobs).Priority);

        Assert.True(client.MarkProcessing(first.Id!.Value));
        var replaceProcessing = await client.EnqueueAsync(
            new SendEmailArgs("fourth@example.com", "4"),
            new EnqueueOptions { UniqueKey = "k1", UniqueConflict = UniqueConflictPolicy.Replace },
            ct);
        Assert.False(replaceProcessing.Created);
        Assert.Equal("third@example.com", Assert.Single(client.GetEnqueued<SendEmailArgs>()).To);

        Assert.True(client.MarkSucceeded(first.Id!.Value));

        var duringCooldown = await client.EnqueueAsync(
            new SendEmailArgs("cool@example.com", "5"),
            new EnqueueOptions { UniqueKey = "k1" },
            ct);
        Assert.False(duringCooldown.Created);
        Assert.Null(duringCooldown.Id);

        time.Advance(TimeSpan.FromMinutes(10));
        var afterCooldown = await client.EnqueueAsync(
            new SendEmailArgs("after@example.com", "6"),
            new EnqueueOptions { UniqueKey = "k1" },
            ct);
        Assert.True(afterCooldown.Created);
        Assert.NotEqual(first.Id, afterCooldown.Id);
    }

    [Fact]
    public async Task CancelTriggerRequeue_StateTransitionsWork()
    {
        var time = new FakeTimeProvider(BaseTime);
        var client = new FakeJobClient(time);
        var ct = TestContext.Current.CancellationToken;

        Assert.Equal(CancelResult.NotFound, await client.CancelAsync(JobId.New(), ct: ct));
        Assert.False(await client.TriggerAsync(JobId.New(), ct));
        Assert.Equal(RequeueResult.NotFound, await client.RequeueAsync(JobId.New(), ct));

        var scheduled = await client.EnqueueAsync(new PlainArgs("s"), new EnqueueOptions { Delay = TimeSpan.FromMinutes(1) }, ct);
        Assert.True(await client.TriggerAsync(scheduled.Id!.Value, ct));
        var triggered = await client.GetAsync(scheduled.Id!.Value, ct);
        Assert.Equal(JobState.Enqueued, triggered!.State);
        Assert.Contains(triggered.Events, e => e.Kind == JobEventKind.Triggered);
        Assert.False(await client.TriggerAsync(scheduled.Id!.Value, ct));

        Assert.Equal(RequeueResult.NotTerminal, await client.RequeueAsync(scheduled.Id!.Value, ct));

        Assert.True(client.MarkProcessing(scheduled.Id!.Value));
        Assert.False(await client.TriggerAsync(scheduled.Id!.Value, ct));
        Assert.Equal(CancelResult.CancellationRequested, await client.CancelAsync(scheduled.Id!.Value, "stop", ct));
        Assert.True((await client.GetAsync(scheduled.Id!.Value, ct))!.CancellationRequested);

        Assert.True(client.MarkFailed(scheduled.Id!.Value, "boom"));
        Assert.Equal(CancelResult.AlreadyFinished, await client.CancelAsync(scheduled.Id!.Value, ct: ct));
        Assert.Equal(RequeueResult.Requeued, await client.RequeueAsync(scheduled.Id!.Value, ct));
        Assert.Equal(JobState.Enqueued, (await client.GetAsync(scheduled.Id!.Value, ct))!.State);

        Assert.Equal(CancelResult.Cancelled, await client.CancelAsync(scheduled.Id!.Value, "bye", ct));
        Assert.Equal(JobState.Cancelled, (await client.GetAsync(scheduled.Id!.Value, ct))!.State);
    }

    [Fact]
    public async Task Requeue_WhenUniqueKeyReacquired_ReturnsConflict()
    {
        var client = new FakeJobClient();
        var ct = TestContext.Current.CancellationToken;

        var first = await client.EnqueueAsync(new PlainArgs("1"), new EnqueueOptions { UniqueKey = "u" }, ct);
        Assert.True(client.MarkFailed(first.Id!.Value));

        var second = await client.EnqueueAsync(new PlainArgs("2"), new EnqueueOptions { UniqueKey = "u" }, ct);
        Assert.True(second.Created);

        Assert.Equal(RequeueResult.Conflict, await client.RequeueAsync(first.Id!.Value, ct));
    }

    [Fact]
    public async Task ListFailedAndRequeueMany_FilterAndHandleConflicts()
    {
        var time = new FakeTimeProvider(BaseTime);
        var client = new FakeJobClient(time);
        var ct = TestContext.Current.CancellationToken;

        var j1 = await client.EnqueueAsync(new SendEmailArgs("1@x", "s"), new EnqueueOptions { Queue = "q1", UniqueKey = "dup" }, ct);
        time.Advance(TimeSpan.FromSeconds(1));
        var j2 = await client.EnqueueAsync(new SendEmailArgs("2@x", "s"), new EnqueueOptions { Queue = "q1" }, ct);
        time.Advance(TimeSpan.FromSeconds(1));
        var j3 = await client.EnqueueAsync(new ProcessItemArgs(1, "p"), new EnqueueOptions { Queue = "q2" }, ct);

        client.MarkFailed(j1.Id!.Value, "err1");
        time.Advance(TimeSpan.FromSeconds(1));
        client.MarkFailed(j2.Id!.Value, "err2");
        time.Advance(TimeSpan.FromSeconds(1));
        client.MarkFailed(j3.Id!.Value, "err3");

        // Reacquire j1's unique key so bulk requeue skips j1 and requeues j2.
        await client.EnqueueAsync(new SendEmailArgs("new@x", "s"), new EnqueueOptions { Queue = "q1", UniqueKey = "dup" }, ct);

        var q1Failed = await client.ListFailedAsync(new FailedJobFilter(Queue: "q1"), ct);
        Assert.Equal(2, q1Failed.Count);
        Assert.True(q1Failed[0].Id.CompareTo(q1Failed[1].Id) > 0);

        var typedFailed = await client.ListFailedAsync(new FailedJobFilter(Type: "process-item"), ct);
        Assert.Single(typedFailed);
        Assert.Equal(j3.Id, typedFailed[0].Id);

        var paged = await client.ListFailedAsync(new FailedJobFilter(Queue: "q1", Limit: 1, After: q1Failed[0].Id), ct);
        Assert.Single(paged);
        Assert.Equal(q1Failed[1].Id, paged[0].Id);

        var afterOldest = await client.ListFailedAsync(new FailedJobFilter(Queue: "q1", Limit: 10, After: q1Failed[1].Id), ct);
        Assert.Empty(afterOldest);

        var timeWindow = await client.ListFailedAsync(
            new FailedJobFilter(FromUtc: BaseTime.AddSeconds(3), ToUtc: BaseTime.AddSeconds(3)), ct);
        Assert.Single(timeWindow);
        Assert.Equal(j2.Id, timeWindow[0].Id);

        var bulk = await client.RequeueManyAsync(new FailedJobFilter(Queue: "q1", Type: "send-email"), ct);
        Assert.Equal(new BulkRequeueResult(Requeued: 1, Skipped: 1), bulk);

        Assert.Equal(JobState.Failed, (await client.GetAsync(j1.Id!.Value, ct))!.State);
        Assert.Equal(JobState.Enqueued, (await client.GetAsync(j2.Id!.Value, ct))!.State);

        client.Clear();
        Assert.Empty(client.Jobs);
        Assert.Empty(client.Batches);
    }

    [Fact]
    public async Task ParallelEnqueue_IsThreadSafe()
    {
        var client = new FakeJobClient();
        var ct = TestContext.Current.CancellationToken;

        var tasks = Enumerable.Range(0, 50)
            .Select(i => client.EnqueueAsync(new ProcessItemArgs(i, $"v{i}"), ct: ct).AsTask())
            .ToArray();

        var results = await Task.WhenAll(tasks);

        Assert.All(results, r => Assert.True(r.Created));
        Assert.Equal(50, client.Jobs.Count);
    }

    [Fact]
    public async Task GetEnqueued_WithMixedDynamicJobTypes_FiltersByExpectedJobName()
    {
        var client = new FakeJobClient();
        var ct = TestContext.Current.CancellationToken;
        var emailJson = JsonSerializer.SerializeToElement(new SendEmailArgs("ok@example.com", "S"), TestJsonContext.Default.SendEmailArgs);
        var otherJson = JsonSerializer.SerializeToElement(new PlainArgs("unrelated"), TestJsonContext.Default.PlainArgs);

        await client.EnqueueAsync("send-email", emailJson, ct: ct);
        await client.EnqueueAsync("other-job", otherJson, ct: ct);

        var emails = client.GetEnqueued<SendEmailArgs>();
        var email = Assert.Single(emails);
        Assert.Equal("ok@example.com", email.To);
    }

    [Fact]
    public async Task EnqueueMany_IsAtomicAndValidatesUniqueKeys()
    {
        var client = new FakeJobClient();
        var ct = TestContext.Current.CancellationToken;

        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await client.EnqueueAsync(new PlainArgs("x"), new EnqueueOptions { UniqueKey = "pgbolt:reserved" }, ct));

        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await client.EnqueueManyAsync(
                [new ProcessItemArgs(1, "a")],
                new EnqueueOptions { UniqueKey = "shared" },
                ct: ct));

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await client.EnqueueManyAsync(
                [new ProcessItemArgs(1, "a"), new ProcessItemArgs(2, "b")],
                uniqueKeySelector: item => item.Index == 2 ? throw new InvalidOperationException("boom") : $"k:{item.Index}",
                ct: ct));
        Assert.Empty(client.Jobs);

        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await client.EnqueueManyAsync(
                [new ProcessItemArgs(1, "a")],
                uniqueKeySelector: _ => "pgbolt:bad",
                ct: ct));
        Assert.Empty(client.Jobs);
    }

    [Fact]
    public async Task EnqueueTyped_WithExplicitJsonOptions_OverridesStaticJobMetadataTypeInfo()
    {
        var customOptions = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
            TypeInfoResolver = SnakeCaseTestJsonContext.Default,
        };
        var client = new FakeJobClient(jsonOptions: customOptions);
        var ct = TestContext.Current.CancellationToken;

        var res = await client.EnqueueAsync(new SendEmailArgs("snake@example.com", "Subject"), ct: ct);
        var info = await client.GetAsync(res.Id!.Value, ct);

        Assert.NotNull(info);
        Assert.True(info.Args.TryGetProperty("to", out var toProp));
        Assert.Equal("snake@example.com", toProp.GetString());
        Assert.False(info.Args.TryGetProperty("To", out _));
    }

    [Fact]
    public async Task EnqueueMany_RejectsCooldownAndReplaceConflictPolicy()
    {
        var client = new FakeJobClient();
        var ct = TestContext.Current.CancellationToken;

        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await client.EnqueueManyAsync(
                [new ProcessItemArgs(1, "a")],
                new EnqueueOptions { UniqueCooldown = TimeSpan.FromSeconds(10) },
                ct: ct));

        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await client.EnqueueManyAsync(
                [new ProcessItemArgs(1, "a")],
                new EnqueueOptions { UniqueConflict = UniqueConflictPolicy.Replace },
                ct: ct));
    }

    [Fact]
    public async Task GetAndListMethods_PopulateHeadersAndCancelReason()
    {
        var client = new FakeJobClient();
        var ct = TestContext.Current.CancellationToken;
        var headers = new Dictionary<string, string> { ["tenant"] = "acme" };

        var enqueued = await client.EnqueueAsync(
            new SendEmailArgs("h@example.com", "Headers"),
            new EnqueueOptions { Headers = headers },
            ct);
        Assert.Equal(CancelResult.Cancelled, await client.CancelAsync(enqueued.Id!.Value, "user-cancel", ct));

        var cancelled = await client.GetAsync(enqueued.Id!.Value, ct);
        Assert.NotNull(cancelled);
        Assert.Equal("acme", cancelled.Headers!["tenant"]);
        Assert.Equal("user-cancel", cancelled.CancelReason);

        var failed = await client.EnqueueAsync(
            new SendEmailArgs("f@example.com", "Fail"),
            new EnqueueOptions { Headers = new Dictionary<string, string> { ["k"] = "v" } },
            ct);
        Assert.True(client.MarkFailed(failed.Id!.Value, "boom"));
        var failedInfo = Assert.Single(await client.ListFailedAsync(ct: ct));
        Assert.Equal("v", failedInfo.Headers!["k"]);

        IJobStep member = null!;
        var wf = client.Workflow();
        var batch = wf.StartBatch(b =>
            member = b.Enqueue(new ProcessItemArgs(1, "b"), new StepOptions { Headers = new Dictionary<string, string> { ["batch-h"] = "1" } }));
        await wf.SubmitAsync(ct);
        Assert.Equal(CancelResult.Cancelled, await client.CancelAsync(member.Id, "member-cancel", ct));

        var batchJob = Assert.Single(await client.ListBatchJobsAsync(batch.Id, ct: ct));
        Assert.Equal("1", batchJob.Headers!["batch-h"]);
        Assert.Equal("member-cancel", batchJob.CancelReason);
    }

    [Fact]
    public async Task EnqueueFilters_ExecuteOnEnqueueEnqueueManyAndAddToBatch()
    {
        var log = new List<string>();
        var client = new FakeJobClient(enqueueFilters:
        [
            new HeaderFilter("f1", "v1", log),
            new HeaderFilter("f2", "v2", log),
        ]);
        var ct = TestContext.Current.CancellationToken;

        var single = await client.EnqueueAsync(new SendEmailArgs("a@b.com", "1"), ct: ct);
        var singleInfo = await client.GetAsync(single.Id!.Value, ct);
        Assert.Equal("v1", singleInfo!.Headers!["f1"]);
        Assert.Equal("v2", singleInfo.Headers!["f2"]);
        Assert.Equal(["f1:enter", "f2:enter", "f2:exit", "f1:exit"], log);

        log.Clear();
        var dynamicJson = JsonSerializer.SerializeToElement(new PlainArgs("d"), TestJsonContext.Default.PlainArgs);
        var dynamicRes = await client.EnqueueAsync("plain-dyn", dynamicJson, ct: ct);
        var dynamicInfo = await client.GetAsync(dynamicRes.Id!.Value, ct);
        Assert.Equal("v1", dynamicInfo!.Headers!["f1"]);
        Assert.Equal("v2", dynamicInfo.Headers!["f2"]);

        var many = await client.EnqueueManyAsync([new ProcessItemArgs(1, "x"), new ProcessItemArgs(2, "y")], ct: ct);
        Assert.All(many, r => Assert.True(r.Created));
        foreach (var r in many)
        {
            var mi = await client.GetAsync(r.Id!.Value, ct);
            Assert.Equal("v1", mi!.Headers!["f1"]);
            Assert.Equal("v2", mi.Headers!["f2"]);
        }

        var wf = client.Workflow();
        var batch = wf.StartBatch(b => b.Enqueue(new ProcessItemArgs(3, "z")));
        await wf.SubmitAsync(ct);

        var added = await client.AddToBatchAsync(batch.Id, new ProcessItemArgs(4, "w"), ct: ct);
        var addedInfo = await client.GetAsync(added.Id!.Value, ct);
        Assert.Equal("v1", addedInfo!.Headers!["f1"]);
        Assert.Equal("v2", addedInfo.Headers!["f2"]);
    }

    [Fact]
    public async Task UniqueKey_ReplaceWithDifferentJobType_KeepsExistingJobUnchanged()
    {
        var client = new FakeJobClient(new FakeTimeProvider(BaseTime));
        var ct = TestContext.Current.CancellationToken;

        var first = await client.EnqueueAsync(
            new SendEmailArgs("first@example.com", "Subject"),
            new EnqueueOptions { UniqueKey = "k-type", Priority = 2, Queue = "emails" },
            ct);
        Assert.True(first.Created);

        var differentType = await client.EnqueueAsync(
            new ProcessItemArgs(42, "other"),
            new EnqueueOptions { UniqueKey = "k-type", UniqueConflict = UniqueConflictPolicy.Replace, Priority = 9, Queue = "other" },
            ct);

        Assert.False(differentType.Created);
        Assert.Equal(first.Id, differentType.Id);

        var record = Assert.Single(client.Jobs);
        Assert.Equal("send-email", record.Name);
        Assert.Equal("emails", record.Queue);
        Assert.Equal((short)2, record.Priority);
        Assert.Equal("first@example.com", record.Args.GetProperty("To").GetString());
        Assert.Equal("first@example.com", Assert.Single(client.GetEnqueued<SendEmailArgs>()).To);
        Assert.Empty(client.GetEnqueued<ProcessItemArgs>());
    }

    [Fact]
    public async Task ListFailed_OrdersByJobIdDescendingAndPaginatesDownward()
    {
        var client = new FakeJobClient(new FakeTimeProvider(BaseTime));
        var ct = TestContext.Current.CancellationToken;

        var ids = new List<JobId>();
        for (var i = 0; i < 3; i++)
        {
            var enqueued = await client.EnqueueAsync(new ProcessItemArgs(i, $"p{i}"), ct: ct);
            Assert.True(client.MarkFailed(enqueued.Id!.Value, $"err{i}"));
            ids.Add(enqueued.Id!.Value);
        }

        var expectedDesc = ids.OrderDescending().ToArray();

        var all = await client.ListFailedAsync(new FailedJobFilter(Limit: 10), ct);
        Assert.Equal(expectedDesc, all.Select(static j => j.Id).ToArray());

        var page1 = await client.ListFailedAsync(new FailedJobFilter(Limit: 2), ct);
        Assert.Equal(expectedDesc[..2], page1.Select(static j => j.Id).ToArray());

        var page2 = await client.ListFailedAsync(new FailedJobFilter(Limit: 2, After: page1[^1].Id), ct);
        Assert.Equal(expectedDesc[2..], page2.Select(static j => j.Id).ToArray());

        var page3 = await client.ListFailedAsync(new FailedJobFilter(Limit: 2, After: page2[^1].Id), ct);
        Assert.Empty(page3);
    }

    private sealed class HeaderFilter(string key, string value, List<string> log) : IEnqueueFilter
    {
        public async ValueTask<EnqueueResult> InvokeAsync(JobEnqueuingContext context, JobEnqueueDelegate next)
        {
            log.Add($"{key}:enter");
            context.Headers[key] = value;
            var result = await next();
            log.Add($"{key}:exit");
            return result;
        }
    }
}
