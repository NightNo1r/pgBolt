using Microsoft.Extensions.Time.Testing;

namespace PgBolt.Testing.Fakes.Tests;

public sealed class FakeWorkflowTests
{
    private static readonly DateTimeOffset BaseTime = new(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task Continuations_AllConditionsActivateOrCancelCorrectly()
    {
        var client = new FakeJobClient(new FakeTimeProvider(BaseTime));
        var ct = TestContext.Current.CancellationToken;

        var wf = client.Workflow();
        var root = wf.Enqueue(new PlainArgs("root"));
        var onSuccess = root.ContinueWith(new PlainArgs("ok"), ContinuationCondition.OnSuccess);
        var onAny = root.ContinueWith(new PlainArgs("any"), ContinuationCondition.OnAnyFinished);
        var onFailed = root.ContinueWith(new PlainArgs("fail"), ContinuationCondition.OnFailed);
        var onCancelled = root.ContinueWith(new PlainArgs("cancel"), ContinuationCondition.OnCancelled);
        await wf.SubmitAsync(ct);

        Assert.Equal(JobState.Awaiting, (await client.GetAsync(onSuccess.Id, ct))!.State);
        Assert.Equal(JobState.Awaiting, (await client.GetAsync(onAny.Id, ct))!.State);
        Assert.Equal(JobState.Awaiting, (await client.GetAsync(onFailed.Id, ct))!.State);
        Assert.Equal(JobState.Awaiting, (await client.GetAsync(onCancelled.Id, ct))!.State);

        Assert.True(client.MarkFailed(root.Id, "err"));
        Assert.Equal(JobState.Awaiting, (await client.GetAsync(onSuccess.Id, ct))!.State);
        Assert.Equal(JobState.Enqueued, (await client.GetAsync(onAny.Id, ct))!.State);
        Assert.Equal(JobState.Enqueued, (await client.GetAsync(onFailed.Id, ct))!.State);
        Assert.Equal(JobState.Awaiting, (await client.GetAsync(onCancelled.Id, ct))!.State);

        // Requeue root and succeed -> onSuccess activates.
        Assert.Equal(RequeueResult.Requeued, await client.RequeueAsync(root.Id, ct));
        Assert.True(client.MarkSucceeded(root.Id));
        Assert.Equal(JobState.Enqueued, (await client.GetAsync(onSuccess.Id, ct))!.State);

        // Cancel cascade on a second graph.
        var wf2 = client.Workflow();
        var r2 = wf2.Enqueue(new PlainArgs("r2"));
        var s2 = r2.ContinueWith(new PlainArgs("s2"), ContinuationCondition.OnSuccess);
        var c2 = r2.ContinueWith(new PlainArgs("c2"), ContinuationCondition.OnCancelled);
        await wf2.SubmitAsync(ct);

        Assert.Equal(CancelResult.Cancelled, await client.CancelAsync(r2.Id, "abort", ct));
        Assert.Equal(JobState.Cancelled, (await client.GetAsync(s2.Id, ct))!.State);
        Assert.Equal(JobState.Enqueued, (await client.GetAsync(c2.Id, ct))!.State);

        // Cancelled parent also cancels OnFailed; Succeeded parent cancels OnFailed & OnCancelled (matching PgBoltStore.Resolver.cs).
        var wf3 = client.Workflow();
        var r3 = wf3.Enqueue(new PlainArgs("r3"));
        var f3 = r3.ContinueWith(new PlainArgs("f3"), ContinuationCondition.OnFailed);
        var c3 = r3.ContinueWith(new PlainArgs("c3"), ContinuationCondition.OnCancelled);
        await wf3.SubmitAsync(ct);

        Assert.True(client.MarkSucceeded(r3.Id));
        Assert.Equal(JobState.Cancelled, (await client.GetAsync(f3.Id, ct))!.State);
        Assert.Equal(JobState.Cancelled, (await client.GetAsync(c3.Id, ct))!.State);

        var wf4 = client.Workflow();
        var r4 = wf4.Enqueue(new PlainArgs("r4"));
        var f4 = r4.ContinueWith(new PlainArgs("f4"), ContinuationCondition.OnFailed);
        var fb4 = r4.ContinueWithBatch(b => b.Enqueue(new PlainArgs("fb4")), ContinuationCondition.OnFailed);
        var sb4 = r4.ContinueWithBatch(b => b.Enqueue(new PlainArgs("sb4")), ContinuationCondition.OnSuccess);
        await wf4.SubmitAsync(ct);

        Assert.Equal(CancelResult.Cancelled, await client.CancelAsync(r4.Id, "stop", ct));
        Assert.Equal(JobState.Cancelled, (await client.GetAsync(f4.Id, ct))!.State);
        Assert.Equal(BatchState.Cancelled, (await client.GetBatchAsync(fb4.Id, ct))!.State);
        Assert.Equal(BatchState.Cancelled, (await client.GetBatchAsync(sb4.Id, ct))!.State);

        // Batch parent Succeeded cancels OnFailed & OnCancelled continuations.
        var wf5 = client.Workflow();
        IJobStep b5Job = null!;
        var b5 = wf5.StartBatch(b => b5Job = b.Enqueue(new PlainArgs("b5")));
        var b5Fail = b5.ContinueWith(new PlainArgs("b5-fail"), ContinuationCondition.OnFailed);
        var b5Cancel = b5.ContinueWith(new PlainArgs("b5-cancel"), ContinuationCondition.OnCancelled);
        await wf5.SubmitAsync(ct);

        Assert.True(client.MarkSucceeded(b5Job.Id));
        Assert.Equal(JobState.Cancelled, (await client.GetAsync(b5Fail.Id, ct))!.State);
        Assert.Equal(JobState.Cancelled, (await client.GetAsync(b5Cancel.Id, ct))!.State);
    }

    [Fact]
    public async Task NestedBatchesAndContinuations_TrackCountersAndActivateAfterCompletion()
    {
        var client = new FakeJobClient(new FakeTimeProvider(BaseTime));
        var ct = TestContext.Current.CancellationToken;

        IJobStep member1 = null!;
        IJobStep innerMember = null!;
        IBatchStep innerBatch = null!;

        var wf = client.Workflow(new WorkflowOptions { Timeout = TimeSpan.FromMinutes(30) });
        var outer = wf.StartBatch(b =>
        {
            var members = b.EnqueueMany([new ProcessItemArgs(1, "a")]);
            member1 = members[0];
            innerBatch = b.StartBatch(ib =>
            {
                innerMember = ib.Enqueue(new ProcessItemArgs(2, "b"));
            });
        });
        var afterOuter = outer.ContinueWith(new PlainArgs("done"));
        var result = await wf.SubmitAsync(ct);

        Assert.Equal(3, result.Jobs.Count);
        Assert.Equal(2, result.Batches.Count);
        Assert.Equal(BatchState.Active, (await client.GetBatchAsync(outer.Id, ct))!.State);
        Assert.Equal(2, (await client.GetBatchAsync(outer.Id, ct))!.Total);
        Assert.Equal(JobState.Awaiting, (await client.GetAsync(afterOuter.Id, ct))!.State);

        Assert.True(client.MarkSucceeded(member1.Id));
        Assert.Equal(BatchState.Active, (await client.GetBatchAsync(outer.Id, ct))!.State);

        Assert.True(client.MarkFailed(innerMember.Id, "oops"));
        Assert.Equal(BatchState.Failed, (await client.GetBatchAsync(innerBatch.Id, ct))!.State);
        Assert.Equal(BatchState.Failed, (await client.GetBatchAsync(outer.Id, ct))!.State);
        Assert.Equal(JobState.Awaiting, (await client.GetAsync(afterOuter.Id, ct))!.State);

        // Requeue failed inner member reopens inner and outer batches.
        Assert.Equal(RequeueResult.Requeued, await client.RequeueAsync(innerMember.Id, ct));
        Assert.Equal(BatchState.Active, (await client.GetBatchAsync(innerBatch.Id, ct))!.State);
        Assert.Equal(BatchState.Active, (await client.GetBatchAsync(outer.Id, ct))!.State);

        Assert.True(client.MarkSucceeded(innerMember.Id));
        Assert.Equal(BatchState.Succeeded, (await client.GetBatchAsync(innerBatch.Id, ct))!.State);
        Assert.Equal(BatchState.Succeeded, (await client.GetBatchAsync(outer.Id, ct))!.State);
        Assert.Equal(JobState.Enqueued, (await client.GetAsync(afterOuter.Id, ct))!.State);
    }

    [Fact]
    public async Task ContinueWithBatch_MemberContinuationIncludedInTotalAndAwaitsParent()
    {
        var client = new FakeJobClient();
        var ct = TestContext.Current.CancellationToken;

        IJobStep first = null!;
        IJobStep followUp = null!;
        var wf = client.Workflow();
        var root = wf.Enqueue(new PlainArgs("root"));
        var batch = root.ContinueWithBatch(b =>
        {
            first = b.Enqueue(new PlainArgs("first"));
            followUp = first.ContinueWith(new PlainArgs("follow-up"));
        });
        await wf.SubmitAsync(ct);

        var info = await client.GetBatchAsync(batch.Id, ct);
        Assert.Equal(BatchState.Awaiting, info!.State);
        Assert.Equal(2, info.Total);
        Assert.Equal(JobState.Awaiting, (await client.GetAsync(first.Id, ct))!.State);
        Assert.Equal(JobState.Awaiting, (await client.GetAsync(followUp.Id, ct))!.State);

        client.MarkSucceeded(root.Id);
        Assert.Equal(BatchState.Active, (await client.GetBatchAsync(batch.Id, ct))!.State);
        Assert.Equal(JobState.Enqueued, (await client.GetAsync(first.Id, ct))!.State);
        Assert.Equal(JobState.Awaiting, (await client.GetAsync(followUp.Id, ct))!.State);

        client.MarkSucceeded(first.Id);
        Assert.Equal(BatchState.Active, (await client.GetBatchAsync(batch.Id, ct))!.State);
        Assert.Equal(JobState.Enqueued, (await client.GetAsync(followUp.Id, ct))!.State);

        client.MarkSucceeded(followUp.Id);
        Assert.Equal(BatchState.Succeeded, (await client.GetBatchAsync(batch.Id, ct))!.State);
    }

    [Fact]
    public async Task AddToBatchAndListBatchJobs_SupportsPaginationAndRejectsTerminalOrUniqueKey()
    {
        var client = new FakeJobClient();
        var ct = TestContext.Current.CancellationToken;

        IJobStep initial = null!;
        var wf = client.Workflow();
        var batch = wf.StartBatch(b => initial = b.Enqueue(new ProcessItemArgs(1, "one")));
        await wf.SubmitAsync(ct);

        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await client.AddToBatchAsync(batch.Id, new ProcessItemArgs(9, "dup"), new EnqueueOptions { UniqueKey = "k" }, ct));

        var added = await client.AddToBatchAsync(batch.Id, new ProcessItemArgs(2, "two"), ct: ct);
        Assert.True(added.Created);

        var info = await client.GetBatchAsync(batch.Id, ct);
        Assert.Equal(BatchState.Active, info!.State);
        Assert.Equal(2, info.Total);

        var page1 = await client.ListBatchJobsAsync(batch.Id, limit: 1, ct: ct);
        Assert.Single(page1);
        var page2 = await client.ListBatchJobsAsync(batch.Id, limit: 10, after: page1[0].Id, ct: ct);
        Assert.Single(page2);
        Assert.NotEqual(page1[0].Id, page2[0].Id);

        Assert.True(client.MarkSucceeded(initial.Id));
        Assert.True(client.MarkSucceeded(added.Id!.Value));
        Assert.Equal(BatchState.Succeeded, (await client.GetBatchAsync(batch.Id, ct))!.State);

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await client.AddToBatchAsync(batch.Id, new ProcessItemArgs(3, "late"), ct: ct));

        IJobStep running = null!;
        var wf2 = client.Workflow();
        var cancelBatch = wf2.StartBatch(b => running = b.Enqueue(new PlainArgs("run")));
        await wf2.SubmitAsync(ct);
        Assert.True(client.MarkProcessing(running.Id));
        Assert.Equal(BatchCancelResult.CancellationRequested, await client.CancelBatchAsync(cancelBatch.Id, "stop", ct));

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await client.AddToBatchAsync(cancelBatch.Id, new PlainArgs("blocked"), ct: ct));

        await Assert.ThrowsAsync<ParentNotFoundException>(async () =>
            await client.AddToBatchAsync(BatchId.New(), new PlainArgs("missing"), ct: ct));
    }

    [Fact]
    public async Task CancelBatch_CancelsNestedAndMarksProcessingAsCancellationRequested()
    {
        var client = new FakeJobClient();
        var ct = TestContext.Current.CancellationToken;

        IJobStep running = null!;
        IJobStep pending = null!;
        IBatchStep nested = null!;

        var wf = client.Workflow();
        var outer = wf.StartBatch(b =>
        {
            running = b.Enqueue(new PlainArgs("run"));
            nested = b.StartBatch(ib => pending = ib.Enqueue(new PlainArgs("wait")));
        });
        await wf.SubmitAsync(ct);

        Assert.Equal(BatchCancelResult.NotFound, await client.CancelBatchAsync(BatchId.New(), "x", ct));
        Assert.True(client.MarkProcessing(running.Id));

        Assert.Equal(BatchCancelResult.CancellationRequested, await client.CancelBatchAsync(outer.Id, "shutdown", ct));
        Assert.Equal(BatchCancelResult.CancellationRequested, await client.CancelBatchAsync(outer.Id, "again", ct));

        Assert.True((await client.GetAsync(running.Id, ct))!.CancellationRequested);
        Assert.Equal(JobState.Cancelled, (await client.GetAsync(pending.Id, ct))!.State);
        Assert.Equal(BatchState.Cancelled, (await client.GetBatchAsync(nested.Id, ct))!.State);

        Assert.True(client.MarkSucceeded(running.Id));
        Assert.Equal(BatchState.Cancelled, (await client.GetBatchAsync(outer.Id, ct))!.State);
        Assert.Equal(BatchCancelResult.AlreadyFinished, await client.CancelBatchAsync(outer.Id, "late", ct));
    }

    [Fact]
    public async Task After_TerminalParentActivatesImmediately_MissingParentThrows()
    {
        var client = new FakeJobClient();
        var ct = TestContext.Current.CancellationToken;

        var existing = await client.EnqueueAsync(new PlainArgs("done"), ct: ct);
        client.MarkSucceeded(existing.Id!.Value);

        var wf = client.Workflow();
        var next = wf.After(existing.Id!.Value).ContinueWith(new PlainArgs("next"));
        await wf.SubmitAsync(ct);

        Assert.Equal(JobState.Enqueued, (await client.GetAsync(next.Id, ct))!.State);

        var badJobParent = client.Workflow();
        badJobParent.After(JobId.New()).ContinueWith(new PlainArgs("never"));
        await Assert.ThrowsAsync<ParentNotFoundException>(async () => await badJobParent.SubmitAsync(ct));

        var wrongKind = client.Workflow();
        wrongKind.After(new BatchId(existing.Id!.Value.Value)).ContinueWith(new PlainArgs("wrong"));
        await Assert.ThrowsAsync<ParentNotFoundException>(async () => await wrongKind.SubmitAsync(ct));
    }

    [Fact]
    public async Task UniqueKeyConflict_RollsBackEntireWorkflow()
    {
        var client = new FakeJobClient();
        var ct = TestContext.Current.CancellationToken;

        var active = await client.EnqueueAsync(new PlainArgs("active"), new EnqueueOptions { UniqueKey = "busy" }, ct);

        var wf = client.Workflow();
        wf.Enqueue(new PlainArgs("step1"));
        wf.Enqueue(new PlainArgs("step2"), new StepOptions { UniqueKey = "busy" });
        var ex = await Assert.ThrowsAsync<UniqueKeyConflictException>(async () => await wf.SubmitAsync(ct));

        Assert.Equal("busy", ex.UniqueKey);
        Assert.Equal(active.Id, ex.ExistingId);
        Assert.Single(client.Jobs);

        var dupInGraph = client.Workflow();
        dupInGraph.Enqueue(new PlainArgs("d1"), new StepOptions { UniqueKey = "same" });
        dupInGraph.Enqueue(new PlainArgs("d2"), new StepOptions { UniqueKey = "same" });
        await Assert.ThrowsAsync<UniqueKeyConflictException>(async () => await dupInGraph.SubmitAsync(ct));
        Assert.Single(client.Jobs);
    }

    [Fact]
    public async Task WorkflowGuards_EmptySubmitPoisonAndClosedScopeThrow()
    {
        var client = new FakeJobClient();
        var ct = TestContext.Current.CancellationToken;

        await Assert.ThrowsAsync<ArgumentException>(async () => await client.Workflow().SubmitAsync(ct));

        var dangling = client.Workflow();
        dangling.After(JobId.New());
        await Assert.ThrowsAsync<ArgumentException>(async () => await dangling.SubmitAsync(ct));

        var nullBuild = client.Workflow();
        Assert.Throws<ArgumentNullException>(() => nullBuild.StartBatch(null!));
        nullBuild.Enqueue(new PlainArgs("still-usable"));
        await nullBuild.SubmitAsync(ct);

        var poisoned = client.Workflow();
        Assert.Throws<ArgumentException>(() => poisoned.StartBatch(_ => { }));
        Assert.Throws<InvalidOperationException>(() => poisoned.Enqueue(new PlainArgs("bad")));
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await poisoned.SubmitAsync(ct));

        IBatchBuilder captured = null!;
        var insideSubmit = client.Workflow();
        Assert.Throws<InvalidOperationException>(() => insideSubmit.StartBatch(b =>
        {
            captured = b;
            b.Enqueue(new PlainArgs("x"));
            insideSubmit.SubmitAsync(ct).GetAwaiter().GetResult();
        }));
        Assert.Throws<InvalidOperationException>(() => captured.Enqueue(new PlainArgs("closed")));
    }

    [Fact]
    public async Task ContinueWithBatch_NestedBatchInsideAwaitingBatch_IsAwaitingAndRejectsScheduleOptions()
    {
        var client = new FakeJobClient();
        var ct = TestContext.Current.CancellationToken;

        IBatchStep innerBatch = null!;
        IJobStep innerJob = null!;
        var wf = client.Workflow();
        var root = wf.Enqueue(new PlainArgs("root"));
        var outerBatch = root.ContinueWithBatch(outer =>
        {
            Assert.Throws<ArgumentException>(() =>
                outer.Enqueue(new PlainArgs("delayed"), new StepOptions { Delay = TimeSpan.FromSeconds(5) }));

            innerBatch = outer.StartBatch(inner =>
            {
                Assert.Throws<ArgumentException>(() =>
                    inner.Enqueue(new PlainArgs("run-at"), new StepOptions { RunAt = BaseTime }));
                innerJob = inner.Enqueue(new PlainArgs("inner-job"));
            });
        });
        await wf.SubmitAsync(ct);

        Assert.Equal(BatchState.Awaiting, (await client.GetBatchAsync(outerBatch.Id, ct))!.State);
        Assert.Equal(BatchState.Awaiting, (await client.GetBatchAsync(innerBatch.Id, ct))!.State);
        Assert.Equal(JobState.Awaiting, (await client.GetAsync(innerJob.Id, ct))!.State);

        Assert.True(client.MarkSucceeded(root.Id));
        Assert.Equal(BatchState.Active, (await client.GetBatchAsync(outerBatch.Id, ct))!.State);
        Assert.Equal(BatchState.Active, (await client.GetBatchAsync(innerBatch.Id, ct))!.State);
        Assert.Equal(JobState.Enqueued, (await client.GetAsync(innerJob.Id, ct))!.State);
    }

    [Fact]
    public void BatchMemberContinueWith_AfterScopeClosed_ThrowsInvalidOperationException()
    {
        var client = new FakeJobClient();
        IJobStep member = null!;
        IBatchStep nested = null!;

        var wf = client.Workflow();
        wf.StartBatch(outer =>
        {
            member = outer.Enqueue(new PlainArgs("m"));
            nested = outer.StartBatch(inner => inner.Enqueue(new PlainArgs("n")));
            // nested belongs to outer scope, so ContinueWith works while outer is still open.
            nested.ContinueWith(new PlainArgs("after-nested-in-outer"));
        });

        Assert.Throws<InvalidOperationException>(() => member.ContinueWith(new PlainArgs("late-job")));
        Assert.Throws<InvalidOperationException>(() => member.ContinueWithBatch(b => b.Enqueue(new PlainArgs("late-batch"))));
        Assert.Throws<InvalidOperationException>(() => nested.ContinueWith(new PlainArgs("late-nested")));
    }

    [Fact]
    public async Task RequeueCancelledAndAddToNestedBatch_ResetsCancelFlagAndUpdatesOuterCounters()
    {
        var client = new FakeJobClient();
        var ct = TestContext.Current.CancellationToken;

        IJobStep innerMember = null!;
        IBatchStep innerBatch = null!;
        var wf = client.Workflow();
        var outerBatch = wf.StartBatch(outer =>
        {
            innerBatch = outer.StartBatch(inner => innerMember = inner.Enqueue(new PlainArgs("m1")));
        });
        await wf.SubmitAsync(ct);

        Assert.Equal(BatchCancelResult.CancellationRequested, await client.CancelBatchAsync(outerBatch.Id, "abort", ct));
        var cancelledOuter = await client.GetBatchAsync(outerBatch.Id, ct);
        Assert.Equal(BatchState.Cancelled, cancelledOuter!.State);
        Assert.Equal(1, cancelledOuter.Cancelled);

        // Requeue cancelled inner member: clears CancellationRequested and updates outer counters immediately.
        Assert.Equal(RequeueResult.Requeued, await client.RequeueAsync(innerMember.Id, ct));
        var reopenedInner = await client.GetBatchAsync(innerBatch.Id, ct);
        var reopenedOuter = await client.GetBatchAsync(outerBatch.Id, ct);
        Assert.Equal(BatchState.Active, reopenedInner!.State);
        Assert.False(reopenedInner.CancellationRequested);
        Assert.Equal(0, reopenedInner.Cancelled);
        Assert.Equal(BatchState.Active, reopenedOuter!.State);
        Assert.False(reopenedOuter.CancellationRequested);
        Assert.Equal(0, reopenedOuter.Cancelled);

        // Adding to the active nested batch increments total on both inner and outer batches.
        await client.AddToBatchAsync(innerBatch.Id, new PlainArgs("m2"), ct: ct);
        var afterAddInner = await client.GetBatchAsync(innerBatch.Id, ct);
        var afterAddOuter = await client.GetBatchAsync(outerBatch.Id, ct);
        Assert.Equal(BatchState.Active, afterAddInner!.State);
        Assert.Equal(2, afterAddInner.Total);
        Assert.Equal(BatchState.Active, afterAddOuter!.State);
        Assert.Equal(0, afterAddOuter.Succeeded);

        Assert.True(client.MarkSucceeded(innerMember.Id));
        Assert.Equal(BatchState.Active, (await client.GetBatchAsync(outerBatch.Id, ct))!.State);

        var m2 = (await client.ListBatchJobsAsync(innerBatch.Id, ct: ct)).Single(j => j.Id != innerMember.Id);
        Assert.True(client.MarkSucceeded(m2.Id));
        Assert.Equal(BatchState.Succeeded, (await client.GetBatchAsync(outerBatch.Id, ct))!.State);
        Assert.Equal(1, (await client.GetBatchAsync(outerBatch.Id, ct))!.Succeeded);

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await client.AddToBatchAsync(innerBatch.Id, new PlainArgs("m3-late"), ct: ct));
    }
}
