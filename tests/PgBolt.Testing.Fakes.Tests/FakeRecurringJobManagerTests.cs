using System.Text.Json;
using Microsoft.Extensions.Time.Testing;

namespace PgBolt.Testing.Fakes.Tests;

public sealed class FakeRecurringJobManagerTests
{
    private static readonly DateTimeOffset BaseTime = new(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task AddPauseResumeTriggerRemove_FullLifecycle()
    {
        var time = new FakeTimeProvider(BaseTime);
        var manager = new FakeRecurringJobManager(time);
        var ct = TestContext.Current.CancellationToken;

        await manager.AddOrUpdateAsync("daily-email", "0 9 * * *", new SendEmailArgs("ops@x", "Report"),
            new RecurringJobOptions { Queue = "emails", Priority = 4, Misfire = MisfirePolicy.CatchUp, Overlap = OverlapPolicy.Allow }, ct);

        var info = await manager.GetAsync("daily-email", ct);
        Assert.NotNull(info);
        Assert.Equal("send-email", info.JobName);
        Assert.Equal("emails", info.Queue);
        Assert.Equal((short)4, info.Priority);
        Assert.Equal(MisfirePolicy.CatchUp, info.Misfire);
        Assert.Equal(OverlapPolicy.Allow, info.Overlap);
        Assert.False(info.Paused);
        Assert.Equal(BaseTime, info.CreatedAt);

        time.Advance(TimeSpan.FromMinutes(10));
        Assert.True(await manager.PauseAsync("daily-email", "alice", ct));
        var paused = await manager.GetAsync("daily-email", ct);
        Assert.True(paused!.Paused);
        Assert.Equal(BaseTime.AddMinutes(10), paused.PausedAt);
        Assert.Equal("alice", paused.PausedBy);

        time.Advance(TimeSpan.FromMinutes(5));
        await manager.AddOrUpdateAsync("daily-email", "0 10 * * *", new SendEmailArgs("ops@x", "Updated"), ct: ct);
        var updated = await manager.GetAsync("daily-email", ct);
        Assert.Equal(BaseTime, updated!.CreatedAt);
        Assert.True(updated.Paused);
        Assert.Equal("0 10 * * *", updated.Cron);

        Assert.True(await manager.ResumeAsync("daily-email", "bob", ct));
        var resumed = await manager.GetAsync("daily-email", ct);
        Assert.False(resumed!.Paused);
        Assert.Null(resumed.PausedAt);
        Assert.Null(resumed.PausedBy);

        var overrideArgs = JsonSerializer.SerializeToElement(new SendEmailArgs("vip@x", "Manual"), TestJsonContext.Default.SendEmailArgs);
        var triggerResult = await manager.TriggerAsync("daily-email", overrideArgs, queueOverride: "urgent", priorityOverride: 10, ct: ct);
        Assert.NotNull(triggerResult);
        Assert.True(triggerResult.Value.Created);

        var triggered = Assert.Single(manager.Triggered);
        Assert.Equal("daily-email", triggered.Id);
        Assert.Equal("urgent", triggered.Queue);
        Assert.Equal((short)10, triggered.Priority);
        Assert.Equal("vip@x", triggered.Args.GetProperty("To").GetString());
        Assert.Equal(triggerResult.Value.Id, (await manager.GetAsync("daily-email", ct))!.LastJobId);

        Assert.Null(await manager.TriggerAsync("missing", ct));
        Assert.False(await manager.PauseAsync("missing", ct));
        Assert.False(await manager.ResumeAsync("missing", ct));
        Assert.True(await manager.RemoveAsync("daily-email", ct));
        Assert.False(await manager.RemoveAsync("daily-email", ct));
    }

    [Fact]
    public async Task ListAndDynamicAdd_SortedAndClearable()
    {
        var manager = new FakeRecurringJobManager();
        var ct = TestContext.Current.CancellationToken;
        var args = JsonSerializer.SerializeToElement(new PlainArgs("x"), TestJsonContext.Default.PlainArgs);

        await manager.AddOrUpdateAsync("z-job", "custom", "* * * * *", args, ct: ct);
        await manager.AddOrUpdateAsync("a-job", "custom", "* * * * *", args, ct: ct);

        var list = await manager.ListAsync(ct);
        Assert.Equal(["a-job", "z-job"], list.Select(x => x.Id).ToArray());

        manager.Clear();
        Assert.Empty(await manager.ListAsync(ct));
        Assert.Empty(manager.Triggered);
    }

    [Fact]
    public async Task AddOrUpdate_InvalidCronEnumsOrNegativeRetryDelays_Throws()
    {
        var manager = new FakeRecurringJobManager();
        var ct = TestContext.Current.CancellationToken;

        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await manager.AddOrUpdateAsync("j1", "   ", new PlainArgs("x"), ct: ct));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await manager.AddOrUpdateAsync("j1", "* * * * *", new PlainArgs("x"), new RecurringJobOptions { Misfire = (MisfirePolicy)99 }, ct));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await manager.AddOrUpdateAsync("j1", "* * * * *", new PlainArgs("x"), new RecurringJobOptions { Overlap = (OverlapPolicy)99 }, ct));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await manager.AddOrUpdateAsync("j1", "* * * * *", new PlainArgs("x"), new RecurringJobOptions { RetryDelays = [TimeSpan.FromSeconds(-1)] }, ct));
    }

    [Fact]
    public async Task AddOrUpdate_WithExplicitJsonOptions_OverridesStaticJobMetadataTypeInfo()
    {
        var customOptions = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
            TypeInfoResolver = SnakeCaseTestJsonContext.Default,
        };
        var manager = new FakeRecurringJobManager(jsonOptions: customOptions);
        var ct = TestContext.Current.CancellationToken;

        await manager.AddOrUpdateAsync("snake-email", "0 9 * * *", new SendEmailArgs("snake@example.com", "Hi"), ct: ct);

        var info = await manager.GetAsync("snake-email", ct);
        Assert.NotNull(info);
        Assert.Equal("send-email", info.JobName);
        Assert.True(info.Args.TryGetProperty("to", out var toProp));
        Assert.Equal("snake@example.com", toProp.GetString());
        Assert.False(info.Args.TryGetProperty("To", out _));
    }
}
