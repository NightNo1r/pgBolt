using Microsoft.Extensions.Time.Testing;

namespace PgBolt.Testing.Fakes.Tests;

public sealed class FakeQueueSettingsManagerTests
{
    private static readonly DateTimeOffset BaseTime = new(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task ConcurrencyAndWeightOverrides_AreIndependentAndRespectDefaults()
    {
        var time = new FakeTimeProvider(BaseTime);
        var manager = new FakeQueueSettingsManager(time);
        var ct = TestContext.Current.CancellationToken;

        Assert.Null(await manager.GetAsync("emails", ct));

        manager.Seed(new QueueSettings(
            "emails",
            DefaultMaxConcurrency: 8,
            DefaultWeight: 5,
            DefaultPublishedBy: "srv-1",
            OverrideConcurrencySet: false,
            OverrideMaxConcurrency: null,
            OverrideConcurrencyUpdatedBy: null,
            OverrideConcurrencyUpdatedAt: null,
            OverrideWeightSet: false,
            OverrideWeight: null,
            OverrideWeightUpdatedBy: null,
            OverrideWeightUpdatedAt: null));

        await manager.SetConcurrencyOverrideAsync("emails", 0, "ops", ct);
        var paused = await manager.GetAsync("emails", ct);
        Assert.True(paused!.Paused);
        Assert.Equal(0, paused.EffectiveMaxConcurrency);
        Assert.Equal(5, paused.EffectiveWeight);
        Assert.Equal("ops", paused.OverrideConcurrencyUpdatedBy);
        Assert.Equal(BaseTime, paused.OverrideConcurrencyUpdatedAt);

        time.Advance(TimeSpan.FromMinutes(1));
        await manager.SetWeightOverrideAsync("emails", 20, "lead", ct);
        await manager.ResetConcurrencyOverrideAsync("emails", ct);
        var afterReset = await manager.GetAsync("emails", ct);
        Assert.False(afterReset!.Paused);
        Assert.Equal(8, afterReset.EffectiveMaxConcurrency);
        Assert.Equal(20, afterReset.EffectiveWeight);
        Assert.Equal("lead", afterReset.OverrideWeightUpdatedBy);

        await manager.ResetWeightOverrideAsync("emails", ct);
        Assert.Equal(5, (await manager.GetAsync("emails", ct))!.EffectiveWeight);

        await manager.SetConcurrencyOverrideAsync("new-queue", 3, ct: ct);
        Assert.Equal(["emails", "new-queue"], (await manager.ListAsync(ct)).Select(x => x.Queue).ToArray());

        manager.InvalidateCache();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await manager.SetConcurrencyOverrideAsync("emails", -1, ct: ct));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await manager.SetWeightOverrideAsync("emails", 0, ct: ct));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await manager.SetWeightOverrideAsync("emails", 1001, ct: ct));

        manager.Clear();
        Assert.Empty(await manager.ListAsync(ct));
    }

    [Fact]
    public async Task WhitespaceQueueName_ThrowsArgumentException()
    {
        var manager = new FakeQueueSettingsManager();
        var ct = TestContext.Current.CancellationToken;

        await Assert.ThrowsAsync<ArgumentException>(async () => await manager.GetAsync("   ", ct));
        await Assert.ThrowsAsync<ArgumentException>(async () => await manager.SetConcurrencyOverrideAsync("  ", 1, ct: ct));
        await Assert.ThrowsAsync<ArgumentException>(async () => await manager.ResetConcurrencyOverrideAsync("  ", ct));
        await Assert.ThrowsAsync<ArgumentException>(async () => await manager.SetWeightOverrideAsync("  ", 1, ct: ct));
        await Assert.ThrowsAsync<ArgumentException>(async () => await manager.ResetWeightOverrideAsync("  ", ct));
    }

    [Fact]
    public async Task PauseResumeAndClusterRateLimit_PreserveConcurrencyOverride()
    {
        var manager = new FakeQueueSettingsManager(new FakeTimeProvider(BaseTime));
        var ct = TestContext.Current.CancellationToken;

        // Resume on missing queue is a no-op.
        await manager.ResumeQueueAsync("missing", ct);
        Assert.Null(await manager.GetAsync("missing", ct));

        await manager.SetConcurrencyOverrideAsync("work", 6, "ops", ct);
        await manager.PauseQueueAsync("work", ct);
        var paused = await manager.GetAsync("work", ct);
        Assert.True(paused!.ExplicitlyPaused);
        Assert.True(paused.Paused);
        Assert.Equal(6, paused.OverrideMaxConcurrency);
        Assert.Equal(6, paused.EffectiveMaxConcurrency);

        await manager.SetClusterRateLimitAsync("work", 12.5, ct);
        var limited = await manager.GetAsync("work", ct);
        Assert.Equal(12.5, limited!.ClusterMaxJobsPerSecond);
        Assert.True(limited.ExplicitlyPaused);
        Assert.Equal(6, limited.OverrideMaxConcurrency);

        await manager.ResumeQueueAsync("work", ct);
        var resumed = await manager.GetAsync("work", ct);
        Assert.False(resumed!.ExplicitlyPaused);
        Assert.False(resumed.Paused);
        Assert.Equal(6, resumed.OverrideMaxConcurrency);
        Assert.Equal(12.5, resumed.ClusterMaxJobsPerSecond);

        await manager.SetClusterRateLimitAsync("work", null, ct);
        Assert.Null((await manager.GetAsync("work", ct))!.ClusterMaxJobsPerSecond);

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await manager.SetClusterRateLimitAsync("work", 0, ct));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await manager.SetClusterRateLimitAsync("work", -1, ct));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await manager.SetClusterRateLimitAsync("work", double.NaN, ct));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await manager.SetClusterRateLimitAsync("work", double.PositiveInfinity, ct));
    }
}
