using Microsoft.Extensions.Time.Testing;
using PgBolt.Postgres.Client;
using PgBolt.Postgres.Storage;
using PgBolt.Testing;

namespace PgBolt.Postgres.Tests;

/// <summary>Только Direct: проверяется логика TTL-кэша; SQL job_types покрыт в обоих режимах в JobTypesTests.</summary>
public sealed class JobTypesCacheTests(PostgresFixture pg) : StoreTestBase(pg, ConnectionMode.Direct)
{
    [Fact]
    public async Task Caches_for_ttl_then_refreshes()
    {
        var time = new FakeTimeProvider();
        var cache = new JobTypesCache(Store, TimeSpan.FromSeconds(30), time);
        await Store.PublishJobTypesAsync([new JobTypeRecord("x.job", "{}", "q1", 3, 0, null)], "s", Ct);

        Assert.Equal("q1", (await cache.GetAsync("x.job", Ct))!.DefaultQueue);
        await Store.PublishJobTypesAsync([new JobTypeRecord("x.job", "{}", "q2", 3, 0, null)], "s", Ct);
        Assert.Equal("q1", (await cache.GetAsync("x.job", Ct))!.DefaultQueue);

        time.Advance(TimeSpan.FromSeconds(31));
        Assert.Equal("q2", (await cache.GetAsync("x.job", Ct))!.DefaultQueue);
    }

    [Fact]
    public async Task Missing_type_is_null()
    {
        var cache = new JobTypesCache(Store, TimeSpan.FromSeconds(30), TimeProvider.System);
        Assert.Null(await cache.GetAsync("nope", Ct));
    }

    [Fact]
    public async Task Coalesces_concurrent_misses_and_reuses_descriptor()
    {
        var time = new FakeTimeProvider();
        var calls = 0;
        var gate = new TaskCompletionSource<JobTypeRecord?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var cache = new JobTypesCache((name, _) =>
        {
            Interlocked.Increment(ref calls);
            return gate.Task;
        }, TimeSpan.FromSeconds(30), time);

        var t1 = cache.GetDescriptorAsync("dyn.job", Ct).AsTask();
        var t2 = cache.GetDescriptorAsync("dyn.job", Ct).AsTask();
        Assert.Equal(1, Volatile.Read(ref calls));

        gate.SetResult(new JobTypeRecord("dyn.job", "{}", "q", 3, 1, [5]));
        var d1 = await t1;
        var d2 = await t2;
        var d3 = await cache.GetDescriptorAsync("dyn.job", Ct);

        Assert.Same(d1, d2);
        Assert.Same(d1, d3);
        Assert.Equal(1, Volatile.Read(ref calls));
    }

    [Fact]
    public async Task Cancelling_one_waiter_keeps_shared_load()
    {
        var time = new FakeTimeProvider();
        var gate = new TaskCompletionSource<JobTypeRecord?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var cache = new JobTypesCache((_, _) => gate.Task, TimeSpan.FromSeconds(30), time);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        var cancelled = cache.GetAsync("dyn.job", cts.Token).AsTask();
        var kept = cache.GetAsync("dyn.job", Ct).AsTask();
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled.WaitAsync(TimeSpan.FromSeconds(5), Ct));

        gate.SetResult(new JobTypeRecord("dyn.job", "{}", "q", 3, 0, null));
        Assert.Equal("q", (await kept)!.DefaultQueue);
    }

    [Fact]
    public async Task Bounds_negative_cache_entries()
    {
        var time = new FakeTimeProvider();
        var cache = new JobTypesCache((_, _) => Task.FromResult<JobTypeRecord?>(null), TimeSpan.FromMinutes(5), time, maxNegativeEntries: 4);

        for (var i = 0; i < 10; i++)
        {
            Assert.Null(await cache.GetAsync($"missing.{i}", Ct));
        }

        Assert.True(cache.NegativeCount <= 4);
    }

    [Fact]
    public async Task InFlight_cleans_up_on_sync_completion_and_sync_throw()
    {
        var time = new FakeTimeProvider();
        var cache = new JobTypesCache((name, _) => name == "boom"
            ? throw new InvalidOperationException("sync boom")
            : Task.FromResult<JobTypeRecord?>(new JobTypeRecord(name, "{}", "q", 3, 0, null)), TimeSpan.FromSeconds(30), time);

        Assert.Equal("q", (await cache.GetAsync("sync.ok", Ct))!.DefaultQueue);
        Assert.Equal(0, cache.InFlightCount);

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await cache.GetAsync("boom", Ct));
        Assert.Equal(0, cache.InFlightCount);
    }
}
