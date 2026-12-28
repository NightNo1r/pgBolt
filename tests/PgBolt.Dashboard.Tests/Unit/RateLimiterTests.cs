using Microsoft.Extensions.Time.Testing;
using PgBolt.Dashboard.Security;

namespace PgBolt.Dashboard.Tests.Unit;

public sealed class RateLimiterTests
{
    [Fact]
    public void Allows_up_to_limit_then_blocks_with_retry_after()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 10, 5, 12, 0, 15, TimeSpan.Zero));
        var limiter = new DashboardRateLimiter(maxPerMinute: 2, time);

        Assert.True(limiter.TryAcquire("127.0.0.1", out var retry0));
        Assert.Equal(0, retry0);
        Assert.True(limiter.TryAcquire("127.0.0.1", out _));
        Assert.False(limiter.TryAcquire("127.0.0.1", out var retryAfter));
        Assert.InRange(retryAfter, 1, 60);
    }

    [Fact]
    public void Resets_after_minute_window()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 10, 5, 12, 0, 0, TimeSpan.Zero));
        var limiter = new DashboardRateLimiter(maxPerMinute: 1, time);

        Assert.True(limiter.TryAcquire("10.0.0.1", out _));
        Assert.False(limiter.TryAcquire("10.0.0.1", out _));

        time.Advance(TimeSpan.FromSeconds(61));
        Assert.True(limiter.TryAcquire("10.0.0.1", out _));
    }

    [Fact]
    public void Disabled_when_zero()
    {
        var limiter = new DashboardRateLimiter(maxPerMinute: 0, TimeProvider.System);
        for (var i = 0; i < 50; i++)
        {
            Assert.True(limiter.TryAcquire("127.0.0.1", out _));
        }
    }

    [Fact]
    public void Separates_clients_by_key()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 10, 5, 12, 0, 0, TimeSpan.Zero));
        var limiter = new DashboardRateLimiter(maxPerMinute: 1, time);

        Assert.True(limiter.TryAcquire("10.0.0.1", out _));
        Assert.False(limiter.TryAcquire("10.0.0.1", out _));
        Assert.True(limiter.TryAcquire("10.0.0.2", out _));
    }

    [Fact]
    public void Caps_buckets_and_routes_excess_keys_to_overflow_bucket()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 10, 5, 12, 0, 0, TimeSpan.Zero));
        var limiter = new DashboardRateLimiter(maxPerMinute: 2, time);

        for (var i = 0; i < DashboardRateLimiter.MaxBuckets + 500; i++)
        {
            limiter.TryAcquire($"10.0.{i / 256}.{i % 256}", out _);
        }

        Assert.True(limiter.BucketCount <= DashboardRateLimiter.MaxBuckets + 1,
            $"expected at most {DashboardRateLimiter.MaxBuckets + 1} buckets, got {limiter.BucketCount}");
        Assert.False(limiter.TryAcquire("overflow-extra-key", out var retryAfter));
        Assert.InRange(retryAfter, 1, 60);
    }

    [Fact]
    public void Prunes_expired_buckets_once_on_new_window()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 10, 5, 12, 0, 0, TimeSpan.Zero));
        var limiter = new DashboardRateLimiter(maxPerMinute: 1, time);

        for (var i = 0; i < 1200; i++)
        {
            Assert.True(limiter.TryAcquire($"client-{i}", out _));
        }

        time.Advance(TimeSpan.FromSeconds(61));
        Assert.True(limiter.TryAcquire("fresh-client", out _));
        Assert.Equal(1, limiter.BucketCount);
    }
}
