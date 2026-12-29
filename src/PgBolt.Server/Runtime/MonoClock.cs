namespace PgBolt.Server.Runtime;

/// <summary>
/// Monotonic clock over <see cref="TimeProvider.GetTimestamp"/> for durations and deadlines.
/// Avoids wall-clock jumps and allows deterministic testing with FakeTimeProvider.
/// </summary>
internal sealed class MonoClock(TimeProvider time)
{
    private const long NanosecondsPerSecond = 1_000_000_000L;
    private const long NsPerTick = NanosecondsPerSecond / TimeSpan.TicksPerSecond; // 100
    private const long MaxTicksFor1GHz = long.MaxValue / NsPerTick;
    private const long MinTicksFor1GHz = long.MinValue / NsPerTick;
    private const long MaxDeltaFor1GHzRoundUp = long.MaxValue - (NsPerTick - 1);

    private readonly long _frequency = (time ?? throw new ArgumentNullException(nameof(time))).TimestampFrequency;

    public TimeProvider Time { get; } = time;

    public long Now => Time.GetTimestamp();

    /// <summary>Duration converted to timestamp ticks.</summary>
    internal long Ticks(TimeSpan duration)
    {
        var ticks = duration.Ticks;
        if (_frequency == TimeSpan.TicksPerSecond)
        {
            return ticks;
        }
        if (_frequency == NanosecondsPerSecond && ticks is >= MinTicksFor1GHz and <= MaxTicksFor1GHz)
        {
            return ticks * NsPerTick;
        }
        return (long)((Int128)ticks * _frequency / TimeSpan.TicksPerSecond);
    }

    /// <summary><paramref name="timestamp"/> + <paramref name="duration"/> (duration may be negative).</summary>
    public long Add(long timestamp, TimeSpan duration) => timestamp + Ticks(duration);

    /// <summary>Time remaining until <paramref name="timestamp"/>; >= 0, rounded up so waits never end early.</summary>
    public TimeSpan Until(long timestamp)
    {
        var delta = timestamp - Now;
        if (delta <= 0)
        {
            return TimeSpan.Zero;
        }
        if (_frequency == TimeSpan.TicksPerSecond)
        {
            return TimeSpan.FromTicks(delta);
        }
        if (_frequency == NanosecondsPerSecond)
        {
            var ticks = delta <= MaxDeltaFor1GHzRoundUp
                ? (delta + (NsPerTick - 1)) / NsPerTick
                : (long)(((Int128)delta + (NsPerTick - 1)) / NsPerTick);
            return TimeSpan.FromTicks(ticks);
        }
        return TimeSpan.FromTicks((long)(((Int128)delta * TimeSpan.TicksPerSecond + _frequency - 1) / _frequency));
    }

    /// <summary>Time elapsed since <paramref name="since"/>; >= 0, rounded down.</summary>
    public TimeSpan Elapsed(long since) => Elapsed(since, Now);

    /// <summary>Time elapsed from <paramref name="since"/> to <paramref name="until"/>; >= 0, rounded down.</summary>
    public TimeSpan Elapsed(long since, long until)
    {
        var delta = until - since;
        if (delta <= 0)
        {
            return TimeSpan.Zero;
        }
        if (_frequency == TimeSpan.TicksPerSecond)
        {
            return TimeSpan.FromTicks(delta);
        }
        if (_frequency == NanosecondsPerSecond)
        {
            return TimeSpan.FromTicks(delta / NsPerTick);
        }
        return TimeSpan.FromTicks((long)((Int128)delta * TimeSpan.TicksPerSecond / _frequency));
    }
}
