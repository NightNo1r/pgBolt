namespace PgBolt.Server;

/// <summary>Job attempt context passed to retry policy evaluation.</summary>
/// <param name="JobType">Registered job type name.</param>
/// <param name="Queue">Queue from which the job was dequeued.</param>
/// <param name="Attempt">One-based index of the completed attempt.</param>
/// <param name="MaxAttempts">Maximum number of attempts allowed for the job.</param>
/// <param name="Exception">Exception thrown by the completed attempt.</param>
public readonly record struct JobRetryContext(string JobType, string Queue, int Attempt, int MaxAttempts, Exception Exception);

/// <summary>Determines how long to wait after a job fails before trying again (§3.4).</summary>
public abstract class RetryPolicy
{
    /// <summary>Predicate for permanent (non-retryable) exceptions; applied even when the job defines <c>retry_delays</c>.</summary>
    public Predicate<Exception>? IsPermanentException { get; init; }

    /// <summary>When true, returning null from the policy cancels further retries even when the job defines <c>retry_delays</c>.</summary>
    public bool RespectPermanentExceptionsOnJobDelays { get; init; }

    /// <summary>Computes the delay before the next retry attempt.</summary>
    /// <param name="attempt">One-based number of the completed attempt, as in <c>JobContext.Attempt</c>.</param>
    /// <param name="error">Exception from the completed attempt.</param>
    /// <returns>Delay before the next attempt, or null to stop retrying.</returns>
    public abstract TimeSpan? GetDelay(int attempt, Exception error);

    /// <summary>Returns the delay before the next attempt using full job context.</summary>
    /// <param name="context">Context describing the failed attempt.</param>
    /// <returns>Delay before the next attempt, or null to stop retrying.</returns>
    public virtual TimeSpan? GetDelay(JobRetryContext context) => GetDelay(context.Attempt, context.Exception);

    /// <summary>Wraps this policy with a permanent-exception filter that overrides job-level <c>retry_delays</c>.</summary>
    /// <param name="isPermanent">Predicate returning <see langword="true"/> for non-retryable exceptions.</param>
    /// <returns>A retry policy that fails immediately for matching exceptions.</returns>
    public RetryPolicy WithPermanentFilter(Predicate<Exception> isPermanent)
    {
        ArgumentNullException.ThrowIfNull(isPermanent);
        return new PermanentFilterRetryPolicy(this, isPermanent);
    }

    /// <summary>Default policy: <c>Exponential(15 seconds, 1 hour, 0.2)</c>.</summary>
    public static RetryPolicy Default { get; } = Exponential(TimeSpan.FromSeconds(15), TimeSpan.FromHours(1), 0.2);

    /// <summary><c>min(baseDelay × 2^(attempt−1), maxDelay) × (1 + U(−jitter, +jitter))</c>.</summary>
    /// <param name="baseDelay">Delay for the first retry before jitter.</param>
    /// <param name="maxDelay">Upper bound on the exponential delay before jitter.</param>
    /// <param name="jitter">Fractional random variation, from zero up to but excluding one.</param>
    /// <returns>An exponential backoff retry policy.</returns>
    public static RetryPolicy Exponential(TimeSpan baseDelay, TimeSpan maxDelay, double jitter) =>
        Exponential(baseDelay, maxDelay, jitter, static () => Random.Shared.NextDouble());

    /// <param name="baseDelay">Delay for the first retry before jitter.</param>
    /// <param name="maxDelay">Upper bound on the exponential delay before jitter.</param>
    /// <param name="jitter">Fractional random variation, from zero up to but excluding one.</param>
    /// <param name="random">Source of uniform random values in [0, 1), replaceable for deterministic tests.</param>
    internal static RetryPolicy Exponential(TimeSpan baseDelay, TimeSpan maxDelay, double jitter, Func<double> random)
    {
        if (baseDelay <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(baseDelay), baseDelay, "baseDelay must be > 0.");
        if (maxDelay < baseDelay)
            throw new ArgumentOutOfRangeException(nameof(maxDelay), maxDelay, "maxDelay must be >= baseDelay.");
        if (!(jitter >= 0 && jitter < 1))
            throw new ArgumentOutOfRangeException(nameof(jitter), jitter, "jitter must be in [0, 1).");
        ArgumentNullException.ThrowIfNull(random);
        return new ExponentialRetryPolicy(baseDelay, maxDelay, jitter, random);
    }

    /// <summary>Delegate-based policy. If the delegate throws, the result is treated as null (§3.4).</summary>
    /// <param name="getDelay">Callback computing the delay before the next attempt, or null to stop retrying.</param>
    /// <returns>A custom retry policy.</returns>
    public static RetryPolicy Custom(Func<int, Exception, TimeSpan?> getDelay)
    {
        ArgumentNullException.ThrowIfNull(getDelay);
        return new CustomRetryPolicy(getDelay);
    }

    /// <summary>Delegate-based policy receiving full job context. If the delegate throws, the result is treated as null.</summary>
    /// <param name="getDelay">Callback computing the delay before the next attempt, or null to stop retrying.</param>
    /// <param name="respectPermanentOnJobDelays">When true, returning null stops retries even when job-level <c>retry_delays</c> are configured.</param>
    /// <returns>A context-aware custom retry policy.</returns>
    public static RetryPolicy Custom(Func<JobRetryContext, TimeSpan?> getDelay, bool respectPermanentOnJobDelays = true)
    {
        ArgumentNullException.ThrowIfNull(getDelay);
        return new ContextRetryPolicy(getDelay) { RespectPermanentExceptionsOnJobDelays = respectPermanentOnJobDelays };
    }

    private sealed class ExponentialRetryPolicy(TimeSpan baseDelay, TimeSpan maxDelay, double jitter, Func<double> random)
        : RetryPolicy
    {
        public override TimeSpan? GetDelay(int attempt, Exception error)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(attempt, 1);
            var capped = Capped(attempt - 1);
            if (jitter == 0)
                return capped;
            // Jitter после потолка: результат в capped × (1 ± jitter).
            var factor = 1 + jitter * (2 * random() - 1);
            var ticks = capped.Ticks * factor;
            return ticks >= TimeSpan.MaxValue.Ticks ? TimeSpan.MaxValue : TimeSpan.FromTicks((long)Math.Round(ticks));
        }

        /// <summary>Computes min(baseDelay × 2^exponent, maxDelay) in whole ticks without overflow for any exponent.</summary>
        private TimeSpan Capped(int exponent)
        {
            if (exponent >= 62)
                return maxDelay;
            var multiplier = 1L << exponent;
            return baseDelay.Ticks > maxDelay.Ticks / multiplier
                ? maxDelay
                : TimeSpan.FromTicks(Math.Min(baseDelay.Ticks * multiplier, maxDelay.Ticks));
        }
    }

    private sealed class CustomRetryPolicy(Func<int, Exception, TimeSpan?> getDelay) : RetryPolicy
    {
        public override TimeSpan? GetDelay(int attempt, Exception error) => getDelay(attempt, error);
    }

    private sealed class ContextRetryPolicy(Func<JobRetryContext, TimeSpan?> getDelay) : RetryPolicy
    {
        public override TimeSpan? GetDelay(int attempt, Exception error) =>
            getDelay(new JobRetryContext(string.Empty, string.Empty, attempt, 0, error));

        public override TimeSpan? GetDelay(JobRetryContext context) => getDelay(context);
    }

    private sealed class PermanentFilterRetryPolicy : RetryPolicy
    {
        private readonly RetryPolicy _inner;

        public PermanentFilterRetryPolicy(RetryPolicy inner, Predicate<Exception> isPermanent)
        {
            _inner = inner;
            IsPermanentException = ex => (inner.IsPermanentException?.Invoke(ex) ?? false) || isPermanent(ex);
            RespectPermanentExceptionsOnJobDelays = inner.RespectPermanentExceptionsOnJobDelays;
        }

        public override TimeSpan? GetDelay(int attempt, Exception error) => _inner.GetDelay(attempt, error);

        public override TimeSpan? GetDelay(JobRetryContext context) => _inner.GetDelay(context);
    }
}
