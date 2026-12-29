using Npgsql;

namespace PgBolt.Postgres.Client;

internal readonly record struct ResolvedEnqueue(
    string Queue, short Priority, int MaxAttempts, int[]? RetryDelaysSeconds,
    DateTime? RunAtUtc, TimeSpan Delay, NpgsqlTransaction? Transaction);

/// <summary>Merges [Job] defaults with EnqueueOptions. Each supplied option overrides its default (§6.2).</summary>
internal static class EnqueueOptionsResolver
{
    public static ResolvedEnqueue Resolve(JobDescriptor descriptor, EnqueueOptions? options,
        IDbTransactionUnwrapper? unwrapper = null)
    {
        if (options is null)
            return new ResolvedEnqueue(descriptor.Queue, descriptor.Priority, descriptor.MaxAttempts,
                descriptor.RetryDelaysSeconds, null, TimeSpan.Zero, null);

        ValidateValues(nameof(EnqueueOptions), options.RunAt, options.Delay, options.MaxAttempts, options.Queue, nameof(options));

        var transaction = UnwrapTransaction(options.Transaction, unwrapper, nameof(EnqueueOptions), nameof(options));

        return new ResolvedEnqueue(
            options.Queue ?? descriptor.Queue,
            options.Priority ?? descriptor.Priority,
            options.MaxAttempts ?? descriptor.MaxAttempts,
            ToSecondsArray(options.RetryDelays) ?? descriptor.RetryDelaysSeconds,
            options.RunAt?.UtcDateTime,
            options.Delay ?? TimeSpan.Zero,
            transaction);
    }

    internal static NpgsqlTransaction? UnwrapTransaction(
        System.Data.Common.DbTransaction? tx,
        IDbTransactionUnwrapper? unwrapper,
        string optionsType,
        string paramName)
    {
        if (tx is null)
        {
            return null;
        }

        if (tx is NpgsqlTransaction npg)
        {
            return npg;
        }

        if (unwrapper?.Unwrap(tx) is { } unwrapped)
        {
            return unwrapped;
        }

        throw new ArgumentException($"{optionsType}.Transaction must be an NpgsqlTransaction.", paramName);
    }

    internal static string? ScopeUniqueKey(string? uniqueKey, UniqueKeyScope scope, string queue, string jobType)
    {
        if (uniqueKey is null)
        {
            return null;
        }

        return scope switch
        {
            UniqueKeyScope.Global => uniqueKey,
            UniqueKeyScope.Queue => $"pgbolt:q:{queue.Length}:{queue}:{uniqueKey}",
            UniqueKeyScope.JobType => $"pgbolt:t:{jobType.Length}:{jobType}:{uniqueKey}",
            _ => throw new ArgumentOutOfRangeException(nameof(scope), scope, "Unknown unique key scope."),
        };
    }

    internal static void ValidateHeadersSize(byte[]? headersUtf8, int maxBytes)
    {
        if (headersUtf8 is not null && headersUtf8.Length > maxBytes)
        {
            throw new ArgumentException($"Job headers exceed MaxHeadersBytes ({maxBytes} bytes).");
        }
    }

    private static int[]? ToSecondsArray(IReadOnlyList<TimeSpan>? delays)
    {
        if (delays is null)
        {
            return null;
        }

        var result = new int[delays.Count];
        for (var i = 0; i < delays.Count; i++)
        {
            result[i] = ToSeconds(delays[i]);
        }

        return result;
    }

    /// <summary>
    /// Option values shared by EnqueueOptions and StepOptions (Part 5 §5.2). The type argument supplies the options type name in messages.
    /// </summary>
    internal static void ValidateValues(string type, DateTimeOffset? runAt, TimeSpan? delay, int? maxAttempts, string? queue,
        string paramName)
    {
        if (runAt is not null && delay is not null)
            throw new ArgumentException($"{type}.RunAt and {type}.Delay are mutually exclusive.", paramName);
        if (delay < TimeSpan.Zero)
            throw new ArgumentException($"{type}.Delay must be non-negative.", paramName);
        if (maxAttempts < 1)
            throw new ArgumentException($"{type}.MaxAttempts must be >= 1.", paramName);
        if (queue is { Length: 0 })
            throw new ArgumentException($"{type}.Queue must not be empty.", paramName);
    }

    internal static int ToSeconds(TimeSpan delay) =>
        delay < TimeSpan.Zero
            ? throw new ArgumentException("Retry delays must be non-negative.")
            : checked((int)Math.Ceiling(delay.TotalSeconds));
}
