using Npgsql;

namespace PgBolt.Postgres.Storage;

/// <summary>Retries idempotent/safe statements on transient, failover, and concurrency errors outside caller-provided transactions.</summary>
internal static class DbRetry
{
    public const int MaxAttempts = 3;

    private static readonly int[] BaseDelaysMs = [25, 100, 250];

    public static bool IsRetryable(PostgresException e) => IsRetryableSqlState(e.SqlState);

    public static bool IsRetryable(Exception e) => e switch
    {
        PostgresException pg => IsRetryableSqlState(pg.SqlState),
        NpgsqlException npg => npg.IsTransient,
        TimeoutException => true,
        _ => false,
    };

    public static bool IsRetryableSqlState(string? sqlState) =>
        sqlState is PostgresErrorCodes.DeadlockDetected
            or PostgresErrorCodes.SerializationFailure
            or PostgresErrorCodes.AdminShutdown
            or PostgresErrorCodes.CrashShutdown
            or PostgresErrorCodes.CannotConnectNow
            or PostgresErrorCodes.TooManyConnections
            or PostgresErrorCodes.ReadOnlySqlTransaction
        || (sqlState is not null && sqlState.StartsWith("08", StringComparison.Ordinal));

    /// <summary>
    /// Returns true only for SQLSTATEs where PostgreSQL guarantees the transaction did not commit,
    /// safe to retry for operations with non-idempotent side effects (e.g. dequeue leases, audit rows).
    /// </summary>
    public static bool IsRollbackSafe(Exception e) =>
        e is PostgresException pg && IsRollbackSafeSqlState(pg.SqlState);

    public static bool IsRollbackSafeSqlState(string? sqlState) =>
        sqlState is PostgresErrorCodes.DeadlockDetected
            or PostgresErrorCodes.SerializationFailure
            or PostgresErrorCodes.CannotConnectNow
            or PostgresErrorCodes.TooManyConnections
            or PostgresErrorCodes.ReadOnlySqlTransaction;

    public static TimeSpan GetDelay(int attempt)
    {
        var index = Math.Clamp(attempt - 1, 0, BaseDelaysMs.Length - 1);
        var baseMs = BaseDelaysMs[index];
        var jitterMs = Random.Shared.Next(0, Math.Max(1, baseMs / 5));
        return TimeSpan.FromMilliseconds(Math.Min(250, baseMs + jitterMs));
    }

    public static string GetReason(Exception e) => e switch
    {
        PostgresException pg => pg.SqlState,
        TimeoutException => "timeout",
        NpgsqlException => "transient",
        _ => e.GetType().Name,
    };

    public static async Task<T> RunAsync<T>(Func<CancellationToken, Task<T>> op, CancellationToken ct,
        Action<string>? onRetry = null, bool rollbackSafeOnly = false)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await op(ct);
            }
            catch (Exception e) when (attempt < MaxAttempts && !ct.IsCancellationRequested
                                      && (rollbackSafeOnly ? IsRollbackSafe(e) : IsRetryable(e)))
            {
                onRetry?.Invoke(GetReason(e));
                await Task.Delay(GetDelay(attempt), ct);
            }
        }
    }
}
