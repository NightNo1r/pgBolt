using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Npgsql;

namespace PgBolt.Postgres.Hosting;

/// <summary>Checks PgBolt schema readiness and PostgreSQL availability (SELECT 1).</summary>
public sealed class PgBoltDatabaseHealthCheck : IHealthCheck
{
    private readonly PgBoltInitializer _initializer;
    private readonly NpgsqlDataSource _dataSource;

    internal PgBoltDatabaseHealthCheck(PgBoltInitializer initializer, NpgsqlDataSource dataSource)
    {
        _initializer = initializer;
        _dataSource = dataSource;
    }

    /// <inheritdoc />
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var ready = _initializer.Ready;
        if (!ready.IsCompleted)
        {
            return new HealthCheckResult(
                context.Registration?.FailureStatus ?? HealthStatus.Unhealthy,
                "PgBolt schema initialization is still in progress.");
        }

        if (ready.IsFaulted)
        {
            return HealthCheckResult.Unhealthy("PgBolt schema initialization failed.", ready.Exception?.InnerException);
        }

        if (ready.IsCanceled)
        {
            return HealthCheckResult.Unhealthy("PgBolt schema initialization was canceled.");
        }

        try
        {
            await using var conn = await _dataSource.OpenConnectionAsync(cancellationToken);
            await using var cmd = new NpgsqlCommand("SELECT 1", conn);
            await cmd.ExecuteScalarAsync(cancellationToken);
            return HealthCheckResult.Healthy("PgBolt database is reachable and initialized.");
        }
        catch (Exception e)
        {
            return HealthCheckResult.Unhealthy("PgBolt database check failed.", e);
        }
    }
}

/// <summary>Health check registration extensions for PgBolt.</summary>
public static class PgBoltHealthChecksBuilderExtensions
{
    /// <summary>Registers <see cref="PgBoltDatabaseHealthCheck"/> verifying schema readiness and database connectivity.</summary>
    /// <param name="builder">Health checks builder to configure.</param>
    /// <param name="name">Health check name.</param>
    /// <param name="failureStatus">Optional status reported when unhealthy.</param>
    /// <param name="tags">Optional health check tags.</param>
    /// <param name="timeout">Optional check timeout.</param>
    /// <returns>The health checks builder for chaining.</returns>
    public static IHealthChecksBuilder AddPgBoltDatabaseHealthCheck(
        this IHealthChecksBuilder builder,
        string name = "pgbolt-db",
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null,
        TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.Add(new HealthCheckRegistration(
            name,
            static sp => sp.GetRequiredService<PgBoltDatabaseHealthCheck>(),
            failureStatus,
            tags,
            timeout));
    }
}
