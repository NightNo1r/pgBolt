using Microsoft.Extensions.Diagnostics.HealthChecks;
using PgBolt.Postgres;
using PgBolt.Server.Runtime;

namespace PgBolt.Server;

/// <summary>
/// Readiness health check for PgBolt workers suitable for Kubernetes readiness probes. Do not use this check as a
/// liveness probe because transient PostgreSQL outages, heartbeat loss, or partition warnings report
/// <see cref="HealthStatus.Unhealthy"/> or <see cref="HealthStatus.Degraded"/>; use <see cref="PgBoltLivenessHealthCheck"/>
/// for liveness instead.
/// </summary>
public sealed class PgBoltWorkerHealthCheck : IHealthCheck
{
    private const int MinHealthyHorizonDays = 2;

    private readonly PgBoltProcessingService _service;
    private readonly PgBoltMetrics _metrics;
    private readonly ClusterQueueStats _cluster;
    private readonly PgBoltProcessingOptions _processingOptions;
    private readonly int _minHealthyHorizonDays;

    internal PgBoltWorkerHealthCheck(
        PgBoltProcessingService service,
        PgBoltMetrics metrics,
        ClusterQueueStats cluster,
        PgBoltProcessingOptions processingOptions,
        PgBoltOptions? coreOptions = null)
    {
        _service = service ?? throw new ArgumentNullException(nameof(service));
        _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
        _cluster = cluster ?? throw new ArgumentNullException(nameof(cluster));
        _processingOptions = processingOptions ?? throw new ArgumentNullException(nameof(processingOptions));
        _minHealthyHorizonDays = coreOptions is null
            ? MinHealthyHorizonDays
            : Math.Min(MinHealthyHorizonDays, coreOptions.PartitionDaysAhead);
    }

    /// <summary>Evaluates worker readiness across running servers, heartbeat state, partitions, and stats freshness.</summary>
    /// <param name="context">Health check context supplied by the host.</param>
    /// <param name="cancellationToken">Token for cancelling the check.</param>
    /// <returns>A health check result suitable for readiness probes.</returns>
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var servers = _service.Servers;
        var heartbeatLost = false;
        var dispatcherFaulted = false;
        var ignoredCancellations = 0;
        var pendingOutcomes = 0;

        for (var i = 0; i < servers.Count; i++)
        {
            var server = servers[i];
            if (server.HeartbeatLost)
            {
                heartbeatLost = true;
            }
            if (server.IsDispatcherFaulted)
            {
                dispatcherFaulted = true;
            }
            ignoredCancellations += server.IgnoredCancellationsCount;
            pendingOutcomes += server.PendingOutcomes;
        }

        var todayMissing = _metrics.TodayPartitionsMissing;
        var horizonDays = _metrics.PartitionsHorizonDays;

        var data = new Dictionary<string, object>
        {
            ["servers"] = servers.Count,
            ["heartbeat_lost"] = heartbeatLost,
            ["dispatcher_faulted"] = dispatcherFaulted,
            ["today_partitions_missing"] = todayMissing,
            ["ignored_cancellations"] = ignoredCancellations,
            ["pending_outcomes"] = pendingOutcomes,
        };
        if (horizonDays is { } h)
        {
            data["partitions_horizon_days"] = h;
        }

        if (_service.StartFailure is { } failure)
        {
            return Task.FromResult(HealthCheckResult.Unhealthy("PgBolt processing service failed to start.", failure, data));
        }

        if (!_service.IsRunning)
        {
            return Task.FromResult(HealthCheckResult.Unhealthy("PgBolt processing service is not running.", data: data));
        }

        if (dispatcherFaulted)
        {
            return Task.FromResult(HealthCheckResult.Unhealthy("One or more PgBolt server dispatchers have faulted.", data: data));
        }

        if (heartbeatLost)
        {
            return Task.FromResult(HealthCheckResult.Unhealthy("One or more PgBolt servers have lost heartbeat.", data: data));
        }

        if (todayMissing)
        {
            return Task.FromResult(HealthCheckResult.Unhealthy("Today's PgBolt partitions are missing.", data: data));
        }

        if (horizonDays is { } days && days < _minHealthyHorizonDays)
        {
            return Task.FromResult(HealthCheckResult.Degraded($"PgBolt partition horizon is low ({days} day(s)).", data: data));
        }

        if (ignoredCancellations > 0)
        {
            return Task.FromResult(HealthCheckResult.Degraded(
                $"One or more PgBolt jobs ({ignoredCancellations}) are ignoring cancellation.", data: data));
        }

        if (servers.Count > 0 && !_cluster.TryGetFresh(out _))
        {
            // Allow startup grace before the first snapshot arrives so fresh pods are not reported Degraded.
            var inStartupGrace = !_cluster.HasSnapshot
                && _service.IsInStartupGrace(_processingOptions.StatsSnapshotInterval * 2);
            if (!inStartupGrace)
            {
                return Task.FromResult(HealthCheckResult.Degraded("PgBolt cluster queue stats are stale.", data: data));
            }
        }

        return Task.FromResult(HealthCheckResult.Healthy("PgBolt workers are healthy.", data));
    }
}
