using Microsoft.Extensions.Diagnostics.HealthChecks;
using PgBolt.Server.Runtime;

namespace PgBolt.Server;

/// <summary>Health check for PgBolt workers suitable for Kubernetes liveness and readiness probes.</summary>
public sealed class PgBoltWorkerHealthCheck : IHealthCheck
{
    private const int MinHealthyHorizonDays = 2;

    private readonly PgBoltProcessingService _service;
    private readonly PgBoltMetrics _metrics;
    private readonly ClusterQueueStats _cluster;
    private readonly PgBoltProcessingOptions _processingOptions;

    internal PgBoltWorkerHealthCheck(
        PgBoltProcessingService service,
        PgBoltMetrics metrics,
        ClusterQueueStats cluster,
        PgBoltProcessingOptions processingOptions)
    {
        _service = service ?? throw new ArgumentNullException(nameof(service));
        _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
        _cluster = cluster ?? throw new ArgumentNullException(nameof(cluster));
        _processingOptions = processingOptions ?? throw new ArgumentNullException(nameof(processingOptions));
    }

    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var servers = _service.Servers;
        var heartbeatLost = false;
        var ignoredCancellations = 0;

        for (var i = 0; i < servers.Count; i++)
        {
            var server = servers[i];
            if (server.HeartbeatLost)
            {
                heartbeatLost = true;
            }
            ignoredCancellations += server.IgnoredCancellationsCount;
        }

        var todayMissing = _metrics.TodayPartitionsMissing;
        var horizonDays = _metrics.PartitionsHorizonDays;

        var data = new Dictionary<string, object>
        {
            ["servers"] = servers.Count,
            ["heartbeat_lost"] = heartbeatLost,
            ["today_partitions_missing"] = todayMissing,
            ["ignored_cancellations"] = ignoredCancellations,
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

        if (heartbeatLost)
        {
            return Task.FromResult(HealthCheckResult.Unhealthy("One or more PgBolt servers have lost heartbeat.", data: data));
        }

        if (todayMissing)
        {
            return Task.FromResult(HealthCheckResult.Unhealthy("Today's PgBolt partitions are missing.", data: data));
        }

        if (horizonDays is { } days && days < MinHealthyHorizonDays)
        {
            return Task.FromResult(HealthCheckResult.Degraded($"PgBolt partition horizon is low ({days} day(s)).", data: data));
        }

        if (servers.Count > 0 && _processingOptions.RunMaintenance && !_cluster.TryGetFresh(out _))
        {
            return Task.FromResult(HealthCheckResult.Degraded("PgBolt cluster queue stats are stale.", data: data));
        }

        return Task.FromResult(HealthCheckResult.Healthy("PgBolt workers are healthy.", data));
    }
}
