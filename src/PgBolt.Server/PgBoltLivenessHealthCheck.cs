using Microsoft.Extensions.Diagnostics.HealthChecks;
using PgBolt.Server.Runtime;

namespace PgBolt.Server;

/// <summary>
/// Liveness health check for PgBolt workers suitable for Kubernetes liveness probes. Checks only in-process fatal host
/// faults (startup failure or a faulted dispatcher loop) and returns <see cref="HealthStatus.Healthy"/> during transient
/// PostgreSQL outages or failovers so orchestrators do not restart healthy worker pods.
/// </summary>
public sealed class PgBoltLivenessHealthCheck : IHealthCheck
{
    private readonly PgBoltProcessingService _service;

    internal PgBoltLivenessHealthCheck(PgBoltProcessingService service)
    {
        _service = service ?? throw new ArgumentNullException(nameof(service));
    }

    /// <summary>Evaluates whether the in-process PgBolt host is alive and free of fatal dispatcher faults.</summary>
    /// <param name="context">Health check context supplied by the host.</param>
    /// <param name="cancellationToken">Token for cancelling the check.</param>
    /// <returns>
    /// <see cref="HealthStatus.Unhealthy"/> when startup failed or any server dispatcher loop has faulted; otherwise
    /// <see cref="HealthStatus.Healthy"/>.
    /// </returns>
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var servers = _service.Servers;
        var dispatcherFaulted = false;

        for (var i = 0; i < servers.Count; i++)
        {
            if (servers[i].IsDispatcherFaulted)
            {
                dispatcherFaulted = true;
            }
        }

        var hasStartFailure = _service.StartFailure is not null;
        var data = new Dictionary<string, object>
        {
            ["servers"] = servers.Count,
            ["dispatcher_faulted"] = dispatcherFaulted,
            ["has_start_failure"] = hasStartFailure,
        };

        if (_service.StartFailure is { } failure)
        {
            return Task.FromResult(HealthCheckResult.Unhealthy("PgBolt processing service failed to start.", failure, data));
        }

        if (dispatcherFaulted)
        {
            return Task.FromResult(HealthCheckResult.Unhealthy("One or more PgBolt server dispatchers have faulted.", data: data));
        }

        return Task.FromResult(HealthCheckResult.Healthy("PgBolt worker host is alive.", data));
    }
}
