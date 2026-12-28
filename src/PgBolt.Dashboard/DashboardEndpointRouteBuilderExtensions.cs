using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using PgBolt.Dashboard;
using PgBolt.Dashboard.AdminApi;
using PgBolt.Dashboard.Endpoints;
using PgBolt.Dashboard.Security;
using PgBolt.Postgres;

namespace Microsoft.AspNetCore.Builder;

/// <summary>Endpoint routing extensions for the PgBolt dashboard and JSON Admin API.</summary>
public static class DashboardEndpointRouteBuilderExtensions
{
    /// <summary>
    /// Maps the PgBolt dashboard endpoints as a group. The host sets the viewing policy with
    /// <c>.RequireAuthorization(...)</c>.
    /// </summary>
    /// <param name="endpoints">The route builder to map dashboard routes onto.</param>
    /// <param name="prefix">The URL prefix for the dashboard route group (default <c>/pgbolt</c>).</param>
    /// <returns>The mapped <see cref="RouteGroupBuilder"/> so callers can attach authorization conventions.</returns>
    /// <remarks>Behind a TLS proxy, configure <c>ForwardedHeaders</c> for <c>X-Forwarded-Proto</c> and
    /// <c>X-Forwarded-Host</c>. Otherwise the request scheme or host may differ from <c>Origin</c>, and CSRF checks return
    /// 403 for browser actions that omit <c>Sec-Fetch-Site</c>.</remarks>
    public static RouteGroupBuilder MapPgBoltDashboard(this IEndpointRouteBuilder endpoints, string prefix = "/pgbolt")
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var services = endpoints.ServiceProvider;
        if (services.GetService<PgBoltOptions>() is null)
            throw new InvalidOperationException("PgBolt dashboard requires PgBolt core: call services.AddPgBolt(...) before MapPgBoltDashboard.");
        var options = services.GetService<PgBoltDashboardOptions>()
            ?? throw new InvalidOperationException("PgBolt dashboard is not registered: call services.AddPgBoltDashboard(...) before MapPgBoltDashboard.");

        if ((options.ActionsPolicy is not null || options.QueueSettingsPolicy is not null || options.EnqueuePolicy is not null)
            && services.GetService<IAuthorizationService>() is null)
            throw new InvalidOperationException(
                "PgBolt dashboard: ActionsPolicy, QueueSettingsPolicy, and EnqueuePolicy require services.AddAuthorization().");

        // Фильтр доступа — внешний: отказ 403 не проходит через фильтр ошибок. Метка группы — проверка при старте только своих endpoint'ов.
        var marker = new object();
        var group = endpoints.MapGroup(prefix).DisableAntiforgery().WithMetadata(marker)
            .AddEndpointFilter<DashboardAccessFilter>()
            .AddEndpointFilter<DashboardErrorFilter>();
        DashboardRoutes.Get(group, "/assets/{hash}/{file}", (string hash, string file, DashboardAssets assets, HttpContext http) =>
            assets.TryGet(hash, file, out var asset) ? DashboardAssets.Serve(http, asset, options.PrivateAssetCache) : Results.NotFound(),
            asset: true);
        OverviewEndpoints.Map(group);
        JobEndpoints.Map(group);
        BatchEndpoints.Map(group);
        RecurringEndpoints.Map(group);
        AuditEndpoints.Map(group);
        var actionLogger = services.GetRequiredService<Microsoft.Extensions.Logging.ILoggerFactory>().CreateLogger(ActionEndpoints.LogCategory);
        ActionEndpoints.Map(group, actionLogger);
        EnqueueEndpoints.Map(group, actionLogger);
        DashboardStartupCheck.Register(services, marker);
        return group;
    }

    /// <summary>
    /// Maps the programmatic JSON/REST PgBolt Admin API as a route group sharing dashboard RBAC policies,
    /// PII redaction, audit logging, and mutating request rate limiting.
    /// </summary>
    /// <param name="endpoints">The route builder to map Admin API routes onto.</param>
    /// <param name="pattern">The URL prefix for the Admin API route group (default <c>/pgbolt/api</c>).</param>
    /// <returns>The mapped <see cref="RouteGroupBuilder"/> so callers can attach authorization conventions.</returns>
    public static RouteGroupBuilder MapPgBoltAdminApi(this IEndpointRouteBuilder endpoints, string pattern = "/pgbolt/api")
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var services = endpoints.ServiceProvider;
        if (services.GetService<PgBoltOptions>() is null)
        {
            throw new InvalidOperationException("PgBolt admin API requires PgBolt core: call services.AddPgBolt(...) before MapPgBoltAdminApi.");
        }
        var options = services.GetService<PgBoltDashboardOptions>()
            ?? throw new InvalidOperationException("PgBolt dashboard is not registered: call services.AddPgBoltDashboard(...) before MapPgBoltAdminApi.");

        if ((options.ActionsPolicy is not null || options.QueueSettingsPolicy is not null || options.EnqueuePolicy is not null)
            && services.GetService<IAuthorizationService>() is null)
        {
            throw new InvalidOperationException(
                "PgBolt dashboard: ActionsPolicy, QueueSettingsPolicy, and EnqueuePolicy require services.AddAuthorization().");
        }

        var marker = new object();
        var group = endpoints.MapGroup(pattern).DisableAntiforgery().WithMetadata(marker)
            .AddEndpointFilter<AdminApiFilter>();
        var actionLogger = services.GetRequiredService<Microsoft.Extensions.Logging.ILoggerFactory>().CreateLogger(ActionEndpoints.LogCategory);
        AdminApiEndpoints.Map(group, actionLogger);
        DashboardStartupCheck.Register(services, marker);
        return group;
    }
}
