using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PgBolt.Dashboard.Endpoints;

namespace PgBolt.Dashboard.Security;

/// <summary>
/// Group conventions apply after MapPgBoltDashboard, so authorization is checked on ApplicationStarted by scanning
/// EndpointDataSource for endpoints belonging to this group (marker metadata). No static state is used (§5.3).
/// </summary>
internal static partial class DashboardStartupCheck
{
    public static void Register(IServiceProvider services, object marker) =>
        services.GetRequiredService<IHostApplicationLifetime>().ApplicationStarted.Register(() => Check(services, marker));

    private static void Check(IServiceProvider services, object marker)
    {
        var options = services.GetRequiredService<PgBoltDashboardOptions>();
        var logger = services.GetRequiredService<ILoggerFactory>().CreateLogger(typeof(DashboardStartupCheck));
        var policyProvider = services.GetService<IAuthorizationPolicyProvider>();
        // Default provider returns completed tasks; the ApplicationStarted callback is synchronous.
        var endpoints = services.GetRequiredService<EndpointDataSource>().Endpoints;
        if (!options.ReadOnly
            && endpoints.FirstOrDefault(e => e.Metadata.GetMetadata<DashboardEndpoint>() is not null)?.Metadata.Contains(marker) == true)
        {
            CheckPolicy(policyProvider, logger, nameof(options.ActionsPolicy), options.ActionsPolicy);
            if (options.QueueSettingsPolicy != options.ActionsPolicy)
            {
                CheckPolicy(policyProvider, logger, nameof(options.QueueSettingsPolicy), options.QueueSettingsPolicy);
            }
            if (options.EnqueuePolicy != options.ActionsPolicy && options.EnqueuePolicy != options.QueueSettingsPolicy)
            {
                CheckPolicy(policyProvider, logger, nameof(options.EnqueuePolicy), options.EnqueuePolicy);
            }
        }
        var hasFallback = policyProvider is not null && policyProvider.GetFallbackPolicyAsync().GetAwaiter().GetResult() is not null;
        var unauthorized = endpoints.Any(e => e.Metadata.Contains(marker) && !DashboardAccess.HasAuthorization(e.Metadata, hasFallback));
        if (!unauthorized)
        {
            return;
        }
        if (options.AllowAnonymousRemote)
        {
            Log.AnonymousRemoteAccessAllowed(logger);
        }
        else
        {
            Log.LocalRequestsOnly(logger);
        }
    }

    private static void CheckPolicy(IAuthorizationPolicyProvider? policyProvider, ILogger logger, string optionName, string? policy)
    {
        if (policy is not null && policyProvider?.GetPolicyAsync(policy).GetAwaiter().GetResult() is null)
        {
            Log.ActionsPolicyNotRegistered(logger, optionName, policy);
        }
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 7000, EventName = nameof(ActionsPolicyNotRegistered), Level = LogLevel.Error,
            Message = "PgBolt dashboard: {OptionName} '{Policy}' is not registered: every dashboard request fails until AddAuthorization defines it.")]
        internal static partial void ActionsPolicyNotRegistered(ILogger logger, string optionName, string policy);

        [LoggerMessage(EventId = 7001, EventName = nameof(AnonymousRemoteAccessAllowed), Level = LogLevel.Warning,
            Message = "PgBolt dashboard allows anonymous remote access (AllowAnonymousRemote = true).")]
        internal static partial void AnonymousRemoteAccessAllowed(ILogger logger);

        [LoggerMessage(EventId = 7002, EventName = nameof(LocalRequestsOnly), Level = LogLevel.Warning,
            Message = "PgBolt dashboard is reachable only from local requests: add RequireAuthorization(...) to the dashboard group or set AllowAnonymousRemote.")]
        internal static partial void LocalRequestsOnly(ILogger logger);
    }
}
