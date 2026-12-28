using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using PgBolt.Dashboard.Endpoints;
using PgBolt.Dashboard.Views;

namespace PgBolt.Dashboard.Security;

/// <summary>
/// Checks locality when authorization is absent, resolves request context into Items, and enforces capability policies
/// and CSRF checks for POST requests (§5.3). Assets pass locality checks without computing action policies.
/// </summary>
internal sealed class DashboardAccessFilter(PgBoltDashboardOptions options) : IEndpointFilter
{
    public async ValueTask<object?> InvokeAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        var http = context.HttpContext;
        var metadata = http.GetEndpoint()!.Metadata;
        var endpoint = metadata.GetMetadata<DashboardEndpoint>();
        // Short-circuit remote access check before querying fallback policy or resolving DashboardContext.
        if (!options.AllowAnonymousRemote && !DashboardAccess.IsLocal(http) && !DashboardAccess.HasExplicitAuthorization(metadata))
        {
            // Hosts without AddAuthorization (e.g. CreateSlimBuilder) do not register a policy provider.
            var hasFallback = metadata.GetMetadata<IAllowAnonymous>() is null
                && http.RequestServices.GetService<IAuthorizationPolicyProvider>() is { } policyProvider
                && await policyProvider.GetFallbackPolicyAsync() is not null;
            if (!hasFallback)
                return await DashboardView.ErrorAsync(http, 403, DashboardText.LocalOnlyError(options.Language));
        }
        if (endpoint is { Asset: true })
            return await next(context);

        var dashboard = await DashboardContext.ResolveAsync(http, endpoint?.PolicyMask ?? DashboardCapabilities.All);
        if (DashboardAccess.IsMutatingMethod(http.Request.Method))
        {
            var (allowed, deniedMessage) = endpoint?.Capability switch
            {
                DashboardCapability.QueueSettings => (dashboard.CanManageQueues, DashboardText.QueueSettingsDisabled(options.Language)),
                DashboardCapability.Enqueue => (dashboard.CanEnqueue, DashboardText.EnqueueDisabled(options.Language)),
                _ => (dashboard.CanAct, DashboardText.ActionsDisabled(options.Language)),
            };
            if (!allowed)
            {
                return await DashboardView.ErrorAsync(http, 403, deniedMessage);
            }
            if (!DashboardAccess.IsAllowedPost(http.Request))
            {
                return await DashboardView.ErrorAsync(http, 403, DashboardText.CsrfError(options.Language));
            }
            var limiter = http.RequestServices.GetService<DashboardRateLimiter>();
            if (limiter is not null && !limiter.TryAcquire(DashboardAccess.ClientKey(http), out var retryAfter))
            {
                http.Response.Headers.RetryAfter = retryAfter.ToString(System.Globalization.CultureInfo.InvariantCulture);
                return await DashboardView.ErrorAsync(http, StatusCodes.Status429TooManyRequests,
                    DashboardText.RateLimitedError(options.Language, retryAfter));
            }
        }
        return await next(context);
    }
}
