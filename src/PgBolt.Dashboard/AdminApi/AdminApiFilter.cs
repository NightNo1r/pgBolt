using System.Globalization;
using System.Text.Json.Serialization.Metadata;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using PgBolt.Dashboard.Endpoints;
using PgBolt.Dashboard.Security;
using PgBolt.Dashboard.Views;

namespace PgBolt.Dashboard.AdminApi;

/// <summary>
/// Enforces locality/authorization, capability RBAC, cookie-only CSRF protection, per-IP rate limiting,
/// and security/no-store headers on JSON Admin API endpoints.
/// </summary>
internal sealed class AdminApiFilter(PgBoltDashboardOptions options, ILogger<AdminApiFilter> logger) : IEndpointFilter
{
    public async ValueTask<object?> InvokeAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        var http = context.HttpContext;
        var metadata = http.GetEndpoint()!.Metadata;
        var endpoint = metadata.GetMetadata<DashboardEndpoint>();

        DashboardView.ApplySecurityHeaders(http);
        http.Response.Headers.CacheControl = "no-store";

        if (!options.AllowAnonymousRemote && !DashboardAccess.IsLocal(http) && !DashboardAccess.HasExplicitAuthorization(metadata))
        {
            var hasFallback = metadata.GetMetadata<IAllowAnonymous>() is null
                && http.RequestServices.GetService<IAuthorizationPolicyProvider>() is { } policyProvider
                && await policyProvider.GetFallbackPolicyAsync() is not null;
            if (!hasFallback)
            {
                return JsonError(StatusCodes.Status403Forbidden, DashboardText.LocalOnlyError(options.Language));
            }
        }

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
                return JsonError(StatusCodes.Status403Forbidden, deniedMessage);
            }

            // Non-cookie API callers (e.g. Bearer token / curl) omit HX-Request; cookie-authenticated requests still require same-origin CSRF proof.
            if (DashboardAccess.HasCookie(http.Request) && !DashboardAccess.IsSameOrigin(http.Request))
            {
                return JsonError(StatusCodes.Status403Forbidden, DashboardText.CsrfError(options.Language));
            }

            var limiter = http.RequestServices.GetService<DashboardRateLimiter>();
            if (limiter is not null && !limiter.TryAcquire(DashboardAccess.ClientKey(http), out var retryAfter))
            {
                http.Response.Headers.RetryAfter = retryAfter.ToString(CultureInfo.InvariantCulture);
                return JsonError(StatusCodes.Status429TooManyRequests, DashboardText.RateLimitedError(options.Language, retryAfter));
            }
        }

        try
        {
            return await next(context);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && http.RequestAborted.IsCancellationRequested))
        {
            var (status, message) = DashboardErrorFilter.Classify(ex, options.Language);
            if (status >= StatusCodes.Status500InternalServerError)
            {
                DashboardErrorFilter.LogRequestFailed(logger, ex, http.Request.Method, http.Request.Path);
            }
            return JsonError(status, message);
        }
    }

    internal static IResult Json<T>(T value, JsonTypeInfo<T> typeInfo, int statusCode = StatusCodes.Status200OK) =>
        Results.Json(value, typeInfo, statusCode: statusCode);

    internal static IResult JsonError(int statusCode, string message) =>
        Json(new ApiErrorResponse(message), AdminApiJsonContext.Default.ApiErrorResponse, statusCode);
}
