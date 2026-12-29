using System.Net;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Http;

namespace PgBolt.Dashboard.Security;

internal static class DashboardAccess
{
    /// <summary>Explicit endpoint authorization metadata (excluding fallback policy and AllowAnonymous).</summary>
    public static bool HasExplicitAuthorization(EndpointMetadataCollection metadata) =>
        metadata.GetMetadata<IAllowAnonymous>() is null
        && (metadata.GetMetadata<IAuthorizeData>() is not null
            || metadata.GetMetadata<AuthorizationPolicy>() is not null
            || metadata.GetMetadata<IAuthorizationRequirementData>() is not null);

    /// <summary>Checks endpoint authorization via IAuthorizeData, AuthorizationPolicy, IAuthorizationRequirementData or a fallback policy. IAllowAnonymous overrides it (§5.3).</summary>
    public static bool HasAuthorization(EndpointMetadataCollection metadata, bool hasFallbackPolicy)
    {
        if (metadata.GetMetadata<IAllowAnonymous>() is not null)
            return false;
        return hasFallbackPolicy || HasExplicitAuthorization(metadata);
    }

    /// <summary>Tests for loopback, including IPv4-mapped addresses, without reverse proxy headers. A missing address counts as remote.</summary>
    public static bool IsLocal(HttpContext http)
    {
        var a = http.Connection.RemoteIpAddress;
        var headers = http.Request.Headers;
        return a is not null
               && IPAddress.IsLoopback(a.IsIPv4MappedToIPv6 ? a.MapToIPv4() : a)
               && !headers.ContainsKey("Forwarded")
               && !headers.ContainsKey("X-Forwarded-For")
               && !headers.ContainsKey("X-Real-IP")
               && !headers.ContainsKey("X-Original-For")
               && !headers.ContainsKey("CF-Connecting-IP")
               && !headers.ContainsKey("True-Client-IP")
               && !headers.ContainsKey("X-Azure-ClientIP");
    }

    /// <summary>Checks whether the request carries cookies (used to decide CSRF enforcement on API routes).</summary>
    public static bool HasCookie(HttpRequest request) =>
        request.Headers.ContainsKey("Cookie") || request.Cookies.Count > 0;

    /// <summary>CSRF check for browser htmx POST requests: requires HX-Request and same-origin check.</summary>
    public static bool IsAllowedPost(HttpRequest request)
    {
        if (request.Headers["HX-Request"] != "true")
        {
            return false;
        }
        return IsSameOrigin(request);
    }

    /// <summary>Checks Sec-Fetch-Site: same-origin, or matches Origin scheme, host, and port when Sec-Fetch-Site is absent.</summary>
    public static bool IsSameOrigin(HttpRequest request)
    {
        if (request.Headers.TryGetValue("Sec-Fetch-Site", out var site))
        {
            return site == "same-origin";
        }
        if (!Uri.TryCreate(request.Headers.Origin.ToString(), UriKind.Absolute, out var origin))
        {
            return false;
        }
        var https = string.Equals(request.Scheme, "https", StringComparison.OrdinalIgnoreCase);
        return string.Equals(origin.Scheme, request.Scheme, StringComparison.OrdinalIgnoreCase)
               && string.Equals(origin.Host, request.Host.Host, StringComparison.OrdinalIgnoreCase)
               && origin.Port == (request.Host.Port ?? (https ? 443 : 80));
    }

    /// <summary>Checks whether an HTTP method mutates state (POST, PUT, or DELETE).</summary>
    public static bool IsMutatingMethod(string method) =>
        HttpMethods.IsPost(method) || HttpMethods.IsPut(method) || HttpMethods.IsDelete(method);

    /// <summary>Extracts a normalized client IP key for rate limiting.</summary>
    public static string ClientKey(HttpContext http)
    {
        var ip = http.Connection.RemoteIpAddress;
        if (ip is null)
        {
            return "unknown";
        }
        return (ip.IsIPv4MappedToIPv6 ? ip.MapToIPv4() : ip).ToString();
    }
}
