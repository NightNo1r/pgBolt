using System.ComponentModel;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using PgBolt.Postgres;

namespace PgBolt.Dashboard.Endpoints;

/// <summary>Internal dashboard type (not part of the public package contract): per-request context passed to shell and pages.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public sealed record DashboardContext(string BasePath, bool CanAct, TimeSpan RefreshInterval, TimeSpan? EventsRetention,
    string CssUrl, string HtmxUrl, string ScriptUrl,
    bool? CanManageQueuesOverride = null, bool? CanEnqueueOverride = null,
    DashboardLanguage Language = DashboardLanguage.English,
    bool HideJobArgs = false, bool HideExceptionStackTraces = false,
    Func<string, string, string>? ArgsRedactor = null,
    IReadOnlyList<IJobArgsRedactor>? Redactors = null)
{
    public bool CanManageQueues => CanManageQueuesOverride ?? CanAct;
    public bool CanEnqueue => CanEnqueueOverride ?? CanAct;
    public string Lang => Language == DashboardLanguage.English ? "en" : "ru";

    /// <summary>
    /// Reads context cached in HttpContext.Items by the access filter, or builds and caches it without invoking
    /// IAuthorizationService (actions stay hidden when ActionsPolicy is set).
    /// </summary>
    internal static DashboardContext Of(HttpContext http)
    {
        if (http.Items.TryGetValue(typeof(DashboardContext), out var cached) && cached is DashboardContext existing)
            return existing;
        var options = http.RequestServices.GetRequiredService<PgBoltDashboardOptions>();
        var canAct = !options.ReadOnly && options.ActionsPolicy is null;
        var canManageQueues = !options.ReadOnly && (options.QueueSettingsPolicy ?? options.ActionsPolicy) is null;
        var canEnqueue = !options.ReadOnly && (options.EnqueuePolicy ?? options.ActionsPolicy) is null;
        return Create(http, options, canAct, canManageQueues, canEnqueue);
    }

    /// <summary>Resolves request context including CanAct, CanManageQueues, and CanEnqueue and caches it in Items.</summary>
    internal static async Task<DashboardContext> ResolveAsync(HttpContext http)
    {
        if (http.Items.TryGetValue(typeof(DashboardContext), out var cached) && cached is DashboardContext existing)
            return existing;
        var options = http.RequestServices.GetRequiredService<PgBoltDashboardOptions>();
        var canAct = false;
        var canManageQueues = false;
        var canEnqueue = false;
        if (!options.ReadOnly)
        {
            var auth = http.RequestServices.GetService<IAuthorizationService>();
            var evaluated = new Dictionary<string, bool>(StringComparer.Ordinal);
            async Task<bool> CheckAsync(string? policy)
            {
                if (policy is null)
                    return true;
                if (evaluated.TryGetValue(policy, out var cachedResult))
                    return cachedResult;
                var service = auth ?? http.RequestServices.GetRequiredService<IAuthorizationService>();
                var allowed = (await service.AuthorizeAsync(http.User, policy)).Succeeded;
                evaluated[policy] = allowed;
                return allowed;
            }
            canAct = await CheckAsync(options.ActionsPolicy);
            canManageQueues = await CheckAsync(options.QueueSettingsPolicy ?? options.ActionsPolicy);
            canEnqueue = await CheckAsync(options.EnqueuePolicy ?? options.ActionsPolicy);
        }
        return Create(http, options, canAct, canManageQueues, canEnqueue);
    }

    private static DashboardContext Create(HttpContext http, PgBoltDashboardOptions options, bool canAct, bool canManageQueues, bool canEnqueue)
    {
        var services = http.RequestServices;
        var assets = services.GetRequiredService<DashboardAssets>();
        IReadOnlyList<IJobArgsRedactor>? redactors = null;
        if (services.GetService<IJobArgsRedactor>() is not null)
            redactors = [.. services.GetServices<IJobArgsRedactor>()];
        var context = new DashboardContext(
            DashboardPaths.BasePath(http),
            canAct,
            options.RefreshInterval,
            services.GetRequiredService<PgBoltOptions>().EventsRetention,
            assets.CssUrl,
            assets.HtmxUrl,
            assets.ScriptUrl,
            canManageQueues,
            canEnqueue,
            options.Language,
            options.HideJobArgs,
            options.HideExceptionStackTraces,
            options.ArgsRedactor,
            redactors);
        http.Items[typeof(DashboardContext)] = context;
        return context;
    }
}
