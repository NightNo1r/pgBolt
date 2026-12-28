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
    /// <summary>Whether the current operator can modify queue settings.</summary>
    public bool CanManageQueues => CanManageQueuesOverride ?? CanAct;

    /// <summary>Whether the current operator can enqueue jobs from the UI.</summary>
    public bool CanEnqueue => CanEnqueueOverride ?? CanAct;

    /// <summary>HTML language attribute (<c>en</c> or <c>ru</c>).</summary>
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

    /// <summary>Resolves request context evaluating only policies requested by <paramref name="mask"/> and caches it in Items.</summary>
    internal static async Task<DashboardContext> ResolveAsync(HttpContext http, DashboardCapabilities mask = DashboardCapabilities.All)
    {
        if (http.Items.TryGetValue(typeof(DashboardContext), out var cached) && cached is DashboardContext existing)
        {
            return existing;
        }
        var options = http.RequestServices.GetRequiredService<PgBoltDashboardOptions>();
        var canAct = false;
        var canManageQueues = false;
        var canEnqueue = false;
        if (!options.ReadOnly && mask != DashboardCapabilities.None)
        {
            var auth = http.RequestServices.GetService<IAuthorizationService>();
            var needAct = (mask & DashboardCapabilities.Action) != 0;
            var needQueues = (mask & DashboardCapabilities.QueueSettings) != 0;
            var needEnqueue = (mask & DashboardCapabilities.Enqueue) != 0;

            var actPolicy = options.ActionsPolicy;
            var queuePolicy = options.QueueSettingsPolicy ?? actPolicy;
            var enqueuePolicy = options.EnqueuePolicy ?? actPolicy;

            // Avoid allocating a dictionary for at most three policy names.
            string? cached1 = null;
            var value1 = false;
            string? cached2 = null;
            var value2 = false;

            async Task<bool> CheckAsync(string? policy)
            {
                if (policy is null)
                {
                    return true;
                }
                if (string.Equals(policy, cached1, StringComparison.Ordinal))
                {
                    return value1;
                }
                if (string.Equals(policy, cached2, StringComparison.Ordinal))
                {
                    return value2;
                }
                var service = auth ?? http.RequestServices.GetRequiredService<IAuthorizationService>();
                var allowed = (await service.AuthorizeAsync(http.User, policy)).Succeeded;
                if (cached1 is null)
                {
                    cached1 = policy;
                    value1 = allowed;
                }
                else if (cached2 is null)
                {
                    cached2 = policy;
                    value2 = allowed;
                }
                return allowed;
            }

            if (needAct)
            {
                canAct = await CheckAsync(actPolicy);
            }
            if (needQueues)
            {
                canManageQueues = await CheckAsync(queuePolicy);
            }
            if (needEnqueue)
            {
                canEnqueue = await CheckAsync(enqueuePolicy);
            }
        }
        return Create(http, options, canAct, canManageQueues, canEnqueue);
    }

    private static DashboardContext Create(HttpContext http, PgBoltDashboardOptions options, bool canAct, bool canManageQueues, bool canEnqueue)
    {
        var services = http.RequestServices;
        var assets = services.GetRequiredService<DashboardAssets>();
        IReadOnlyList<IJobArgsRedactor> redactors = services.GetService<IJobArgsRedactor>() is null
            ? Array.Empty<IJobArgsRedactor>()
            : [.. services.GetServices<IJobArgsRedactor>()];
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
            redactors.Count == 0 ? null : redactors);
        http.Items[typeof(DashboardContext)] = context;
        return context;
    }
}
