using Microsoft.AspNetCore.Http;
using Npgsql;

namespace PgBolt.Dashboard;

/// <summary>Dashboard interface language.</summary>
public enum DashboardLanguage
{
    /// <summary>Russian interface language.</summary>
    Russian = 0,
    /// <summary>English interface language.</summary>
    English = 1,
}

/// <summary>Dashboard options configured through <c>services.AddPgBoltDashboard(o => …)</c>.</summary>
public sealed class PgBoltDashboardOptions
{
    /// <summary>Default Content-Security-Policy header value sent on HTML responses.</summary>
    public const string DefaultContentSecurityPolicy =
        "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; base-uri 'self'; form-action 'self'; frame-ancestors 'none'; object-src 'none'";

    private static readonly TimeSpan MaxInterval = TimeSpan.FromDays(1);

    /// <summary>Authorization policy for actions and enqueuing jobs. When null, anyone who can view the dashboard may act.</summary>
    public string? ActionsPolicy { get; set; }

    /// <summary>Authorization policy for changing queue settings. When null, <see cref="ActionsPolicy"/> is used.</summary>
    public string? QueueSettingsPolicy { get; set; }

    /// <summary>Authorization policy for enqueuing jobs from the UI. When null, <see cref="ActionsPolicy"/> is used.</summary>
    public string? EnqueuePolicy { get; set; }

    /// <summary>Hides actions and returns 403 for POST requests.</summary>
    public bool ReadOnly { get; set; }

    /// <summary>Dashboard UI language (defaults to <see cref="DashboardLanguage.English"/>).</summary>
    public DashboardLanguage Language { get; set; } = DashboardLanguage.English;

    /// <summary>Content-Security-Policy header value sent on HTML responses. Null or empty disables the header.</summary>
    public string? ContentSecurityPolicy { get; set; } = DefaultContentSecurityPolicy;

    /// <summary>Marks static asset cache control as <c>private</c> instead of <c>public</c> (recommended behind auth proxies).</summary>
    public bool PrivateAssetCache { get; set; }

    /// <summary>Trusts the <c>X-Forwarded-Prefix</c> header when building the dashboard base path.</summary>
    public bool TrustForwardedPrefix { get; set; }

    /// <summary>Custom operator name resolver for audit logs; falls back to <c>ClaimsPrincipal</c> when null or empty.</summary>
    public Func<HttpContext, string?>? OperatorNameResolver { get; set; }

    /// <summary>Hides job arguments in detail cards (PII/secrets).</summary>
    public bool HideJobArgs { get; set; }

    /// <summary>Hides exception messages and stack traces in cards and lists.</summary>
    public bool HideExceptionStackTraces { get; set; }

    /// <summary>Optional function to redact job arguments JSON before display: <c>(jobType, argsJson) => redactedJson</c>.</summary>
    public Func<string, string, string>? ArgsRedactor { get; set; }

    /// <summary>Maximum request body or JSON arguments size when enqueuing a job through the UI (default 256 KB).</summary>
    public int MaxEnqueueBodyBytes { get; set; } = 256 * 1024;

    /// <summary>Maximum number of dashboard database queries executed concurrently (default 16).</summary>
    public int MaxConcurrentQueries { get; set; } = 16;

    /// <summary>Maximum number of mutating requests per minute per client IP (default 120; set to 0 to disable).</summary>
    public int MaxMutationsPerMinute { get; set; } = 120;

    /// <summary>Optional default lookback window in days applied to terminal job lists and recurring run history when no start timestamp is supplied.</summary>
    public int? DefaultSearchWindowDays { get; set; }

    /// <summary>Optional dedicated data source (for example a read replica) for dashboard reads. Defaults to the primary PgBolt data source.</summary>
    public NpgsqlDataSource? ReadDataSource { get; set; }

    /// <summary>
    /// Allows remote access without authorization on the dashboard route group.
    /// </summary>
    /// <remarks>By default, a group without authorization accepts only loopback <c>RemoteIpAddress</c> requests with no
    /// <c>Forwarded</c>, <c>X-Forwarded-For</c>, <c>X-Real-IP</c>, <c>X-Original-For</c>, <c>CF-Connecting-IP</c>,
    /// <c>True-Client-IP</c>, or <c>X-Azure-ClientIP</c> headers. A service mesh sidecar such as Envoy or Istio
    /// can appear local (127.0.0.6 or 127.0.0.1) when it omits these headers. Configure group authorization with
    /// <c>RequireAuthorization</c> in a mesh.</remarks>
    public bool AllowAnonymousRemote { get; set; }

    /// <summary>Sets <c>SET LOCAL statement_timeout</c> for each dashboard statement.</summary>
    public TimeSpan QueryTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Time budget for chunked scans, including the Succeeded, Failed and Cancelled lists.</summary>
    public TimeSpan ScanBudget { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>Poll interval for the hourly overview and queue counts.</summary>
    public TimeSpan RefreshInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Marks a server unresponsive when its heartbeat is older than this threshold.</summary>
    public TimeSpan ServerStaleAfter { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>Shows the stale statistics banner when the <c>stats</c> task is past <c>next_run_at</c> by this threshold plus the interval allowance.</summary>
    public TimeSpan StatsStaleAfter { get; set; } = TimeSpan.FromMinutes(1);

    internal void Validate()
    {
        if (QueryTimeout < TimeSpan.FromMilliseconds(1) || QueryTimeout > MaxInterval)
        {
            throw new InvalidOperationException("PgBolt dashboard: QueryTimeout must be in [1 ms, 1 day].");
        }
        if (RefreshInterval < TimeSpan.FromSeconds(1) || RefreshInterval > MaxInterval)
        {
            throw new InvalidOperationException("PgBolt dashboard: RefreshInterval must be in [1 s, 1 day].");
        }
        ValidateInterval(ScanBudget, nameof(ScanBudget));
        ValidateInterval(ServerStaleAfter, nameof(ServerStaleAfter));
        ValidateInterval(StatsStaleAfter, nameof(StatsStaleAfter));
        ValidatePolicy(ActionsPolicy, nameof(ActionsPolicy));
        ValidatePolicy(QueueSettingsPolicy, nameof(QueueSettingsPolicy));
        ValidatePolicy(EnqueuePolicy, nameof(EnqueuePolicy));
        if (MaxEnqueueBodyBytes <= 0)
        {
            throw new InvalidOperationException("PgBolt dashboard: MaxEnqueueBodyBytes must be positive.");
        }
        if (MaxConcurrentQueries < 1)
        {
            throw new InvalidOperationException("PgBolt dashboard: MaxConcurrentQueries must be at least 1.");
        }
        if (MaxMutationsPerMinute < 0)
        {
            throw new InvalidOperationException("PgBolt dashboard: MaxMutationsPerMinute must be non-negative.");
        }
        if (DefaultSearchWindowDays is <= 0)
        {
            throw new InvalidOperationException("PgBolt dashboard: DefaultSearchWindowDays must be null or positive.");
        }
    }

    private static void ValidatePolicy(string? policy, string name)
    {
        if (policy is not null && string.IsNullOrWhiteSpace(policy))
            throw new InvalidOperationException($"PgBolt dashboard: {name} must be null or a non-blank policy name.");
    }

    private static void ValidateInterval(TimeSpan value, string name)
    {
        if (value <= TimeSpan.Zero || value > MaxInterval)
            throw new InvalidOperationException($"PgBolt dashboard: {name} must be in (0, 1 day].");
    }
}
