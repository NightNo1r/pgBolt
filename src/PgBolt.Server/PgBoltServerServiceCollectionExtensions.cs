using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using PgBolt.Postgres;
using PgBolt.Postgres.Client;
using PgBolt.Postgres.Diagnostics;
using PgBolt.Postgres.Hosting;
using PgBolt.Postgres.Storage;
using PgBolt.Server;
using PgBolt.Server.Runtime;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>Extension methods for registering PgBolt worker servers, filters, processing options, and health checks.</summary>
public static class PgBoltServerServiceCollectionExtensions
{
    /// <summary>Adds a virtual server (§3.1). Requires AddPgBolt. The first call registers a single hosted service.</summary>
    /// <param name="services">Service collection to register into.</param>
    /// <param name="name">Unique virtual server name (1-64 characters from <c>[A-Za-z0-9._-]</c>).</param>
    /// <param name="configure">Callback configuring the virtual server.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddPgBoltServer(this IServiceCollection services, string name, Action<PgBoltServerOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(name);
        ArgumentNullException.ThrowIfNull(configure);
        if (!services.Any(d => d.ServiceType == typeof(PgBoltOptions) && !d.IsKeyedService))
            throw new InvalidOperationException("AddPgBoltServer requires PgBolt core: call services.AddPgBolt(...) first.");
        if (!IsValidName(name))
            throw new ArgumentException(
                $"PgBolt server name '{name}' is invalid: use 1-64 characters from [A-Za-z0-9._-].", nameof(name));

        var existing = services
            .Where(d => d.ServiceType == typeof(ServerDefinition) && !d.IsKeyedService)
            .Select(d => d.ImplementationInstance)
            .OfType<ServerDefinition>()
            .ToList();
        if (existing.Any(s => s.Name == name))
            throw new InvalidOperationException($"PgBolt server '{name}' is already registered.");

        var options = new PgBoltServerOptions();
        configure(options);
        options.Validate(name);
        services.AddSingleton(new ServerDefinition(name, options));
        foreach (var register in options.FilterRegistrations)
            register(services);

        if (existing.Count == 0)
        {
            services.TryAddSingleton(sp => new MonoClock(sp.GetRequiredService<TimeProvider>()));
            services.TryAddSingleton<IServerStore>(sp => new PgBoltServerStore(sp.GetRequiredService<PgBoltStore>()));
            services.TryAddSingleton(new PgBoltProcessingOptions());
            services.TryAddSingleton(sp => new QueueSettingsCache(sp.GetRequiredService<IServerStore>(),
                sp.GetRequiredService<PgBoltProcessingOptions>(), sp.GetRequiredService<MonoClock>(),
                (sp.GetService<ILoggerFactory>() ?? NullLoggerFactory.Instance).CreateLogger("PgBolt.Processing"),
                sp.GetRequiredService<PgBoltMetrics>()));
            services.TryAddSingleton<IQueueSettingsRefresher>(sp => sp.GetRequiredService<QueueSettingsCache>());
            services.TryAddSingleton(sp => new ClusterQueueStats(sp.GetRequiredService<MonoClock>(), sp.GetRequiredService<PgBoltProcessingOptions>()));
            services.TryAddSingleton(sp => new ClusterTableStats(sp.GetRequiredService<MonoClock>(), sp.GetRequiredService<PgBoltProcessingOptions>()));
            services.TryAddSingleton(sp => new PgBoltMetrics(sp.GetRequiredService<PgBoltInstrumentation>(), sp.GetRequiredService<ClusterQueueStats>(),
                sp.GetRequiredService<ClusterTableStats>()));
            services.TryAddSingleton(sp => new PgBoltProcessingService(sp));
            services.AddHostedService(sp => sp.GetRequiredService<PgBoltProcessingService>());
            services.TryAddSingleton(sp => new PgBoltWorkerHealthCheck(
                sp.GetRequiredService<PgBoltProcessingService>(),
                sp.GetRequiredService<PgBoltMetrics>(),
                sp.GetRequiredService<ClusterQueueStats>(),
                sp.GetRequiredService<PgBoltProcessingOptions>(),
                sp.GetRequiredService<PgBoltOptions>()));
            services.TryAddSingleton(sp => new PgBoltLivenessHealthCheck(
                sp.GetRequiredService<PgBoltProcessingService>()));
        }
        return services;
    }

    /// <summary>
    /// Adds a virtual server bound to a keyed <c>AddKeyedPgBolt</c> instance. The first call for a given
    /// <paramref name="serviceKey"/> registers its isolated processing hosted service and runtime components.
    /// </summary>
    /// <param name="services">Service collection to register into.</param>
    /// <param name="serviceKey">Service key passed to <c>AddKeyedPgBolt</c>.</param>
    /// <param name="name">Unique virtual server name within this keyed instance (1-64 characters from <c>[A-Za-z0-9._-]</c>).</param>
    /// <param name="configure">Callback configuring the virtual server.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddKeyedPgBoltServer(this IServiceCollection services, string serviceKey, string name,
        Action<PgBoltServerOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(serviceKey);
        ArgumentNullException.ThrowIfNull(name);
        ArgumentNullException.ThrowIfNull(configure);
        if (!services.Any(d => d.ServiceType == typeof(PgBoltOptions) && d.IsKeyedService && Equals(d.ServiceKey, serviceKey)))
            throw new InvalidOperationException($"AddKeyedPgBoltServer requires AddKeyedPgBolt('{serviceKey}', ...) to be called first.");
        if (!IsValidName(name))
            throw new ArgumentException(
                $"PgBolt server name '{name}' is invalid: use 1-64 characters from [A-Za-z0-9._-].", nameof(name));

        var existing = services
            .Where(d => d.ServiceType == typeof(ServerDefinition) && d.IsKeyedService && Equals(d.ServiceKey, serviceKey))
            .Select(d => d.KeyedImplementationInstance)
            .OfType<ServerDefinition>()
            .ToList();
        if (existing.Any(s => s.Name == name))
            throw new InvalidOperationException($"PgBolt server '{name}' is already registered for key '{serviceKey}'.");

        var options = new PgBoltServerOptions();
        configure(options);
        options.Validate(name);
        services.AddKeyedSingleton(serviceKey, new ServerDefinition(name, options));
        foreach (var register in options.FilterRegistrations)
            register(services);

        if (existing.Count == 0)
        {
            services.TryAddKeyedSingleton(serviceKey, (sp, _) => new MonoClock(sp.GetRequiredService<TimeProvider>()));
            services.TryAddKeyedSingleton<IServerStore>(serviceKey, (sp, k) =>
                new PgBoltServerStore(sp.GetRequiredKeyedService<PgBoltStore>(k)));
            services.TryAddKeyedSingleton(serviceKey, new PgBoltProcessingOptions());
            services.TryAddKeyedSingleton(serviceKey, (sp, k) => new QueueSettingsCache(
                sp.GetRequiredKeyedService<IServerStore>(k),
                sp.GetRequiredKeyedService<PgBoltProcessingOptions>(k),
                sp.GetRequiredKeyedService<MonoClock>(k),
                (sp.GetService<ILoggerFactory>() ?? NullLoggerFactory.Instance).CreateLogger($"PgBolt.Processing.{k}"),
                sp.GetRequiredKeyedService<PgBoltMetrics>(k)));
            services.TryAddKeyedSingleton<IQueueSettingsRefresher>(serviceKey, (sp, k) =>
                sp.GetRequiredKeyedService<QueueSettingsCache>(k));
            services.TryAddKeyedSingleton(serviceKey, (sp, k) => new ClusterQueueStats(
                sp.GetRequiredKeyedService<MonoClock>(k),
                sp.GetRequiredKeyedService<PgBoltProcessingOptions>(k)));
            services.TryAddKeyedSingleton(serviceKey, (sp, k) => new ClusterTableStats(
                sp.GetRequiredKeyedService<MonoClock>(k),
                sp.GetRequiredKeyedService<PgBoltProcessingOptions>(k)));
            services.TryAddKeyedSingleton(serviceKey, (sp, k) => new PgBoltMetrics(
                sp.GetRequiredService<PgBoltInstrumentation>(),
                sp.GetRequiredKeyedService<ClusterQueueStats>(k),
                sp.GetRequiredKeyedService<ClusterTableStats>(k)));
            services.TryAddKeyedSingleton(serviceKey, (sp, k) => new PgBoltProcessingService(sp, (string)k!));
            services.AddSingleton<IHostedService>(sp => sp.GetRequiredKeyedService<PgBoltProcessingService>(serviceKey));
            services.TryAddKeyedSingleton(serviceKey, (sp, k) => new PgBoltWorkerHealthCheck(
                sp.GetRequiredKeyedService<PgBoltProcessingService>(k),
                sp.GetRequiredKeyedService<PgBoltMetrics>(k),
                sp.GetRequiredKeyedService<ClusterQueueStats>(k),
                sp.GetRequiredKeyedService<PgBoltProcessingOptions>(k),
                sp.GetRequiredKeyedService<PgBoltOptions>(k)));
            services.TryAddKeyedSingleton(serviceKey, (sp, k) => new PgBoltLivenessHealthCheck(
                sp.GetRequiredKeyedService<PgBoltProcessingService>(k)));
        }
        return services;
    }

    /// <summary>Configures processing options for a keyed <c>AddKeyedPgBoltServer</c> instance.</summary>
    /// <param name="services">Service collection to configure.</param>
    /// <param name="serviceKey">Service key passed to <c>AddKeyedPgBolt</c>.</param>
    /// <param name="configure">Callback configuring the processing options.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection ConfigureKeyedPgBoltProcessing(this IServiceCollection services, string serviceKey,
        Action<PgBoltProcessingOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(serviceKey);
        ArgumentNullException.ThrowIfNull(configure);
        var options = services
            .Where(d => d.ServiceType == typeof(PgBoltProcessingOptions) && d.IsKeyedService && Equals(d.ServiceKey, serviceKey))
            .Select(d => d.KeyedImplementationInstance)
            .OfType<PgBoltProcessingOptions>()
            .FirstOrDefault();
        if (options is null)
        {
            options = new PgBoltProcessingOptions();
            services.AddKeyedSingleton(serviceKey, options);
        }
        configure(options);
        options.Validate();
        return services;
    }

    /// <summary>Adds a global filter for all servers in this process. It runs before server-specific filters (§3.6).</summary>
    /// <typeparam name="T">Filter implementation type to register as scoped.</typeparam>
    /// <param name="services">Service collection to register into.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddPgBoltJobFilter<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] T>(
        this IServiceCollection services) where T : class, IJobFilter
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddSingleton(new GlobalJobFilter(typeof(T)));
        services.TryAddScoped<T>();
        return services;
    }

    /// <summary>Configures process-wide job processing (§3.1). Can be called before or after AddPgBoltServer.</summary>
    /// <param name="services">Service collection to configure.</param>
    /// <param name="configure">Callback configuring the processing options.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection ConfigurePgBoltProcessing(this IServiceCollection services, Action<PgBoltProcessingOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);
        var options = services
            .Where(d => d.ServiceType == typeof(PgBoltProcessingOptions) && !d.IsKeyedService)
            .Select(d => d.ImplementationInstance)
            .OfType<PgBoltProcessingOptions>()
            .FirstOrDefault();
        if (options is null)
        {
            options = new PgBoltProcessingOptions();
            services.AddSingleton(options);
        }
        configure(options);
        options.Validate();
        return services;
    }

    /// <summary>Registers PgBolt readiness health checks for both the database and worker runtime.</summary>
    /// <param name="builder">Health checks builder.</param>
    /// <param name="dbName">Name for the database health check registration.</param>
    /// <param name="workerName">Name for the worker readiness health check registration.</param>
    /// <param name="failureStatus">Status reported when a check fails.</param>
    /// <param name="tags">Optional tags applied to both registrations.</param>
    /// <param name="timeout">Optional per-check timeout.</param>
    /// <returns>The health checks builder for chaining.</returns>
    public static IHealthChecksBuilder AddPgBoltHealthChecks(
        this IHealthChecksBuilder builder,
        string dbName = "pgbolt-db",
        string workerName = "pgbolt-worker",
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null,
        TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.AddPgBoltDatabaseHealthCheck(dbName, failureStatus, tags, timeout);
        return builder.Add(new HealthCheckRegistration(
            workerName,
            static sp => sp.GetRequiredService<PgBoltWorkerHealthCheck>(),
            failureStatus,
            tags,
            timeout));
    }

    /// <summary>
    /// Registers <see cref="PgBoltLivenessHealthCheck"/> for Kubernetes liveness probes. It stays healthy during
    /// transient PostgreSQL outages and fails only on fatal in-process faults.
    /// </summary>
    /// <param name="builder">Health checks builder.</param>
    /// <param name="name">Name for the liveness health check registration.</param>
    /// <param name="failureStatus">Status reported when the check fails.</param>
    /// <param name="tags">Optional tags applied to the registration.</param>
    /// <param name="timeout">Optional check timeout.</param>
    /// <returns>The health checks builder for chaining.</returns>
    public static IHealthChecksBuilder AddPgBoltLivenessHealthCheck(
        this IHealthChecksBuilder builder,
        string name = "pgbolt-liveness",
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null,
        TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.Add(new HealthCheckRegistration(
            name,
            static sp => sp.GetRequiredService<PgBoltLivenessHealthCheck>(),
            failureStatus,
            tags,
            timeout));
    }

    private static bool IsValidName(string name)
    {
        if (name.Length is < 1 or > 64)
            return false;
        foreach (var c in name)
            if (!char.IsAsciiLetterOrDigit(c) && c is not ('.' or '_' or '-'))
                return false;
        return true;
    }
}
