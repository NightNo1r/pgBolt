using System.Diagnostics.Metrics;
using System.Globalization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PgBolt;
using PgBolt.Postgres;
using PgBolt.Postgres.Client;
using PgBolt.Postgres.Diagnostics;
using PgBolt.Postgres.Hosting;
using PgBolt.Postgres.Jobs;
using PgBolt.Postgres.Recurring;
using PgBolt.Postgres.Schema;
using PgBolt.Postgres.Storage;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>Dependency injection registration extensions for PgBolt.</summary>
public static class PgBoltServiceCollectionExtensions
{
    /// <summary>Registers PgBolt client, storage, migrations, maintenance, and hosted initializer services.</summary>
    /// <param name="services">Service collection to register into.</param>
    /// <param name="configure">Delegate configuring <see cref="PgBoltOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddPgBolt(this IServiceCollection services, Action<PgBoltOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        EnsureNotRegistered(services);

        var options = new PgBoltOptions();
        configure(options);
        options.Validate();

        var registry = new JobRegistry();
        var builder = new JobsBuilder(services, registry, options);
        foreach (var register in options.JobRegistrations)
            register(builder);
        foreach (var register in options.ServiceRegistrations)
            register(services, null);

        services.AddSingleton(options);
        services.AddSingleton(registry);
        RegisterCoreServices(services);
        return services;
    }

    /// <summary>Registers PgBolt services configured with access to the <see cref="IServiceProvider"/>.</summary>
    /// <param name="services">Service collection to register into.</param>
    /// <param name="configure">Delegate configuring <see cref="PgBoltOptions"/> using resolved services.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddPgBolt(this IServiceCollection services, Action<IServiceProvider, PgBoltOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        EnsureNotRegistered(services);

        var registry = new JobRegistry();
        services.AddSingleton(sp =>
        {
            _ = sp.GetRequiredService<PgBoltOptions>();
            return registry;
        });
        services.AddSingleton(sp =>
        {
            var options = new PgBoltOptions();
            configure(sp, options);
            if (options.DataSource is null && string.IsNullOrWhiteSpace(options.ConnectionString))
            {
                options.DataSource = sp.GetService<NpgsqlDataSource>();
            }

            if (options.ServiceRegistrations.Count > 0)
            {
                throw new InvalidOperationException(
                    "PgBolt: AddEnqueueFilter, AddArgsUpcaster, and AddArgsRedactor cannot be used inside " +
                    "AddPgBolt(Action<IServiceProvider, PgBoltOptions>); register them directly on IServiceCollection.");
            }

            options.Validate();
            var builder = new JobsBuilder(null, registry, options);
            foreach (var register in options.JobRegistrations)
                register(builder);
            return options;
        });

        RegisterCoreServices(services);
        return services;
    }

    /// <summary>Registers PgBolt services bound from an <see cref="IConfiguration"/> section.</summary>
    /// <param name="services">Service collection to register into.</param>
    /// <param name="section">Configuration section containing PgBolt options.</param>
    /// <param name="configure">Optional callback to override or extend bound options.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddPgBolt(this IServiceCollection services, IConfiguration section,
        Action<PgBoltOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(section);
        return services.AddPgBolt(options =>
        {
            BindFromConfiguration(section, options);
            configure?.Invoke(options);
        });
    }

    /// <summary>
    /// Registers an isolated keyed PgBolt instance (options, data source, store, client, managers, maintenance, and initializer)
    /// under <paramref name="serviceKey"/> so multiple schemas or databases can coexist in one host.
    /// </summary>
    /// <param name="services">Service collection to register into.</param>
    /// <param name="serviceKey">Non-empty unique key identifying this PgBolt instance.</param>
    /// <param name="configure">Configuration delegate for this instance's <see cref="PgBoltOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddKeyedPgBolt(this IServiceCollection services, string serviceKey, Action<PgBoltOptions> configure)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(serviceKey);
        ArgumentNullException.ThrowIfNull(configure);
        EnsureKeyNotRegistered(services, serviceKey);

        var options = new PgBoltOptions();
        configure(options);
        options.Validate();

        var registry = new JobRegistry();
        var builder = new JobsBuilder(services, registry, options, serviceKey);
        foreach (var register in options.JobRegistrations)
            register(builder);
        foreach (var register in options.ServiceRegistrations)
            register(services, serviceKey);

        services.AddKeyedSingleton(serviceKey, options);
        services.AddKeyedSingleton(serviceKey, registry);
        RegisterKeyedCoreServices(services, serviceKey);
        return services;
    }

    /// <summary>
    /// Registers an isolated keyed PgBolt instance configured from an <see cref="IConfiguration"/> section.
    /// </summary>
    /// <param name="services">Service collection to register into.</param>
    /// <param name="serviceKey">Non-empty unique key identifying this PgBolt instance.</param>
    /// <param name="section">Configuration section to bind.</param>
    /// <param name="configure">Optional callback to apply additional configuration.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddKeyedPgBolt(this IServiceCollection services, string serviceKey, IConfiguration section,
        Action<PgBoltOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(section);
        return services.AddKeyedPgBolt(serviceKey, options =>
        {
            BindFromConfiguration(section, options);
            configure?.Invoke(options);
        });
    }

    private static void EnsureNotRegistered(IServiceCollection services)
    {
        if (services.Any(d => d.ServiceType == typeof(PgBoltOptions) && !d.IsKeyedService))
            throw new InvalidOperationException("AddPgBolt has already been called for this service collection.");
    }

    private static void EnsureKeyNotRegistered(IServiceCollection services, string serviceKey)
    {
        if (services.Any(d => d.ServiceType == typeof(PgBoltOptions) && d.IsKeyedService && Equals(d.ServiceKey, serviceKey)))
            throw new InvalidOperationException($"AddKeyedPgBolt has already been called with key '{serviceKey}'.");
    }

    private static void RegisterCoreServices(IServiceCollection services)
    {
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton(sp => new PgBoltInstrumentation(sp.GetService<IMeterFactory>(), sp.GetRequiredService<TimeProvider>(),
            sp.GetService<ILoggerFactory>()));
        services.TryAddSingleton(sp => new PgBoltClientMetrics(sp.GetRequiredService<PgBoltInstrumentation>()));
        services.AddSingleton(sp =>
        {
            var options = sp.GetRequiredService<PgBoltOptions>();
            return options.DataSource is { } ds
                ? new PgBoltDataSource(ds, owned: false)
                : new PgBoltDataSource(PgBoltDataSourceFactory.Create(options.ConnectionString!, options.UsePreparedStatements), owned: true);
        });
        services.TryAddSingleton<ICompletionSignal>(_ => new InProcessCompletionSignal());
        services.TryAddSingleton<ICancelSignal>(_ => new InProcessCancelSignal());
        services.AddSingleton(sp =>
        {
            var options = sp.GetRequiredService<PgBoltOptions>();
            var metrics = sp.GetRequiredService<PgBoltClientMetrics>();
            return new PgBoltStore(sp.GetRequiredService<PgBoltDataSource>().Value, options.Schema, options.UsePreparedStatements)
            {
                Completions = sp.GetRequiredService<ICompletionSignal>(),
                OnRetry = metrics.StorageRetry,
                CommandTimeout = options.CommandTimeout,
                HotPathLockTimeout = options.HotPathLockTimeout,
                StatementTimeout = options.StatementTimeout,
                IdleInTransactionTimeout = options.IdleInTransactionTimeout,
                ArgsRedactor = sp.GetService<IJobArgsRedactor>(),
            };
        });
        services.AddSingleton(sp =>
        {
            var options = sp.GetRequiredService<PgBoltOptions>();
            return new MigrationRunner(sp.GetRequiredService<PgBoltDataSource>().Value, options.Schema, options.PartitionLockTimeout);
        });
        services.AddSingleton(sp =>
        {
            var options = sp.GetRequiredService<PgBoltOptions>();
            return new PartitionManager(sp.GetRequiredService<PgBoltDataSource>().Value, options.Schema,
                options.JobsFillFactor, options.PartitionLockTimeout);
        });
        services.AddSingleton(sp => new RetentionRunner(sp.GetRequiredService<PgBoltDataSource>().Value,
            sp.GetRequiredService<PgBoltOptions>(), RetentionTuning.Default));
        services.AddSingleton<IPgBoltMaintenance>(sp => new PgBoltMaintenance(sp.GetRequiredService<PgBoltOptions>(),
            sp.GetRequiredService<MigrationRunner>(), sp.GetRequiredService<PartitionManager>(), sp.GetRequiredService<PgBoltStore>(),
            sp.GetRequiredService<RetentionRunner>()));
        services.TryAddSingleton<IWakeupSignal>(_ => new InProcessWakeupSignal());
        services.TryAddSingleton<IPgBoltWakeupNotifier>(sp => new WakeupNotifierAdapter(
            sp.GetRequiredService<IWakeupSignal>(), sp.GetService<ICompletionSignal>()));
        services.AddSingleton(sp => new JobTypesCache(sp.GetRequiredService<PgBoltStore>(),
            sp.GetRequiredService<PgBoltOptions>().JobTypesCacheTtl, sp.GetRequiredService<TimeProvider>()));
        services.AddSingleton<IJobClient>(sp => new PgBoltJobClient(sp.GetRequiredService<PgBoltStore>(),
            sp.GetRequiredService<JobTypesCache>(), sp.GetRequiredService<IWakeupSignal>(), sp.GetRequiredService<PgBoltInstrumentation>(),
            sp.GetRequiredService<PgBoltClientMetrics>(), sp.GetRequiredService<PgBoltOptions>(),
            sp.GetServices<IEnqueueFilter>().ToArray(), sp.GetService<ICancelSignal>(),
            sp.GetService<IJobPayloadProtector>(), sp.GetService<IJobArgsRedactor>(),
            sp.GetService<IDbTransactionUnwrapper>()));
        services.AddSingleton<IRecurringJobManager>(sp => new RecurringJobManager(sp.GetRequiredService<PgBoltStore>(),
            sp.GetRequiredService<JobTypesCache>(), sp.GetRequiredService<IWakeupSignal>(), sp.GetRequiredService<PgBoltInstrumentation>(),
            sp.GetRequiredService<PgBoltClientMetrics>(), sp.GetRequiredService<TimeProvider>()));
        services.AddSingleton<IQueueSettingsManager>(sp => new QueueSettingsManager(sp.GetRequiredService<PgBoltStore>(),
            new QueueSettingsReadCache(sp.GetRequiredService<PgBoltOptions>().QueueSettingsCacheDuration, sp.GetRequiredService<TimeProvider>()), sp));
        services.AddSingleton(sp => new RecurringDeclarations(sp.GetRequiredService<PgBoltOptions>(), sp.GetService<IHostEnvironment>()));
        services.AddSingleton(sp => new PgBoltInitializer(sp.GetRequiredService<PgBoltOptions>(), sp.GetRequiredService<PgBoltDataSource>().Value,
            sp.GetRequiredService<MigrationRunner>(), sp.GetRequiredService<PartitionManager>(),
            sp.GetRequiredService<PgBoltStore>(), sp.GetRequiredService<RecurringDeclarations>(),
            sp.GetService<ILogger<PgBoltInitializer>>() ?? NullLogger<PgBoltInitializer>.Instance));
        services.TryAddSingleton(sp => new PgBoltDatabaseHealthCheck(sp.GetRequiredService<PgBoltInitializer>(),
            sp.GetRequiredService<PgBoltDataSource>().Value));
        services.AddHostedService(sp => sp.GetRequiredService<PgBoltInitializer>());
    }

    private static void RegisterKeyedCoreServices(IServiceCollection services, string key)
    {
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton(sp => new PgBoltInstrumentation(sp.GetService<IMeterFactory>(), sp.GetRequiredService<TimeProvider>(),
            sp.GetService<ILoggerFactory>()));
        services.TryAddSingleton(sp => new PgBoltClientMetrics(sp.GetRequiredService<PgBoltInstrumentation>()));

        services.AddKeyedSingleton(key, (sp, k) =>
        {
            var options = sp.GetRequiredKeyedService<PgBoltOptions>(k);
            return options.DataSource is { } ds
                ? new PgBoltDataSource(ds, owned: false)
                : new PgBoltDataSource(PgBoltDataSourceFactory.Create(options.ConnectionString!, options.UsePreparedStatements), owned: true);
        });
        services.AddKeyedSingleton<ICompletionSignal>(key, (_, _) => new InProcessCompletionSignal());
        services.AddKeyedSingleton<ICancelSignal>(key, (_, _) => new InProcessCancelSignal());
        services.AddKeyedSingleton(key, (sp, k) =>
        {
            var options = sp.GetRequiredKeyedService<PgBoltOptions>(k);
            var metrics = sp.GetRequiredService<PgBoltClientMetrics>();
            return new PgBoltStore(sp.GetRequiredKeyedService<PgBoltDataSource>(k).Value, options.Schema, options.UsePreparedStatements)
            {
                Completions = sp.GetRequiredKeyedService<ICompletionSignal>(k),
                OnRetry = metrics.StorageRetry,
                CommandTimeout = options.CommandTimeout,
                HotPathLockTimeout = options.HotPathLockTimeout,
                StatementTimeout = options.StatementTimeout,
                IdleInTransactionTimeout = options.IdleInTransactionTimeout,
                ArgsRedactor = sp.GetKeyedService<IJobArgsRedactor>(k),
            };
        });
        services.AddKeyedSingleton(key, (sp, k) =>
        {
            var options = sp.GetRequiredKeyedService<PgBoltOptions>(k);
            return new MigrationRunner(sp.GetRequiredKeyedService<PgBoltDataSource>(k).Value, options.Schema, options.PartitionLockTimeout);
        });
        services.AddKeyedSingleton(key, (sp, k) =>
        {
            var options = sp.GetRequiredKeyedService<PgBoltOptions>(k);
            return new PartitionManager(sp.GetRequiredKeyedService<PgBoltDataSource>(k).Value, options.Schema,
                options.JobsFillFactor, options.PartitionLockTimeout);
        });
        services.AddKeyedSingleton(key, (sp, k) => new RetentionRunner(sp.GetRequiredKeyedService<PgBoltDataSource>(k).Value,
            sp.GetRequiredKeyedService<PgBoltOptions>(k), RetentionTuning.Default));
        services.AddKeyedSingleton<IPgBoltMaintenance>(key, (sp, k) => new PgBoltMaintenance(
            sp.GetRequiredKeyedService<PgBoltOptions>(k),
            sp.GetRequiredKeyedService<MigrationRunner>(k),
            sp.GetRequiredKeyedService<PartitionManager>(k),
            sp.GetRequiredKeyedService<PgBoltStore>(k),
            sp.GetRequiredKeyedService<RetentionRunner>(k)));
        services.AddKeyedSingleton<IWakeupSignal>(key, (_, _) => new InProcessWakeupSignal());
        services.AddKeyedSingleton<IPgBoltWakeupNotifier>(key, (sp, k) => new WakeupNotifierAdapter(
            sp.GetRequiredKeyedService<IWakeupSignal>(k),
            sp.GetRequiredKeyedService<ICompletionSignal>(k)));
        services.AddKeyedSingleton(key, (sp, k) => new JobTypesCache(
            sp.GetRequiredKeyedService<PgBoltStore>(k),
            sp.GetRequiredKeyedService<PgBoltOptions>(k).JobTypesCacheTtl,
            sp.GetRequiredService<TimeProvider>()));
        services.AddKeyedSingleton<IJobClient>(key, (sp, k) => new PgBoltJobClient(
            sp.GetRequiredKeyedService<PgBoltStore>(k),
            sp.GetRequiredKeyedService<JobTypesCache>(k),
            sp.GetRequiredKeyedService<IWakeupSignal>(k),
            sp.GetRequiredService<PgBoltInstrumentation>(),
            sp.GetRequiredService<PgBoltClientMetrics>(),
            sp.GetRequiredKeyedService<PgBoltOptions>(k),
            sp.GetKeyedServices<IEnqueueFilter>(k).ToArray(),
            sp.GetRequiredKeyedService<ICancelSignal>(k),
            sp.GetKeyedService<IJobPayloadProtector>(k),
            sp.GetKeyedService<IJobArgsRedactor>(k),
            sp.GetKeyedService<IDbTransactionUnwrapper>(k)));
        services.AddKeyedSingleton<IRecurringJobManager>(key, (sp, k) => new RecurringJobManager(
            sp.GetRequiredKeyedService<PgBoltStore>(k),
            sp.GetRequiredKeyedService<JobTypesCache>(k),
            sp.GetRequiredKeyedService<IWakeupSignal>(k),
            sp.GetRequiredService<PgBoltInstrumentation>(),
            sp.GetRequiredService<PgBoltClientMetrics>(),
            sp.GetRequiredService<TimeProvider>()));
        services.AddKeyedSingleton<IQueueSettingsManager>(key, (sp, k) => new QueueSettingsManager(
            sp.GetRequiredKeyedService<PgBoltStore>(k),
            new QueueSettingsReadCache(sp.GetRequiredKeyedService<PgBoltOptions>(k).QueueSettingsCacheDuration, sp.GetRequiredService<TimeProvider>()),
            sp,
            (string)k!));
        services.AddKeyedSingleton(key, (sp, k) => new RecurringDeclarations(
            sp.GetRequiredKeyedService<PgBoltOptions>(k),
            sp.GetService<IHostEnvironment>()));
        services.AddKeyedSingleton(key, (sp, k) => new PgBoltInitializer(
            sp.GetRequiredKeyedService<PgBoltOptions>(k),
            sp.GetRequiredKeyedService<PgBoltDataSource>(k).Value,
            sp.GetRequiredKeyedService<MigrationRunner>(k),
            sp.GetRequiredKeyedService<PartitionManager>(k),
            sp.GetRequiredKeyedService<PgBoltStore>(k),
            sp.GetRequiredKeyedService<RecurringDeclarations>(k),
            sp.GetService<ILogger<PgBoltInitializer>>() ?? NullLogger<PgBoltInitializer>.Instance));
        services.AddKeyedSingleton(key, (sp, k) => new PgBoltDatabaseHealthCheck(
            sp.GetRequiredKeyedService<PgBoltInitializer>(k),
            sp.GetRequiredKeyedService<PgBoltDataSource>(k).Value));
        services.AddSingleton<IHostedService>(sp => sp.GetRequiredKeyedService<PgBoltInitializer>(key));
    }

    private static void BindFromConfiguration(IConfiguration section, PgBoltOptions options)
    {
        if (section["ConnectionString"] is { } cs) options.ConnectionString = cs;
        if (section["Schema"] is { } schema) options.Schema = schema;
        if (section["RecurringOwner"] is { } owner) options.RecurringOwner = owner;
        if (TryBool(section, "AutoMigrate", out var autoMigrate)) options.AutoMigrate = autoMigrate;
        if (TryBool(section, "EnsurePartitionsOnStartup", out var ensureParts)) options.EnsurePartitionsOnStartup = ensureParts;
        if (TryBool(section, "UsePreparedStatements", out var prepared)) options.UsePreparedStatements = prepared;
        if (TryInt(section, "JobsFillFactor", out var fillFactor)) options.JobsFillFactor = fillFactor;
        if (TryInt(section, "PartitionDaysAhead", out var daysAhead)) options.PartitionDaysAhead = daysAhead;
        if (TryInt(section, "RetentionCompactionMaxLiveJobs", out var maxLive)) options.RetentionCompactionMaxLiveJobs = maxLive;
        if (TryInt(section, "StartupRetryAttempts", out var retryAttempts)) options.StartupRetryAttempts = retryAttempts;
        if (TryInt(section, "MaxArgsBytes", out var maxArgs)) options.MaxArgsBytes = maxArgs;
        if (TryInt(section, "MaxBatchSize", out var maxBatch)) options.MaxBatchSize = maxBatch;
        if (TryInt(section, "MaxWorkflowNodes", out var maxNodes)) options.MaxWorkflowNodes = maxNodes;
        if (TryInt(section, "MaxWorkflowDepth", out var maxDepth)) options.MaxWorkflowDepth = maxDepth;
        if (TryTimeSpan(section, "PartitionLockTimeout", out var partTimeout)) options.PartitionLockTimeout = partTimeout;
        if (TryTimeSpan(section, "JobsRetention", out var jobsRet)) options.JobsRetention = jobsRet;
        if (TryTimeSpan(section, "EventsRetention", out var eventsRet)) options.EventsRetention = eventsRet;
        if (TryTimeSpan(section, "FailedJobsRetention", out var failedRet)) options.FailedJobsRetention = failedRet;
        if (TryTimeSpan(section, "RetentionLockTimeout", out var retLock)) options.RetentionLockTimeout = retLock;
        if (TryTimeSpan(section, "JobTypesCacheTtl", out var cacheTtl)) options.JobTypesCacheTtl = cacheTtl;
        if (TryTimeSpan(section, "QueueSettingsCacheDuration", out var qsCache)) options.QueueSettingsCacheDuration = qsCache;
        if (TryTimeSpan(section, "StartupRetryBaseDelay", out var baseDelay)) options.StartupRetryBaseDelay = baseDelay;
        if (TryTimeSpan(section, "StartupRetryMaxDelay", out var maxDelay)) options.StartupRetryMaxDelay = maxDelay;
        if (TryTimeSpan(section, "CommandTimeout", out var cmdTimeout)) options.CommandTimeout = cmdTimeout;
        if (TryTimeSpan(section, "HotPathLockTimeout", out var hpTimeout)) options.HotPathLockTimeout = hpTimeout;
        if (TryTimeSpan(section, "StatementTimeout", out var stmtTimeout)) options.StatementTimeout = stmtTimeout;
        if (TryTimeSpan(section, "IdleInTransactionTimeout", out var idleTimeout)) options.IdleInTransactionTimeout = idleTimeout;
        if (TryInt(section, "MaxHeadersBytes", out var maxHeaders)) options.MaxHeadersBytes = maxHeaders;
        if (TryTimeSpan(section, "SweeperRetryDelay", out var sweepDelay)) options.SweeperRetryDelay = sweepDelay;
    }

    private static bool TryBool(IConfiguration section, string key, out bool value)
    {
        value = false;
        var raw = section[key];
        return raw is not null && bool.TryParse(raw, out value);
    }

    private static bool TryInt(IConfiguration section, string key, out int value)
    {
        value = 0;
        var raw = section[key];
        return raw is not null && int.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out value);
    }

    private static bool TryTimeSpan(IConfiguration section, string key, out TimeSpan value)
    {
        value = TimeSpan.Zero;
        var raw = section[key];
        return raw is not null && TimeSpan.TryParse(raw, CultureInfo.InvariantCulture, out value);
    }
}
