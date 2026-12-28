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

public static class PgBoltServiceCollectionExtensions
{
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
            register(services);

        services.AddSingleton(options);
        services.AddSingleton(registry);
        RegisterCoreServices(services);
        return services;
    }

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

    private static void EnsureNotRegistered(IServiceCollection services)
    {
        if (services.Any(d => d.ServiceType == typeof(PgBoltOptions)))
            throw new InvalidOperationException("AddPgBolt has already been called for this service collection.");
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
        services.TryAddSingleton<IPgBoltWakeupNotifier>(sp => new WakeupNotifierAdapter(sp.GetRequiredService<IWakeupSignal>()));
        services.AddSingleton(sp => new JobTypesCache(sp.GetRequiredService<PgBoltStore>(),
            sp.GetRequiredService<PgBoltOptions>().JobTypesCacheTtl, sp.GetRequiredService<TimeProvider>()));
        services.AddSingleton<IJobClient>(sp => new PgBoltJobClient(sp.GetRequiredService<PgBoltStore>(),
            sp.GetRequiredService<JobTypesCache>(), sp.GetRequiredService<IWakeupSignal>(), sp.GetRequiredService<PgBoltInstrumentation>(),
            sp.GetRequiredService<PgBoltClientMetrics>(), sp.GetRequiredService<PgBoltOptions>(),
            sp.GetServices<IEnqueueFilter>().ToArray(), sp.GetService<ICancelSignal>()));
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
