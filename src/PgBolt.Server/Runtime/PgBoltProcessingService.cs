using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using PgBolt.Postgres;
using PgBolt.Postgres.Client;
using PgBolt.Postgres.Diagnostics;
using PgBolt.Postgres.Hosting;
using PgBolt.Postgres.Jobs;
using PgBolt.Postgres.Recurring;
using PgBolt.Postgres.Storage;

namespace PgBolt.Server.Runtime;

/// <summary>
/// The process's single hosted service starts virtual servers and maintenance, then stops all servers concurrently
/// regardless of the host's hosted-service shutdown order.
/// </summary>
internal sealed partial class PgBoltProcessingService : IHostedService
{
    /// <summary>
    /// Allowance above server ShutdownTimeout + AckFlushInterval when validating HostOptions.ShutdownTimeout. Includes
    /// the final outcome counter flush.
    /// </summary>
    private static readonly TimeSpan ShutdownReserve = TimeSpan.FromSeconds(2);

    private readonly IServiceProvider _services;
    private readonly Func<CancellationToken, Task> _waitReady;
    private readonly ILoggerFactory _loggers;
    private readonly ILogger _logger;
    private readonly List<PgBoltServer> _servers = [];
    private volatile PgBoltServer[] _serversSnapshot = [];
    private volatile bool _isRunning;
    private volatile Exception? _startFailure;
    private MonoClock? _clock;
    private long _startedAt;
    private int _hasStartedAt;
    private readonly OutcomeStats _stats; // shared process-wide outcome counters

    public PgBoltProcessingService(IServiceProvider services)
        : this(services, ct => services.GetRequiredService<PgBoltInitializer>().Ready.WaitAsync(ct))
    {
    }

    /// <summary>
    /// For tests, replaces the wait for PgBoltInitializer.Ready, whose TaskCompletionSource cannot be completed
    /// externally.
    /// </summary>
    internal PgBoltProcessingService(IServiceProvider services, Func<CancellationToken, Task> waitReady)
    {
        _services = services;
        _waitReady = waitReady;
        _loggers = services.GetService<ILoggerFactory>() ?? NullLoggerFactory.Instance;
        _logger = _loggers.CreateLogger("PgBolt.Processing");
        _stats = new OutcomeStats(services.GetRequiredService<TimeProvider>());
    }

    internal IReadOnlyList<PgBoltServer> Servers => _serversSnapshot;

    internal bool IsRunning => _isRunning;

    internal Exception? StartFailure => _startFailure;

    internal bool IsInStartupGrace(TimeSpan grace)
    {
        if (Volatile.Read(ref _hasStartedAt) == 0 || _clock is null)
        {
            return false;
        }
        return _clock.Elapsed(Volatile.Read(ref _startedAt)) < grace;
    }

    /// <summary>For tests, null means there are no servers and outcome counter flushing never started.</summary>
    internal OutcomeStatsFlusher? Flusher { get; private set; }

    /// <summary>For tests, null means maintenance never started.</summary>
    internal ProcessingMaintenance? Maintenance { get; private set; }

    /// <summary>For tests, null means there are no servers and queue settings were not synchronized.</summary>
    internal QueueSettingsCache? QueueSettings { get; private set; }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        try
        {
            await _waitReady(cancellationToken);

            var store = _services.GetRequiredService<IServerStore>();
            var registry = _services.GetRequiredService<JobRegistry>();
            var wakeup = _services.GetRequiredService<IWakeupSignal>();
            var clock = _services.GetRequiredService<MonoClock>();
            _clock = clock;
            var scopes = _services.GetRequiredService<IServiceScopeFactory>();

            var core = _services.GetRequiredService<PgBoltOptions>();
            var publishedBy = $"{Environment.MachineName}/{Environment.ProcessId}";
            var mismatches = await RetryStartupAsync(core, clock,
                ct => store.PublishJobTypesAsync(registry.ToJobTypeRecords(), publishedBy, ct), cancellationToken);
            if (mismatches.Count > 0)
                Log.JobTypeSchemaMismatch(_logger, string.Join(", ", mismatches));

            var definitions = _services.GetServices<ServerDefinition>().ToList();
            PgBoltMetrics? metrics = null;
            if (definitions.Count > 0)
            {
                // Load settings before creating servers so limits and weights are active from the first dequeue.
                var defaults = QueueDefaults.Collect(definitions);
                var conflicts = await RetryStartupAsync(core, clock,
                    ct => store.SyncQueueDefaultsAsync(defaults, publishedBy, ct), cancellationToken);
                WarnAboutOverwrittenDefaults(defaults, conflicts);
                var settings = _services.GetRequiredService<QueueSettingsCache>();
                await RetryStartupAsync(core, clock, async ct =>
                {
                    await settings.LoadAsync(ct);
                    return 0;
                }, cancellationToken);
                QueueSettings = settings;

                var globalFilters = _services.GetServices<GlobalJobFilter>().Select(f => f.FilterType).ToArray();
                metrics = _services.GetRequiredService<PgBoltMetrics>();
                var cancelSignal = _services.GetService<ICancelSignal>();
                var redactors = _services.GetServices<IJobArgsRedactor>().ToArray();
                IJobArgsRedactor? redactor = redactors.Length switch
                {
                    0 => null,
                    1 => redactors[0],
                    _ => new CompositeJobArgsRedactor(redactors),
                };
                foreach (var definition in definitions)
                    _servers.Add(new PgBoltServer(definition, store, registry, scopes, globalFilters, wakeup, clock, _loggers, _stats, settings,
                        metrics, cancelSignal, redactor));
                _serversSnapshot = [.. _servers];
            }

            // Register all servers before starting any so a registration failure leaves no running servers.
            foreach (var server in _servers)
                await RetryStartupAsync(core, clock, async ct =>
                {
                    await server.RegisterAsync(ct);
                    return 0;
                }, cancellationToken);

            var processing = _services.GetRequiredService<PgBoltProcessingOptions>();
            WarnIfHostShutdownTooShort();
            WarnIfMaintenanceMisconfigured(processing, core);

            try
            {
                QueueSettings?.Start(); // before servers so dequeues read the live snapshot immediately
                if (metrics is not null)
                {
                    // The stats loop publishes cluster snapshots on every pod with servers, even without maintenance/scheduler.
                    Maintenance = new ProcessingMaintenance(store, wakeup, processing, _services.GetRequiredService<IPgBoltMaintenance>(),
                        core, clock, _logger, metrics, _services.GetRequiredService<ClusterQueueStats>(),
                        _services.GetRequiredService<ClusterTableStats>(),
                        _services.GetService<RecurringDeclarations>(), _services.GetService<ICompletionSignal>());
                    Maintenance.Start();
                    Flusher = new OutcomeStatsFlusher(store, _stats, processing.StatsFlushInterval, clock, _logger, metrics);
                    Flusher.Start();
                }
                foreach (var server in _servers)
                    server.Start();
                _startFailure = null;
                Volatile.Write(ref _startedAt, clock.Now);
                Volatile.Write(ref _hasStartedAt, 1);
                _isRunning = true;
            }
            catch (Exception e)
            {
                _startFailure = e;
                _isRunning = false;
                // The host does not call StopAsync after StartAsync fails: clean up what was started.
                Log.ProcessingStartFailed(_logger, e);
                await StopAsync(CancellationToken.None);
                throw;
            }
        }
        catch (Exception e)
        {
            _startFailure = e;
            _isRunning = false;
            throw;
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        _isRunning = false;
        Volatile.Write(ref _hasStartedAt, 0);
        var maintenance = Maintenance?.StopAsync() ?? Task.CompletedTask;
        foreach (var server in _servers)
        {
            if (server.Options.DrainBeforeCancel > TimeSpan.Zero)
            {
                server.BeginDrain();
            }
            else
            {
                server.BeginStop();
            }
        }

        await Task.WhenAll(_servers.Select(s => s.WaitExecutionsAsync(cancellationToken)));
        if (cancellationToken.IsCancellationRequested)
            Log.HostStopTimeoutServers(_logger);
        // Even on a cancelled token, stop sinks, LeaseKeeper and watchdogs; only RemoveServerAsync is skipped.
        await Task.WhenAll(_servers.Select(s => s.FlushAndStopAsync(cancellationToken)));
        if (QueueSettings is not null)
            await QueueSettings.StopAsync(); // after servers: in-flight dequeues still read the snapshot
        if (Flusher is not null)
            await Flusher.StopAsync(cancellationToken); // after sinks have recorded final outcomes
        try
        {
            await maintenance.WaitAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            Log.HostStopTimeoutMaintenance(_logger);
        }
    }

    private static bool IsTransientStartupError(Exception error) => error switch
    {
        TimeoutException => true,
        PostgresException pg => pg.IsTransient || pg.SqlState is "57P03" or "53300" || pg.SqlState.StartsWith("08", StringComparison.Ordinal),
        NpgsqlException npg => npg.IsTransient,
        _ => false,
    };

    private sealed class CompositeJobArgsRedactor(IJobArgsRedactor[] redactors) : IJobArgsRedactor
    {
        public string RedactArgs(string jobType, string argsJson)
        {
            var current = argsJson;
            try
            {
                for (var i = 0; i < redactors.Length; i++)
                {
                    current = redactors[i].RedactArgs(jobType, current) ?? string.Empty;
                }
                return current;
            }
            catch
            {
                return "[REDACTED]";
            }
        }

        public string RedactException(string jobType, string messageOrStackTrace)
        {
            var current = messageOrStackTrace;
            try
            {
                for (var i = 0; i < redactors.Length; i++)
                {
                    current = redactors[i].RedactException(jobType, current) ?? string.Empty;
                }
                return current;
            }
            catch
            {
                return "[REDACTED]";
            }
        }
    }

    private static async Task<T> RetryStartupAsync<T>(PgBoltOptions core, MonoClock clock, Func<CancellationToken, Task<T>> action,
        CancellationToken cancellationToken)
    {
        var maxAttempts = 1 + Math.Max(0, core.StartupRetryAttempts);
        var baseDelay = core.StartupRetryBaseDelay;
        var maxDelay = core.StartupRetryMaxDelay;

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await action(cancellationToken);
            }
            catch (Exception e) when (attempt < maxAttempts && !cancellationToken.IsCancellationRequested && IsTransientStartupError(e))
            {
                var expMs = Math.Min(maxDelay.TotalMilliseconds, baseDelay.TotalMilliseconds * Math.Pow(2, attempt - 1));
                var jitterMs = Random.Shared.NextDouble() * (expMs * 0.25);
                var delay = TimeSpan.FromMilliseconds(Math.Min(maxDelay.TotalMilliseconds, expMs + jitterMs));
                await Task.Delay(delay, clock.Time, cancellationToken);
            }
        }
    }

    /// <summary>
    /// Another process recently published different values for the same queues during a mixed-version rolling deployment.
    /// The last write wins, so only the log shows the discrepancy.
    /// </summary>
    private void WarnAboutOverwrittenDefaults(IReadOnlyList<QueueDefault> defaults, IReadOnlyList<QueueDefaultConflict> conflicts)
    {
        foreach (var conflict in conflicts)
        {
            var current = defaults.Single(d => d.Queue == conflict.Queue);
            List<string> changes = [];
            if (conflict.PreviousMaxConcurrency != current.MaxConcurrency)
                changes.Add($"{nameof(QueueOptions.ClusterMaxConcurrency)} {QueueDefaults.Show(conflict.PreviousMaxConcurrency)} -> {QueueDefaults.Show(current.MaxConcurrency)}");
            if (conflict.PreviousWeight != current.Weight)
                changes.Add($"{nameof(QueueOptions.Weight)} {QueueDefaults.Show(conflict.PreviousWeight)} -> {QueueDefaults.Show(current.Weight)}");
            Log.QueueDefaultsConflict(_logger, conflict.Queue, conflict.PreviousPublishedBy, string.Join(", ", changes));
        }
    }

    /// <summary>Uses the maximum timeout because servers stop in parallel.</summary>
    private void WarnIfHostShutdownTooShort()
    {
        if (_servers.Count == 0 || _services.GetService<IOptions<HostOptions>>() is not { } host)
            return;
        var required = _servers.Max(s => s.Options.ShutdownTimeout + s.Options.AckFlushInterval) + ShutdownReserve;
        if (required > host.Value.ShutdownTimeout)
            Log.HostShutdownTimeoutTooShort(_logger, host.Value.ShutdownTimeout, required);
    }

    /// <summary>Configuration that prevents maintenance from meeting its guarantees.</summary>
    private void WarnIfMaintenanceMisconfigured(PgBoltProcessingOptions processing, PgBoltOptions core)
    {
        if (!processing.RunMaintenance || _servers.Count == 0)
            return;
        if (TimeSpan.FromDays(core.PartitionDaysAhead) < 2 * processing.PartitionsInterval)
            Log.PartitionDaysAheadTooShort(_logger, core.PartitionDaysAhead, processing.PartitionsInterval);
        var heartbeat = _servers.Max(s => s.Options.HeartbeatInterval);
        if (processing.DeadServerTimeout < 3 * heartbeat)
            Log.DeadServerTimeoutTooShort(_logger, processing.DeadServerTimeout, heartbeat);
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 1000, EventName = nameof(JobTypeSchemaMismatch), Level = LogLevel.Warning,
            Message = "PgBolt: job types {JobTypes} were published by another process with a different argument schema.")]
        internal static partial void JobTypeSchemaMismatch(ILogger logger, string jobTypes);

        [LoggerMessage(EventId = 1001, EventName = nameof(ProcessingStartFailed), Level = LogLevel.Critical,
            Message = "PgBolt: starting processing failed; stopping what was started.")]
        internal static partial void ProcessingStartFailed(ILogger logger, Exception e);

        [LoggerMessage(EventId = 1002, EventName = nameof(HostStopTimeoutServers), Level = LogLevel.Warning,
            Message = "PgBolt: host stop timeout reached; pending outcomes are dropped and servers rows are left, leases will expire.")]
        internal static partial void HostStopTimeoutServers(ILogger logger);

        [LoggerMessage(EventId = 1003, EventName = nameof(HostStopTimeoutMaintenance), Level = LogLevel.Warning,
            Message = "PgBolt: host stop timeout reached while stopping maintenance loops.")]
        internal static partial void HostStopTimeoutMaintenance(ILogger logger);

        [LoggerMessage(EventId = 1004, EventName = nameof(QueueDefaultsConflict), Level = LogLevel.Warning,
            Message = "PgBolt: queue '{Queue}' defaults were recently published by {PublishedBy} with other values; overwritten: {Changes}.")]
        internal static partial void QueueDefaultsConflict(ILogger logger, string queue, string publishedBy, string changes);

        [LoggerMessage(EventId = 1005, EventName = nameof(HostShutdownTimeoutTooShort), Level = LogLevel.Warning,
            Message = "PgBolt: HostOptions.ShutdownTimeout {HostTimeout} is shorter than {Required} (max server ShutdownTimeout + AckFlushInterval + 2 s); executions may be abandoned and their attempts counted.")]
        internal static partial void HostShutdownTimeoutTooShort(ILogger logger, TimeSpan hostTimeout, TimeSpan required);

        [LoggerMessage(EventId = 1006, EventName = nameof(PartitionDaysAheadTooShort), Level = LogLevel.Warning,
            Message = "PgBolt: PartitionDaysAhead ({DaysAhead} days) is shorter than 2 × PartitionsInterval ({Interval}); a single failed iteration may leave no partition for the next day.")]
        internal static partial void PartitionDaysAheadTooShort(ILogger logger, int daysAhead, TimeSpan interval);

        [LoggerMessage(EventId = 1007, EventName = nameof(DeadServerTimeoutTooShort), Level = LogLevel.Warning,
            Message = "PgBolt: DeadServerTimeout ({Timeout}) is shorter than 3 × HeartbeatInterval ({Heartbeat}); rows of live servers will be removed on short heartbeat hiccups and restored by the next heartbeat.")]
        internal static partial void DeadServerTimeoutTooShort(ILogger logger, TimeSpan timeout, TimeSpan heartbeat);
    }
}
