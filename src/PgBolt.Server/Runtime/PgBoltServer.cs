using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using PgBolt.Postgres.Client;
using PgBolt.Postgres.Jobs;

namespace PgBolt.Server.Runtime;

/// <summary>
/// A virtual server with slots, dispatcher, runner, sink and lease keeper. Its lifecycle is managed outside the hosted
/// service abstraction.
/// </summary>
internal sealed partial class PgBoltServer
{
    private readonly IServerStore _store;
    private readonly JobRegistry _registry;
    private readonly MonoClock _clock;
    private readonly ILogger _logger;
    private readonly ServerRegistration _registration;
    private readonly ExecutionTable _table = new();
    private readonly SlotAllocator _slots;
    private readonly LeaseKeeper _keeper;
    private readonly CompletionSink _sink;
    private readonly JobRunner _runner;
    private readonly Dispatcher _dispatcher;
    private readonly PgBoltMetrics _metrics;
    private readonly QueueSettingsCache _settings;
    private readonly ConcurrentDictionary<Execution, byte> _running = new();
    private readonly TaskCompletionSource _drained = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private ITimer? _watchdog;
    private int _stopping;
    private int _draining;
    private int _dispatcherDone;
    private int _inFlight = 1; // sentinel for Dispatcher; decremented once WaitDispatcherAsync finishes
    private int _stopInitiated;
    private long _stopStartedAt;
    private readonly Action<Execution, Exception> _onCancelCallbackFailed;
    private IDisposable? _metricsRegistration;
    private IDisposable? _settingsSubscription;

    public PgBoltServer(ServerDefinition definition, IServerStore store, JobRegistry registry, IServiceScopeFactory scopes,
        IReadOnlyList<Type> globalFilters, IWakeupSignal wakeup, MonoClock clock, ILoggerFactory loggers, OutcomeStats stats, QueueSettingsCache settings,
        PgBoltMetrics metrics, ICancelSignal? cancelSignal = null, IJobArgsRedactor? redactor = null,
        IReadOnlyList<IJobFailureHandler>? failureHandlers = null)
    {
        Id = Guid.CreateVersion7();
        Name = definition.Name;
        Options = definition.Options;
        _store = store;
        _registry = registry;
        _clock = clock;
        _logger = loggers.CreateLogger("PgBolt.Server");
        _metrics = metrics;
        _settings = settings;
        _registration = new ServerRegistration(Id, Name, Environment.MachineName, [.. Options.Queues.Select(q => q.Name)], Options.Capacity);

        _slots = new SlotAllocator(Options.Workers, Options.Queues, () => settings.Current.Weights);
        Dispatcher? dispatcher = null; // onRecovered and onLeaseFreed wake dispatcher; keeper and sink start after creation
        _keeper = new LeaseKeeper(_registration, store, _table, Options, clock, _logger, () => dispatcher?.Wake(), metrics, cancelSignal);
        _sink = new CompletionSink(Id, store, _table, Options, clock, _logger, stats, metrics,
            q => dispatcher?.OnLeaseFreed(q), q => dispatcher?.WaitingForLease(q) == true, failureHandlers, redactor);
        var filters = new FilterPipeline([.. globalFilters, .. Options.FilterTypes]);
        _runner = new JobRunner(registry, scopes, filters, new RetryDecider(Options.RetryPolicy, _logger), Options, clock, loggers,
            metrics, Name, redactor);
        _dispatcher = dispatcher = new Dispatcher(Options, _slots, new DequeueFetchStrategy(store, Id, Options.LeaseDuration, () => settings.Current), _keeper, _sink,
            wakeup, clock, _logger, StartExecution, metrics);
        _onCancelCallbackFailed = (_, e) => Log.CancellationCallbackFailed(_logger, e, Name);
    }

    public Guid Id { get; }
    public string Name { get; }
    public PgBoltServerOptions Options { get; }

    /// <summary>
    /// For tests, executions with a recorded cancellation time. These drive warnings about canceled executions that have
    /// not finished.
    /// </summary>
    internal int CancelledExecutions
    {
        get
        {
            var count = 0;
            foreach (var (execution, _) in _running)
            {
                if (execution.CancelledAt != 0)
                {
                    count++;
                }
            }
            return count;
        }
    }

    internal bool HeartbeatLost => _keeper.HeartbeatLost;

    internal bool IsDispatcherFaulted => _dispatcher.Completion.IsFaulted;

    internal int PendingOutcomes => _sink.PendingCount;

    internal int IgnoredCancellationsCount
    {
        get
        {
            var count = 0;
            foreach (var (execution, _) in _running)
            {
                var cancelledAt = execution.CancelledAt;
                if (cancelledAt != 0 && _clock.Elapsed(cancelledAt) >= Options.HeartbeatInterval)
                {
                    count++;
                }
            }
            return count;
        }
    }

    internal SlotAllocator Slots => _slots;

    /// <summary>For tests, receives the Task of each started execution so its completion outcome can be observed.</summary>
    internal Action<Task>? ExecutionStarted { get; set; }

    /// <summary>
    /// Registers the servers row and issues the NoExecutor warning. <see cref="Start"/> starts the runtime separately.
    /// </summary>
    public async Task RegisterAsync(CancellationToken ct)
    {
        await _store.RegisterServerAsync(_registration, ct);
        await WarnMissingExecutorsAsync(_registration.Queues, ct);
    }

    /// <summary>Starts the LeaseKeeper, sink, dispatcher and watchdog after all servers in the process have registered.</summary>
    public void Start()
    {
        _metricsRegistration = _metrics.RegisterServer(Name, _slots, Options.Capacity, _registration.Queues, () => _settings.Current,
            heartbeatLost: () => _keeper.HeartbeatLost,
            ignoredCancellations: () => IgnoredCancellationsCount,
            completionSinkPending: () => _sink.PendingCount);
        _settingsSubscription = _settings.OnChanged(() => _dispatcher.OnQueueSettingsChanged());
        _keeper.Start();
        _sink.Start();
        _dispatcher.Start();
        _watchdog = _clock.Time.CreateTimer(static s => ((PgBoltServer)s!).WarnIgnoredCancellations(), this,
            Options.HeartbeatInterval, Options.HeartbeatInterval);
        Log.ServerStarted(_logger, Name, Id, string.Join(", ", Options.Queues.Select(q => q.Name)), Options.Capacity);
    }

    /// <summary>
    /// Stops dequeuing new jobs while allowing running executions to finish within
    /// <see cref="PgBoltServerOptions.DrainBeforeCancel"/> before sending <see cref="CancelReason.Shutdown"/>.
    /// </summary>
    public void BeginDrain()
    {
        if (!TryStartStop())
        {
            return;
        }
        Interlocked.Exchange(ref _draining, 1);
        _dispatcher.SignalStop();
    }

    /// <summary>
    /// Prevents new dequeues and cancels running executions directly without a shared shutdown CTS. The full barrier on
    /// <c>_stopping</c> pairs with <see cref="StartExecution"/> so no execution can miss cancellation.
    /// </summary>
    public void BeginStop()
    {
        TryStartStop();
        Interlocked.Exchange(ref _draining, 0);
        Interlocked.Exchange(ref _stopping, 1);
        _dispatcher.SignalStop();
        foreach (var (execution, _) in _running)
        {
            execution.Cancel(CancelReason.Shutdown);
        }
    }

    private bool TryStartStop()
    {
        if (Interlocked.CompareExchange(ref _stopInitiated, 1, 0) != 0)
        {
            return false;
        }
        Volatile.Write(ref _stopStartedAt, _clock.Now);
        return true;
    }

    /// <summary>
    /// Waits for in-flight dequeue, optional drain window, then executions until ShutdownTimeout from BeginStop.
    /// Abandons executions that miss the deadline.
    /// </summary>
    public async Task WaitExecutionsAsync(CancellationToken ct)
    {
        try
        {
            await WaitDispatcherAsync(ct);
            if (Interlocked.Exchange(ref _dispatcherDone, 1) == 0 && Interlocked.Decrement(ref _inFlight) == 0)
            {
                _drained.TrySetResult();
            }
            if (Volatile.Read(ref _inFlight) == 0)
            {
                return;
            }
            var startedAt = Volatile.Read(ref _stopStartedAt);
            if (Volatile.Read(ref _draining) != 0 && Options.DrainBeforeCancel > TimeSpan.Zero)
            {
                var drainDeadline = _clock.Add(startedAt, Options.DrainBeforeCancel);
                try
                {
                    await _drained.Task.WaitAsync(_clock.Until(drainDeadline), _clock.Time, ct);
                    return;
                }
                catch (TimeoutException)
                {
                    // Drain window elapsed: cancel remaining jobs and wait the rest of ShutdownTimeout.
                    BeginStop();
                }
            }
            var deadline = _clock.Add(startedAt, Options.ShutdownTimeout);
            await _drained.Task.WaitAsync(_clock.Until(deadline), _clock.Time, ct);
        }
        catch (TimeoutException)
        {
            // Executions that did not stop are abandoned; any outcome submitted later is discarded by the sink.
            foreach (var (execution, _) in _running)
            {
                execution.DisposeCancelSubscription();
                if (_keeper.Unregister(execution, DropReasons.Abandoned))
                {
                    Log.JobAbandoned(_logger, Name, execution.Job.Id, Options.ShutdownTimeout);
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            if (Volatile.Read(ref _stopping) == 0)
            {
                BeginStop();
            }
            Log.ExecutionsWaitCancelled(_logger, Name);
        }
    }

    /// <summary>
    /// Flushes outcomes, releases leases and deletes the servers row. If ct is canceled, the sink interrupts sending
    /// immediately. LeaseKeeper and the watchdog still stop; only RemoveServerAsync is skipped. Always unregisters metric
    /// sources, even if shutdown throws, so a stopped server cannot continue publishing slots and cluster gauges for the
    /// lifetime of the process.
    /// </summary>
    public async Task FlushAndStopAsync(CancellationToken ct)
    {
        try
        {
            if (Volatile.Read(ref _stopping) == 0)
            {
                BeginStop();
            }
            await _sink.StopAsync(ct);
            await _keeper.StopAsync();
            _watchdog?.Dispose();
            if (ct.IsCancellationRequested)
            {
                Log.ServerStopCancelled(_logger, Name);
                return;
            }
            try
            {
                await _store.RemoveServerAsync(Id, ct);
            }
            catch (Exception e)
            {
                Log.ServerRowRemoveFailed(_logger, e, Name);
            }
            Log.ServerStopped(_logger, Name, Id);
        }
        finally
        {
            _settingsSubscription?.Dispose();
            _metricsRegistration?.Dispose();
        }
    }

    /// <summary>
    /// Handles a faulted Completion as a last resort. Dispatcher handles its own iteration errors. Logs the fault and
    /// continues shutdown.
    /// </summary>
    private async Task WaitDispatcherAsync(CancellationToken ct)
    {
        try
        {
            await _dispatcher.Completion.WaitAsync(ct);
        }
        catch (Exception e) when (e is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            Log.DispatcherFailed(_logger, e, Name);
        }
    }

    private async Task WarnMissingExecutorsAsync(string[] queues, CancellationToken ct)
    {
        try
        {
            var missing = (await _store.GetJobTypeNamesByQueuesAsync(queues, ct))
                .Where(name => !_registry.TryGet(name, out _))
                .ToArray();
            if (missing.Length > 0)
                Log.JobTypesWithoutExecutor(_logger, Name, string.Join(", ", missing));
        }
        catch (Exception e) when (!ct.IsCancellationRequested)
        {
            Log.MissingExecutorsCheckFailed(_logger, e, Name);
        }
    }

    private void StartExecution(Execution execution)
    {
        execution.AttachClock(_clock);
        execution.AttachCancelErrorCallback(_onCancelCallbackFailed);
        _running[execution] = 0;
        Interlocked.Increment(ref _inFlight);
        if (Volatile.Read(ref _stopping) != 0)
        {
            execution.Cancel(CancelReason.Shutdown);
        }

        try
        {
            if (ExecutionStarted is { } onStarted)
            {
                var run = new Task<Task>(() => RunExecutionAsync(execution));
                var task = run.Unwrap();
                onStarted(task);
                run.Start(TaskScheduler.Default); // last: startExecution only throws before starting execution
                return;
            }

            ThreadPool.UnsafeQueueUserWorkItem(new ExecutionWorkItem(this, execution), preferLocal: false);
        }
        catch
        {
            _running.TryRemove(execution, out _);
            if (Interlocked.Decrement(ref _inFlight) == 0)
            {
                _drained.TrySetResult();
            }
            throw;
        }
    }

    /// <summary>
    /// Final exception boundary so failed executions cannot break execution waits or process shutdown. On execution or
    /// outcome submission failure, removes the entry before logging. This stops lease renewal and lets the sweeper count
    /// the attempt after lease expiry. A throwing log provider cannot leave the entry Running. Returns the slot exactly
    /// once on success or failure. On success it returns the slot before submitting the outcome so the dispatcher can use
    /// it immediately.
    /// </summary>
    private async Task RunExecutionAsync(Execution execution)
    {
        try
        {
            JobOutcome outcome;
            try
            {
                var shutdownToken = Volatile.Read(ref _stopping) != 0 ? new CancellationToken(canceled: true) : CancellationToken.None;
                outcome = await _runner.RunAsync(execution, shutdownToken);
            }
            catch (Exception e)
            {
                AbandonFailed(execution, e);
                return;
            }
            finally
            {
                ReleaseSlot(execution);
            }

            if (outcome is JobOutcome.Release { Ran: false }
                && Volatile.Read(ref _stopping) == 0
                && Volatile.Read(ref _draining) == 0
                && execution.FirstReason == CancelReason.None)
            {
                _dispatcher.OnUnknownJobReleased(execution.Queue);
            }

            try
            {
                _sink.Complete(execution, outcome);
            }
            catch (Exception e)
            {
                AbandonFailed(execution, e);
            }
        }
        finally
        {
            execution.DisposeCancelSubscription();
            _running.TryRemove(execution, out _);
            if (Interlocked.Decrement(ref _inFlight) == 0)
            {
                _drained.TrySetResult();
            }
        }
    }

    /// <summary>
    /// On execution or outcome submission failure, removes the entry before logging. Unregister returns false if it is no
    /// longer Running because the sink stopped or the lease was lost. Such executions do not count as abandoned.
    /// </summary>
    private void AbandonFailed(Execution execution, Exception error)
    {
        _keeper.Unregister(execution, DropReasons.Abandoned);
        try
        {
            Log.JobFinishFailed(_logger, error, Name, execution.Job.Id);
        }
        catch
        {
            // A throwing logger provider must not break execution completion.
        }
    }

    private void ReleaseSlot(Execution execution)
    {
        try
        {
            _slots.Release(execution.Queue, execution.FromReserved);
            _dispatcher.OnSlotFreed(execution.Queue);
        }
        catch (Exception e)
        {
            try
            {
                Log.SlotReleaseFailed(_logger, e, Name, execution.Queue, execution.Job.Id);
            }
            catch
            {
                // Swallow logger failures as in AbandonFailed.
            }
        }
    }

    /// <summary>Warns once per HeartbeatInterval about canceled executions that have not finished.</summary>
    private void WarnIgnoredCancellations()
    {
        foreach (var (execution, _) in _running)
        {
            var cancelledAt = execution.CancelledAt;
            if (cancelledAt == 0)
                continue;
            var elapsed = _clock.Elapsed(cancelledAt);
            if (elapsed >= Options.HeartbeatInterval)
                Log.JobIgnoresCancellation(_logger, Name, execution.Job.Id, execution.FirstReason, elapsed);
        }
    }

    private sealed class ExecutionWorkItem(PgBoltServer server, Execution execution) : IThreadPoolWorkItem
    {
        public void Execute() => _ = server.RunExecutionAsync(execution);
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 1100, EventName = nameof(ServerStarted), Level = LogLevel.Information,
            Message = "PgBolt server {Server} ({ServerId}) started: queues {Queues}, capacity {Capacity}.")]
        internal static partial void ServerStarted(ILogger logger, string server, Guid serverId, string queues, int capacity);

        [LoggerMessage(EventId = 1101, EventName = nameof(ExecutionsWaitCancelled), Level = LogLevel.Warning,
            Message = "PgBolt server {Server}: waiting for executions was cancelled by the host.")]
        internal static partial void ExecutionsWaitCancelled(ILogger logger, string server);

        [LoggerMessage(EventId = 1102, EventName = nameof(ServerStopCancelled), Level = LogLevel.Warning,
            Message = "PgBolt server {Server}: stop was cancelled by the host; the servers row is left for cleanup.")]
        internal static partial void ServerStopCancelled(ILogger logger, string server);

        [LoggerMessage(EventId = 1103, EventName = nameof(ServerRowRemoveFailed), Level = LogLevel.Error,
            Message = "PgBolt server {Server}: failed to remove the servers row.")]
        internal static partial void ServerRowRemoveFailed(ILogger logger, Exception e, string server);

        [LoggerMessage(EventId = 1104, EventName = nameof(ServerStopped), Level = LogLevel.Information,
            Message = "PgBolt server {Server} ({ServerId}) stopped.")]
        internal static partial void ServerStopped(ILogger logger, string server, Guid serverId);

        [LoggerMessage(EventId = 1105, EventName = nameof(DispatcherFailed), Level = LogLevel.Critical,
            Message = "PgBolt server {Server}: dispatcher failed; stopping continues.")]
        internal static partial void DispatcherFailed(ILogger logger, Exception e, string server);

        [LoggerMessage(EventId = 1106, EventName = nameof(CancellationCallbackFailed), Level = LogLevel.Warning,
            Message = "PgBolt server {Server}: a cancellation callback of a job threw.")]
        internal static partial void CancellationCallbackFailed(ILogger logger, Exception e, string server);

        [LoggerMessage(EventId = 1107, EventName = nameof(JobTypesWithoutExecutor), Level = LogLevel.Warning,
            Message = "PgBolt server {Server}: job types {JobTypes} default to its queues but have no executor in this process; such jobs go to NoExecutor.")]
        internal static partial void JobTypesWithoutExecutor(ILogger logger, string server, string jobTypes);

        [LoggerMessage(EventId = 1108, EventName = nameof(MissingExecutorsCheckFailed), Level = LogLevel.Warning,
            Message = "PgBolt server {Server}: failed to check job types without executors.")]
        internal static partial void MissingExecutorsCheckFailed(ILogger logger, Exception e, string server);

        [LoggerMessage(EventId = 1109, EventName = nameof(JobFinishFailed), Level = LogLevel.Critical,
            Message = "PgBolt server {Server}: unexpected failure while finishing job {JobId}.")]
        internal static partial void JobFinishFailed(ILogger logger, Exception e, string server, Guid jobId);

        [LoggerMessage(EventId = 1110, EventName = nameof(JobAbandoned), Level = LogLevel.Warning,
            Message = "PgBolt server {Server}: job {JobId} did not stop within {ShutdownTimeout} and is abandoned; its lease will expire and the sweeper will count the attempt.")]
        internal static partial void JobAbandoned(ILogger logger, string server, Guid jobId, TimeSpan shutdownTimeout);

        [LoggerMessage(EventId = 1111, EventName = nameof(JobIgnoresCancellation), Level = LogLevel.Warning,
            Message = "PgBolt server {Server}: job {JobId} has ignored cancellation ({Reason}) for {Elapsed}; its slot stays occupied.")]
        internal static partial void JobIgnoresCancellation(ILogger logger, string server, Guid jobId, CancelReason reason, TimeSpan elapsed);

        [LoggerMessage(EventId = 1112, EventName = nameof(SlotReleaseFailed), Level = LogLevel.Error,
            Message = "PgBolt server {Server}: slot of queue {Queue} was not returned after job {JobId} finished.")]
        internal static partial void SlotReleaseFailed(ILogger logger, Exception e, string server, string queue, Guid jobId);
    }
}
