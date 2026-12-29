using Microsoft.Extensions.Logging;
using PgBolt.Postgres.Client;
using PgBolt.Postgres.Storage;

namespace PgBolt.Server.Runtime;

/// <summary>Tracks server executions, sends heartbeats for known leases and checks each execution's lease deadline.</summary>
/// <remarks>
/// Heartbeats run every <c>HeartbeatInterval × (1 ± 0.1)</c> from the previous request's sentAt. Each request times out
/// after <c>HeartbeatInterval / 2</c>, so requests cannot overlap. The deadline timer targets the earliest <c>validUntil
/// − HeartbeatInterval</c> among uncanceled <see cref="ExecutionState.Running"/> entries, independently of the current
/// heartbeat request's completion.
/// </remarks>
internal sealed partial class LeaseKeeper
{
    private readonly ServerRegistration _registration;
    private readonly Guid _serverId;
    private readonly IServerStore _store;
    private readonly ExecutionTable _table;
    private readonly MonoClock _clock;
    private readonly ILogger _logger;
    private readonly Action _onRecovered;
    private readonly PgBoltMetrics _metrics;
    private readonly ICancelSignal? _cancelSignal;
    private readonly TimeSpan _lease;
    private readonly TimeSpan _interval;
    private readonly long _leaseTicks;
    private readonly long _intervalTicks;
    private readonly long _lostAfterTicks;
    private readonly long _maxHandlerIdleTicks;
    private readonly CancellationTokenSource _stop = new();
    private readonly Lock _timerLock = new();
    private IDisposable? _broadcastCancelSub;
    private ITimer? _deadlineTimer;          // guarded by _timerLock
    private long _armedFor = long.MaxValue;  // guarded by _timerLock
    private bool _stopped;                   // guarded by _timerLock
    private long _lastSuccess;
    private int _lastSnapshotCount;
    private Task _loop = Task.CompletedTask;
    private int _started;
    private int _heartbeatWaits;

    public LeaseKeeper(ServerRegistration registration, IServerStore store, ExecutionTable table, PgBoltServerOptions options,
                       MonoClock clock, ILogger logger, Action onRecovered, PgBoltMetrics metrics, ICancelSignal? cancelSignal = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        _registration = registration ?? throw new ArgumentNullException(nameof(registration));
        _serverId = registration.Id;
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _table = table ?? throw new ArgumentNullException(nameof(table));
        _clock = clock ?? throw new ArgumentNullException(nameof(clock));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _onRecovered = onRecovered ?? throw new ArgumentNullException(nameof(onRecovered));
        _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
        _cancelSignal = cancelSignal;
        _lease = options.LeaseDuration;
        _interval = options.HeartbeatInterval;
        _leaseTicks = clock.Ticks(_lease);
        _intervalTicks = clock.Ticks(_interval);
        _lostAfterTicks = clock.Ticks(_lease - _interval);
        _maxHandlerIdleTicks = options.MaxHeartbeatIdleDuration is { } idle ? clock.Ticks(idle) : 0;
        _lastSuccess = clock.Now;
    }

    /// <summary>Uniform random source on [0, 1) for ±10% schedule jitter. Tests can replace it.</summary>
    internal Func<double> Jitter { get; set; } = static () => Random.Shared.NextDouble();

    /// <summary>Number of heartbeat loop pauses started so far. Tests can rely on the pause timer being armed.</summary>
    internal int HeartbeatWaits => Volatile.Read(ref _heartbeatWaits);

    internal bool IsRunning => Volatile.Read(ref _started) != 0 && !_stop.IsCancellationRequested;

    /// <summary>
    /// True when now ≥ lastSuccess + LeaseDuration − HeartbeatInterval. Before the first success, measures from
    /// <see cref="Start"/>.
    /// </summary>
    public bool HeartbeatLost => _clock.Now >= Volatile.Read(ref _lastSuccess) + _lostAfterTicks;

    /// <summary>Registers a claimed job as <see cref="ExecutionState.Running"/> before starting JobRunner.</summary>
    /// <param name="job">Job returned by the fetch.</param>
    /// <param name="queue">Queue from which the job was fetched.</param>
    /// <param name="validUntil">fetchStartedAt + LeaseDuration.</param>
    public Execution Register(LeasedJob job, string queue, long validUntil)
    {
        var execution = new Execution(job, queue, validUntil, ExecutionState.Running, _clock);
        execution.AttachStore(_store);
        execution.AttachKeeper(this);
        if (_cancelSignal is InProcessCancelSignal)
        {
            EnsureBroadcastCancelSubscribed();
        }
        else if (_cancelSignal is not null)
        {
            var subscription = _cancelSignal.Subscribe(job.Id, reason =>
            {
                if (execution.Cancel(CancelReason.CancelRequested, reason))
                {
                    Log.JobCancellationRequested(_logger, execution.Job.Id);
                }
            });
            execution.AttachCancelSubscription(subscription);
        }
        _table.Add(execution);
        ArmAtMost(DeadlineOf(execution));
        return execution;
    }

    private void EnsureBroadcastCancelSubscribed()
    {
        if (_cancelSignal is not InProcessCancelSignal inProcess || Volatile.Read(ref _broadcastCancelSub) is not null)
        {
            return;
        }
        lock (_timerLock)
        {
            if (_stopped || _broadcastCancelSub is not null)
            {
                return;
            }
            Volatile.Write(ref _broadcastCancelSub, inProcess.SubscribeAll(OnBroadcastCancel));
        }
    }

    private void OnBroadcastCancel(Guid jobId, string? reason)
    {
        foreach (var execution in _table.Entries())
        {
            if (execution.Job.Id == jobId && execution.Cancel(CancelReason.CancelRequested, reason))
            {
                Log.JobCancellationRequested(_logger, execution.Job.Id);
            }
        }
    }

    /// <summary>
    /// Registers a job that will never start, immediately setting OutcomePending with a release outcome and ran = false.
    /// </summary>
    public Execution RegisterForRelease(LeasedJob job, string queue, long validUntil)
    {
        var execution = new Execution(job, queue, validUntil, ExecutionState.OutcomePending)
        {
            Outcome = JobOutcome.Release.RanFalse,
        };
        _table.Add(execution);
        return execution;
    }

    /// <summary>
    /// Rolls back <see cref="Register"/> when the dispatcher cannot start execution. Moves Running to Removed and deletes
    /// the entry, so heartbeats stop renewing it and its lease expires no later than validUntil.
    /// </summary>
    /// <param name="execution">Execution to unregister.</param>
    /// <param name="dropReason">
    /// Reason for the <c>outcome.dropped</c> metric. With <c>null</c>, the execution does not count as dropped.
    /// </param>
    /// <returns>False if the entry is no longer Running. No rollback or metric is needed.</returns>
    public bool Unregister(Execution execution, string? dropReason = null)
    {
        execution.DisposeCancelSubscription();
        if (!execution.TryTransition(ExecutionState.Running, ExecutionState.Removed))
            return false;
        _table.Remove(execution);
        if (dropReason is not null)
            _metrics.OutcomeDropped(execution.Queue, dropReason);
        return true;
    }

    public void Start()
    {
        if (Interlocked.Exchange(ref _started, 1) != 0)
            throw new InvalidOperationException("LeaseKeeper is already started.");
        EnsureBroadcastCancelSubscribed();
        var startedAt = _clock.Now;
        Volatile.Write(ref _lastSuccess, startedAt);
        lock (_timerLock)
            _deadlineTimer = _clock.Time.CreateTimer(static state => ((LeaseKeeper)state!).OnDeadlineTimer(), this,
                Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        RearmDeadlineTimer();
        _loop = RunHeartbeatLoopAsync(startedAt, _stop.Token);
    }

    /// <summary>Stops the heartbeat loop and the deadline timer. Cancels and awaits the current heartbeat request.</summary>
    public async Task StopAsync()
    {
        IDisposable? broadcastSub;
        lock (_timerLock)
        {
            _stopped = true;
            broadcastSub = _broadcastCancelSub;
            Volatile.Write(ref _broadcastCancelSub, null);
        }
        broadcastSub?.Dispose();
        if (Volatile.Read(ref _started) == 0)
            return;
        await _stop.CancelAsync();
        await _loop;
        foreach (var execution in _table.Entries())
        {
            execution.DisposeCancelSubscription();
        }
        lock (_timerLock)
        {
            _deadlineTimer?.Dispose();
            _deadlineTimer = null;
            _armedFor = long.MaxValue;
        }
    }

    /// <summary>Performs one heartbeat call without propagating exceptions.</summary>
    internal Task HeartbeatOnceAsync(CancellationToken ct) => HeartbeatCoreAsync(_clock.Now, ct);

    /// <summary>
    /// Cancels every uncanceled Running execution that has reached validUntil − HeartbeatInterval with reason
    /// HeartbeatLost, then rearms the timer. The timer calls this method as well.
    /// </summary>
    internal void CheckDeadlines()
    {
        var now = _clock.Now;
        foreach (var execution in _table.Entries())
        {
            if (!IsWatched(execution))
            {
                continue;
            }
            if (now >= execution.TimeoutDeadline)
            {
                execution.Cancel(CancelReason.Timeout);
                continue;
            }
            if (IsHandlerIdleExpired(execution, now))
            {
                execution.Cancel(CancelReason.Timeout, "handler heartbeat idle timeout");
                continue;
            }
            if (now >= execution.ValidUntil - _intervalTicks)
            {
                if (execution.Cancel(CancelReason.HeartbeatLost))
                {
                    Log.LeaseRenewalNotConfirmed(_logger, execution.Job.Id, execution.Lease.LeaseId);
                }
            }
        }
        RearmDeadlineTimer();
    }

    private async Task RunHeartbeatLoopAsync(long startedAt, CancellationToken stop)
    {
        var previousSentAt = startedAt;
        while (true)
        {
            var next = _clock.Add(previousSentAt, _interval * (1 + 0.1 * (2 * Jitter() - 1)));
            try
            {
                var pause = Task.Delay(_clock.Until(next), _clock.Time, stop);
                Interlocked.Increment(ref _heartbeatWaits);
                await pause;
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
                return;
            }

            previousSentAt = _clock.Now;
            await HeartbeatCoreAsync(previousSentAt, stop);
            if (stop.IsCancellationRequested)
                return;
        }
    }

    private async Task HeartbeatCoreAsync(long sentAt, CancellationToken ct)
    {
        var snapshot = _table.Snapshot(_lastSnapshotCount);
        _lastSnapshotCount = snapshot.Count;
        List<Execution>? active = null;
        HashSet<Guid>? idleExpired = null;
        if (_maxHandlerIdleTicks > 0)
        {
            for (var i = 0; i < snapshot.Count; i++)
            {
                var execution = snapshot[i];
                if (IsHandlerIdleExpired(execution, sentAt))
                {
                    execution.Cancel(CancelReason.Timeout, "handler heartbeat idle timeout");
                    idleExpired ??= [];
                    idleExpired.Add(execution.Lease.LeaseId);
                    if (active is null)
                    {
                        active = new List<Execution>(snapshot.Count - 1);
                        for (var j = 0; j < i; j++)
                        {
                            active.Add(snapshot[j]);
                        }
                    }
                }
                else
                {
                    active?.Add(execution);
                }
            }
        }
        var sentCount = active?.Count ?? snapshot.Count;
        var leases = new LeaseRef[sentCount];
        if (active is not null)
        {
            for (var i = 0; i < active.Count; i++)
            {
                leases[i] = active[i].Lease;
            }
        }
        else
        {
            for (var i = 0; i < snapshot.Count; i++)
            {
                leases[i] = snapshot[i].Lease;
            }
        }

        HeartbeatResult result;
        // LIFO: registration is disposed before CancellationTokenSource.
        using (var cts = new CancellationTokenSource(_interval / 2, _clock.Time))
        using (var link = ct.UnsafeRegister(static s => ((CancellationTokenSource)s!).Cancel(), cts))
        {
            try
            {
                result = await _store.HeartbeatAsync(_serverId, leases, _lease, cts.Token);
            }
            catch (Exception) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception e) when (cts.IsCancellationRequested)
            {
                _metrics.StorageError(StorageOperations.Heartbeat);
                Log.HeartbeatTimedOut(_logger, e, _serverId, _interval / 2, leases.Length);
                return;
            }
            catch (Exception e)
            {
                _metrics.StorageError(StorageOperations.Heartbeat);
                Log.HeartbeatFailed(_logger, e, _serverId, leases.Length);
                return;
            }
        }

        var alive = result.Leases;
        var wasLost = HeartbeatLost;
        AdvanceLastSuccess(sentAt);

        // Database now() is no earlier than sentAt, so lease_until >= sentAt + LeaseDuration.
        var renewedUntil = sentAt + _leaseTicks;
        if (alive.Count == sentCount && idleExpired is null)
        {
            // Fast path: every sent lease was renewed, so no HashSet or lost-lease scan is needed.
            foreach (var row in alive)
            {
                RenewAndCheckCancel(row, renewedUntil);
            }
        }
        else
        {
            var returned = new HashSet<Guid>(alive.Count);
            foreach (var row in alive)
            {
                returned.Add(row.LeaseId);
                RenewAndCheckCancel(row, renewedUntil);
            }

            // A lease from the snapshot missing from the response is confirmed lost; newer entries are untouched.
            var checkedEntries = active ?? snapshot;
            foreach (var execution in checkedEntries)
            {
                if (returned.Contains(execution.Lease.LeaseId))
                {
                    continue;
                }
                if (execution.TryTransition(ExecutionState.Running, ExecutionState.Removed))
                {
                    execution.DisposeCancelSubscription();
                    execution.Cancel(CancelReason.LeaseLost);
                    _table.Remove(execution);
                    _metrics.OutcomeDropped(execution.Queue, DropReasons.LeaseLost);
                    Log.LeaseLostExecutionCancelled(_logger, execution.Lease.LeaseId, execution.Job.Id);
                }
                else if (execution.TryTransition(ExecutionState.OutcomePending, ExecutionState.Removed))
                {
                    execution.DisposeCancelSubscription();
                    _table.Remove(execution);
                    _metrics.OutcomeDropped(execution.Queue, DropReasons.LeaseLost);
                    Log.LeaseLostOutcomeDropped(_logger, execution.Lease.LeaseId, execution.Job.Id, execution.Outcome);
                }
                // OutcomeInFlight is untouched: the in-flight statement result is authoritative.
            }
        }

        RearmDeadlineTimer();

        if (wasLost && !HeartbeatLost)
        {
            Log.HeartbeatRecovered(_logger, _serverId);
            try
            {
                _onRecovered();
            }
            catch (Exception e)
            {
                Log.HeartbeatRecoveryCallbackFailed(_logger, e, _serverId);
            }
        }

        if (!result.ServerPresent)
        {
            await RegisterAgainAsync(ct);
        }
    }

    /// <summary>
    /// Upserts the server registration when cleanup removed its servers row after a pause longer than DeadServerTimeout.
    /// The timeout is HeartbeatInterval / 2, so the next successful response is due by S + 1.6 H. The method does not
    /// throw. It uses the loop's token so StopAsync cancels and awaits it before deleting server rows.
    /// </summary>
    private async Task RegisterAgainAsync(CancellationToken ct)
    {
        // LIFO: registration is disposed before CancellationTokenSource.
        using var cts = new CancellationTokenSource(_interval / 2, _clock.Time);
        using var link = ct.UnsafeRegister(static s => ((CancellationTokenSource)s!).Cancel(), cts);
        try
        {
            await _store.RegisterServerAsync(_registration, cts.Token);
            Log.ServerReRegistered(_logger, _serverId);
        }
        catch (Exception) when (ct.IsCancellationRequested)
        {
            // Shutdown: any exception from the cancelled registration is not an error.
        }
        catch (Exception e)
        {
            _metrics.StorageError(StorageOperations.Heartbeat);
            Log.ServerReRegistrationFailed(_logger, e, _serverId);
        }
    }

    private void AdvanceLastSuccess(long sentAt)
    {
        var current = Volatile.Read(ref _lastSuccess);
        while (sentAt > current)
        {
            var seen = Interlocked.CompareExchange(ref _lastSuccess, sentAt, current);
            if (seen == current)
                return;
            current = seen;
        }
    }

    /// <summary>
    /// The timer tracks only Running entries without a cancellation reason. Canceling an already-canceled execution
    /// again, including one canceled for HeartbeatLost, has no effect. Tracking its expired deadline would cause a timer
    /// loop.
    /// </summary>
    private static bool IsWatched(Execution execution) =>
        execution.State == ExecutionState.Running && execution.FirstReason == CancelReason.None;

    private void RenewAndCheckCancel(HeartbeatLease row, long renewedUntil)
    {
        if (!_table.TryGet(row.LeaseId, out var execution))
        {
            return;
        }
        execution.ExtendValidUntil(renewedUntil);
        if (row.CancelRequested && execution.Cancel(CancelReason.CancelRequested, row.CancelReason))
        {
            Log.JobCancellationRequested(_logger, execution.Job.Id);
        }
    }

    private bool IsHandlerIdleExpired(Execution execution, long now)
    {
        if (_maxHandlerIdleTicks <= 0 || execution.State != ExecutionState.Running || !execution.HasHandlerPulse)
        {
            return false;
        }
        return now >= execution.LastHandlerPulseAt + _maxHandlerIdleTicks;
    }

    private long DeadlineOf(Execution execution)
    {
        var lease = execution.ValidUntil - _intervalTicks;
        var timeout = execution.TimeoutDeadline;
        var earliest = timeout < lease ? timeout : lease;
        if (_maxHandlerIdleTicks > 0 && execution.HasHandlerPulse)
        {
            var idleDeadline = execution.LastHandlerPulseAt + _maxHandlerIdleTicks;
            if (idleDeadline < earliest)
            {
                earliest = idleDeadline;
            }
        }
        return earliest;
    }

    /// <summary>
    /// Moves the timer to an earlier deadline on registration. Change may fire synchronously; Lock is reentrant.
    /// </summary>
    internal void ArmAtMost(long deadline)
    {
        lock (_timerLock)
        {
            if (_deadlineTimer is null || deadline >= _armedFor)
                return;
            _armedFor = deadline;
            _deadlineTimer.Change(DueIn(deadline), Timeout.InfiniteTimeSpan);
        }
    }

    /// <summary>Arms the timer for the earliest tracked deadline or disables it when none remain.</summary>
    private void RearmDeadlineTimer()
    {
        lock (_timerLock)
        {
            if (_deadlineTimer is null)
                return;
            var next = long.MaxValue;
            // Enumerate without Snapshot() to avoid copying and acquiring all dictionary locks under _timerLock.
            foreach (var execution in _table.Entries())
                if (IsWatched(execution))
                    next = Math.Min(next, DeadlineOf(execution));
            _armedFor = next;
            _deadlineTimer.Change(next == long.MaxValue ? Timeout.InfiniteTimeSpan : DueIn(next), Timeout.InfiniteTimeSpan);
        }
    }

    /// <summary>
    /// Delay until the deadline, capped at the timer limit (about 49 days). An early callback simply rearms the timer.
    /// </summary>
    private TimeSpan DueIn(long deadline)
    {
        var due = _clock.Until(deadline);
        return due > MaxTimerDue ? MaxTimerDue : due;
    }

    private static readonly TimeSpan MaxTimerDue = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    private void OnDeadlineTimer()
    {
        try
        {
            CheckDeadlines();
        }
        catch (Exception e)
        {
            Log.LeaseDeadlineCheckFailed(_logger, e, _serverId);
        }
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 4100, EventName = nameof(LeaseRenewalNotConfirmed), Level = LogLevel.Warning,
            Message = "PgBolt: lease renewal of job {JobId} (lease {LeaseId}) is not confirmed; cancelling the execution.")]
        internal static partial void LeaseRenewalNotConfirmed(ILogger logger, Guid jobId, Guid leaseId);

        [LoggerMessage(EventId = 4101, EventName = nameof(HeartbeatTimedOut), Level = LogLevel.Warning,
            Message = "PgBolt: heartbeat of server {ServerId} timed out after {Timeout}; {Count} leases not renewed.")]
        internal static partial void HeartbeatTimedOut(ILogger logger, Exception e, Guid serverId, TimeSpan timeout, int count);

        [LoggerMessage(EventId = 4102, EventName = nameof(HeartbeatFailed), Level = LogLevel.Warning,
            Message = "PgBolt: heartbeat of server {ServerId} failed; {Count} leases not renewed.")]
        internal static partial void HeartbeatFailed(ILogger logger, Exception e, Guid serverId, int count);

        [LoggerMessage(EventId = 4103, EventName = nameof(JobCancellationRequested), Level = LogLevel.Information,
            Message = "PgBolt: cancellation of job {JobId} requested; cancelling the execution.")]
        internal static partial void JobCancellationRequested(ILogger logger, Guid jobId);

        [LoggerMessage(EventId = 4104, EventName = nameof(LeaseLostExecutionCancelled), Level = LogLevel.Warning,
            Message = "PgBolt: lease {LeaseId} of job {JobId} is lost; the execution is cancelled and its outcome will be dropped.")]
        internal static partial void LeaseLostExecutionCancelled(ILogger logger, Guid leaseId, Guid jobId);

        [LoggerMessage(EventId = 4105, EventName = nameof(LeaseLostOutcomeDropped), Level = LogLevel.Warning,
            Message = "PgBolt: lease {LeaseId} of job {JobId} is lost; pending outcome {Outcome} is dropped.")]
        internal static partial void LeaseLostOutcomeDropped(ILogger logger, Guid leaseId, Guid jobId, JobOutcome? outcome);

        [LoggerMessage(EventId = 4106, EventName = nameof(HeartbeatRecovered), Level = LogLevel.Information,
            Message = "PgBolt: heartbeat of server {ServerId} recovered.")]
        internal static partial void HeartbeatRecovered(ILogger logger, Guid serverId);

        [LoggerMessage(EventId = 4107, EventName = nameof(HeartbeatRecoveryCallbackFailed), Level = LogLevel.Error,
            Message = "PgBolt: heartbeat recovery callback of server {ServerId} failed.")]
        internal static partial void HeartbeatRecoveryCallbackFailed(ILogger logger, Exception e, Guid serverId);

        [LoggerMessage(EventId = 4108, EventName = nameof(ServerReRegistered), Level = LogLevel.Warning,
            Message = "PgBolt: servers row of server {ServerId} was missing (removed by cleanup); registered again.")]
        internal static partial void ServerReRegistered(ILogger logger, Guid serverId);

        [LoggerMessage(EventId = 4109, EventName = nameof(ServerReRegistrationFailed), Level = LogLevel.Warning,
            Message = "PgBolt: re-registering server {ServerId} failed; retrying on the next heartbeat.")]
        internal static partial void ServerReRegistrationFailed(ILogger logger, Exception e, Guid serverId);

        [LoggerMessage(EventId = 4110, EventName = nameof(LeaseDeadlineCheckFailed), Level = LogLevel.Error,
            Message = "PgBolt: lease deadline check of server {ServerId} failed.")]
        internal static partial void LeaseDeadlineCheckFailed(ILogger logger, Exception e, Guid serverId);
    }
}
