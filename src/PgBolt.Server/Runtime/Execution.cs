using PgBolt.Postgres.Storage;

namespace PgBolt.Server.Runtime;

/// <summary>State of an execution in the LeaseKeeper table (§6.2). Removed is terminal.</summary>
internal enum ExecutionState { Running, OutcomePending, OutcomeInFlight, Removed }

/// <summary>Reason for canceling an execution (§5.1). The first reason takes precedence.</summary>
internal enum CancelReason { None, Shutdown, CancelRequested, HeartbeatLost, LeaseLost, Timeout }

/// <summary>
/// Execution table entry (§6.2) for one claimed job and its lease. State, the first cancellation reason and validUntil
/// are updated atomically using CAS and read without locks.
/// </summary>
internal sealed class Execution : IJobExecutionHooks
{
    private readonly CancellationTokenSource _cts = new();
    private MonoClock? _clock;
    private IServerStore? _store;
    private LeaseKeeper? _keeper;
    private Action<Execution, Exception>? _onCancelCallbackFailed;
    private long _cancelledAt;
    private int _state;
    private int _firstReason;
    private long _validUntil;
    private long _timeoutDeadline = long.MaxValue;
    private long _lastHandlerPulseAt;
    private int _hasHandlerPulse;
    private string? _cancelReasonMessage;
    private IDisposable? _cancelSubscription;

    public Execution(LeasedJob job, string queue, long validUntil, ExecutionState initialState)
        : this(job, queue, validUntil, initialState, clock: null)
    {
    }

    public Execution(LeasedJob job, string queue, long validUntil, ExecutionState initialState, MonoClock? clock)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(queue);
        if (initialState is not (ExecutionState.Running or ExecutionState.OutcomePending))
            throw new ArgumentOutOfRangeException(nameof(initialState), initialState, "An execution starts as Running or OutcomePending.");
        Job = job;
        Queue = queue;
        Lease = new LeaseRef(job.Id, job.LeaseId, job.HasCooldown);
        _validUntil = validUntil;
        _state = (int)initialState;
        _clock = clock;
        if (clock is not null)
        {
            _lastHandlerPulseAt = clock.Now;
            _hasHandlerPulse = 1;
        }
    }

    public LeasedJob Job { get; }

    public string Queue { get; }

    public LeaseRef Lease { get; }

    /// <summary>Kind of slot allocated by <see cref="SlotAllocator.Take"/>.</summary>
    public bool FromReserved { get; set; }

    /// <summary>
    /// Canceled by <see cref="Cancel"/>. The source lives as long as the entry and requires no disposal because it has no
    /// timers.
    /// </summary>
    public CancellationToken Token => _cts.Token;

    public CancelReason FirstReason => (CancelReason)Volatile.Read(ref _firstReason);

    /// <summary>Cancellation reason message (from local signal or heartbeat), if supplied.</summary>
    public string? CancelReasonMessage => Volatile.Read(ref _cancelReasonMessage);

    /// <summary>Timestamp of the first cancellation on the attached clock; zero if not cancelled or no clock is attached.</summary>
    public long CancelledAt => Volatile.Read(ref _cancelledAt);

    /// <summary>Lower bound on lease_until on the monotonic clock (<see cref="MonoClock"/>).</summary>
    public long ValidUntil => Volatile.Read(ref _validUntil);

    /// <summary>Job timeout deadline on the monotonic clock, or <see cref="long.MaxValue"/> when unset.</summary>
    public long TimeoutDeadline => Volatile.Read(ref _timeoutDeadline);

    /// <summary>Timestamp of the most recent handler liveness pulse on the monotonic clock, or zero if uninitialized.</summary>
    internal long LastHandlerPulseAt => Volatile.Read(ref _lastHandlerPulseAt);

    /// <summary>Whether <see cref="LastHandlerPulseAt"/> has been initialized (handles clocks starting at timestamp 0).</summary>
    internal bool HasHandlerPulse => Volatile.Read(ref _hasHandlerPulse) != 0;

    public ExecutionState State => (ExecutionState)Volatile.Read(ref _state);

    /// <summary>Set before the transition to OutcomePending. The transition's CAS barrier makes the value visible.</summary>
    public JobOutcome? Outcome { get; set; }

    /// <summary>
    /// Time of the first outcome send attempt, used for the LeaseDuration budget (§6.1). Zero means no attempt has
    /// started.
    /// </summary>
    public long OutcomeFirstAttemptAt { get; set; }

    /// <summary>
    /// Attaches a clock to record <see cref="CancelledAt"/> directly on the first cancellation without registering a
    /// token callback. Full barriers ensure the timestamp is recorded even when cancellation races with attachment.
    /// </summary>
    public void AttachClock(MonoClock clock)
    {
        ArgumentNullException.ThrowIfNull(clock);
        Interlocked.Exchange(ref _clock, clock);
        if (Volatile.Read(ref _hasHandlerPulse) == 0)
        {
            // Publish timestamp before flag so readers observing HasHandlerPulse see the initialized value.
            Volatile.Write(ref _lastHandlerPulseAt, clock.Now);
            Volatile.Write(ref _hasHandlerPulse, 1);
        }
        if (Volatile.Read(ref _firstReason) != (int)CancelReason.None)
        {
            Interlocked.CompareExchange(ref _cancelledAt, clock.Now, 0);
        }
    }

    /// <summary>Attaches the store used by <see cref="JobContext.ReportProgressAsync"/> and <see cref="JobContext.SaveCheckpointAsync"/>.</summary>
    internal void AttachStore(IServerStore store)
    {
        Volatile.Write(ref _store, store);
    }

    /// <inheritdoc />
    public ValueTask ReportProgressAsync(int percent, string? message, CancellationToken ct)
    {
        PulseHeartbeat();
        var store = Volatile.Read(ref _store);
        return store is null ? ValueTask.CompletedTask : new ValueTask(store.UpdateProgressAsync(Job.Id, percent, message, ct));
    }

    /// <inheritdoc />
    public ValueTask SaveCheckpointAsync(ReadOnlyMemory<byte> checkpointUtf8, CancellationToken ct)
    {
        PulseHeartbeat();
        var store = Volatile.Read(ref _store);
        return store is null ? ValueTask.CompletedTask : new ValueTask(store.SaveCheckpointAsync(Job.Id, checkpointUtf8, ct));
    }

    /// <inheritdoc />
    public void PulseHeartbeat()
    {
        if (Volatile.Read(ref _clock) is { } clock)
        {
            Volatile.Write(ref _lastHandlerPulseAt, clock.Now);
            Volatile.Write(ref _hasHandlerPulse, 1);
        }
    }

    /// <summary>Attaches a callback invoked if an async cancellation callback throws.</summary>
    public void AttachCancelErrorCallback(Action<Execution, Exception> callback)
    {
        Volatile.Write(ref _onCancelCallbackFailed, callback);
    }

    /// <summary>Attaches the owning <see cref="LeaseKeeper"/> so job timeouts coalesce onto its deadline timer.</summary>
    internal void AttachKeeper(LeaseKeeper keeper)
    {
        Volatile.Write(ref _keeper, keeper);
    }

    /// <summary>
    /// Schedules the job timeout on the owning <see cref="LeaseKeeper"/> deadline timer when active. Returns false if
    /// no running <see cref="LeaseKeeper"/> manages this execution.
    /// </summary>
    public bool TrySetTimeout(long deadline)
    {
        var keeper = Volatile.Read(ref _keeper);
        if (keeper is not { IsRunning: true })
        {
            return false;
        }
        Volatile.Write(ref _timeoutDeadline, deadline);
        keeper.ArmAtMost(deadline);
        return true;
    }

    public void ClearTimeout()
    {
        Volatile.Write(ref _timeoutDeadline, long.MaxValue);
    }

    /// <summary>Stores the subscription to the local cancellation signal; disposed once when the entry finishes or is removed.</summary>
    public void AttachCancelSubscription(IDisposable subscription)
    {
        var previous = Interlocked.Exchange(ref _cancelSubscription, subscription);
        previous?.Dispose();
    }

    public void DisposeCancelSubscription()
    {
        Interlocked.Exchange(ref _cancelSubscription, null)?.Dispose();
    }

    /// <summary>
    /// Records the first reason and <see cref="CancelledAt"/>, and always cancels <see cref="Token"/> idempotently.
    /// Token callbacks run asynchronously through <see cref="CancellationTokenSource.CancelAsync"/>, keeping job
    /// continuations off the heartbeat and timer threads.
    /// </summary>
    /// <returns>True if this call recorded the first reason.</returns>
    public bool Cancel(CancelReason reason, string? message = null)
    {
        if (reason == CancelReason.None)
            throw new ArgumentOutOfRangeException(nameof(reason), reason, "None is not a cancellation reason.");
        // Write message before _firstReason CAS so readers observing FirstReason see CancelReasonMessage immediately.
        if (message is not null)
        {
            Interlocked.CompareExchange(ref _cancelReasonMessage, message, null);
        }
        var first = Interlocked.CompareExchange(ref _firstReason, (int)reason, (int)CancelReason.None) == (int)CancelReason.None;
        if (first && Volatile.Read(ref _clock) is { } clock)
        {
            Interlocked.CompareExchange(ref _cancelledAt, clock.Now, 0);
        }
        var cancelTask = _cts.CancelAsync();
        if (!cancelTask.IsCompletedSuccessfully)
        {
            _ = ObserveCancelTaskAsync(cancelTask);
        }
        return first;
    }

    private async Task ObserveCancelTaskAsync(Task cancelTask)
    {
        try
        {
            await cancelTask.ConfigureAwait(false);
        }
        catch (Exception e)
        {
            var callback = Volatile.Read(ref _onCancelCallbackFailed);
            if (callback is not null)
            {
                try
                {
                    callback(this, e);
                }
                catch
                {
                    // Logger failure must not leave an unobserved task exception.
                }
            }
        }
    }

    /// <summary>validUntil = max(validUntil, candidate).</summary>
    public void ExtendValidUntil(long candidate)
    {
        var current = Volatile.Read(ref _validUntil);
        while (candidate > current)
        {
            var seen = Interlocked.CompareExchange(ref _validUntil, candidate, current);
            if (seen == current)
                return;
            current = seen;
        }
    }

    /// <summary>
    /// Uses CAS to transition from one state to another. A transition outside §6.2 throws
    /// <see cref="InvalidOperationException"/>.
    /// </summary>
    /// <returns>False if the current state differs from <paramref name="from"/> and the state was left unchanged.</returns>
    public bool TryTransition(ExecutionState from, ExecutionState to)
    {
        if (!IsAllowed(from, to))
            throw new InvalidOperationException($"Execution state transition {from} -> {to} is not allowed.");
        return Interlocked.CompareExchange(ref _state, (int)to, (int)from) == (int)from;
    }

    private static bool IsAllowed(ExecutionState from, ExecutionState to) => (from, to) switch
    {
        (ExecutionState.Running, ExecutionState.OutcomePending) => true,
        (ExecutionState.OutcomePending, ExecutionState.OutcomeInFlight) => true,
        (ExecutionState.OutcomeInFlight, ExecutionState.OutcomePending) => true,
        (ExecutionState.Running, ExecutionState.Removed) => true,
        (ExecutionState.OutcomePending, ExecutionState.Removed) => true,
        (ExecutionState.OutcomeInFlight, ExecutionState.Removed) => true,
        _ => false,
    };
}
