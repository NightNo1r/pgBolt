using Microsoft.Extensions.Logging;
using PgBolt.Postgres.Client;
using PgBolt.Postgres.Storage;

namespace PgBolt.Server.Runtime;

/// <summary>
/// Fetch loop for a virtual server. It follows the SlotAllocator plan for queue order and shared-pool allocation, polls
/// adaptively, and wakes on a latched signal for slot release, a wakeup notification, shutdown, the end of a heartbeat
/// pause, or an outcome commit. While the last dequeue reports LimitReached, the queue is treated as empty and consumes
/// wakeup and slot-release signals. Only an outcome commit frees capacity in the cluster limit; leaseFreed reports it.
/// Dequeue has its own HeartbeatInterval timeout and continues during shutdown. If Npgsql cannot deliver cancellation and
/// dequeue returns after the timeout, the dispatcher releases the jobs without starting them. Unexpected iteration errors
/// are logged and pause fetching while the loop stays alive.
/// </summary>
internal sealed partial class Dispatcher
{
    private static readonly TimeSpan MinErrorPause = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MaxErrorPause = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan UnknownJobBackoff = TimeSpan.FromMilliseconds(500);
    private const double PollJitter = 0.1;
    private const int FlagSignaled = 1;
    private const int FlagSlotFreed = 2;
    private const int FlagLeaseFreed = 4;
    private const int FlagUnknownJobReleased = 8;

    private readonly PgBoltServerOptions _options;
    private readonly SlotAllocator _slots;
    private readonly IFetchStrategy _fetch;
    private readonly LeaseKeeper _keeper;
    private readonly CompletionSink _sink;
    private readonly IWakeupSignal _wakeup;
    private readonly MonoClock _clock;
    private readonly ILogger _logger;
    private readonly Action<Execution> _startExecution;
    private readonly PgBoltMetrics _metrics;
    private readonly AsyncAutoResetEvent _wake = new();
    private readonly QueueState[] _queues;
    private readonly long[] _nextPolls;
    private readonly Dictionary<string, QueueState> _byName;
    private readonly Func<int, bool> _isDue;
    private volatile bool _stopping;
    private int _idleWaits;

    public Dispatcher(PgBoltServerOptions options, SlotAllocator slots, IFetchStrategy fetch, LeaseKeeper keeper,
        CompletionSink sink, IWakeupSignal wakeup, MonoClock clock, ILogger logger, Action<Execution> startExecution, PgBoltMetrics metrics)
    {
        _options = options;
        _slots = slots;
        _fetch = fetch;
        _keeper = keeper;
        _sink = sink;
        _wakeup = wakeup;
        _clock = clock;
        _logger = logger;
        _startExecution = startExecution;
        _metrics = metrics;
        _queues = [.. options.Queues.Select((q, i) => new QueueState(i, q, clock.Now))];
        _nextPolls = new long[_queues.Length];
        _byName = _queues.ToDictionary(q => q.Options.Name, StringComparer.Ordinal);
        _isDue = index => Volatile.Read(ref _nextPolls[index]) <= _clock.Now; // called under SlotAllocator.Plan lock
    }

    public Task Completion { get; private set; } = Task.CompletedTask;

    /// <summary>Uniform random source on [0, 1) for ±10% polling jitter. Tests can replace it.</summary>
    internal Func<double> NextRandom { get; set; } = Random.Shared.NextDouble;

    /// <summary>For tests, counts waits that the loop has entered with their timer armed.</summary>
    internal int IdleWaits => Volatile.Read(ref _idleWaits);

    public void Start() => Completion = Task.Run(RunAsync);

    public void SignalStop()
    {
        _stopping = true;
        _wake.Set();
    }

    public void OnSlotFreed(string queue)
    {
        if (_byName.TryGetValue(queue, out var q))
        {
            SetFlag(q, FlagSlotFreed);
            return;
        }
        _wake.Set();
    }

    /// <summary>
    /// A job outcome committed for this queue. The next dequeue can see the resulting capacity in its cluster limit.
    /// </summary>
    public void OnLeaseFreed(string queue)
    {
        if (_byName.TryGetValue(queue, out var q))
        {
            SetFlag(q, FlagLeaseFreed);
            return;
        }
        _wake.Set();
    }

    /// <summary>
    /// An unknown job type was released without consuming an attempt; back off briefly so an old worker does not spin.
    /// </summary>
    public void OnUnknownJobReleased(string queue)
    {
        if (!_byName.TryGetValue(queue, out var q))
        {
            return;
        }
        var pause = UnknownJobBackoff < q.Options.MinPollInterval ? q.Options.MinPollInterval : UnknownJobBackoff;
        if (pause > q.Options.MaxPollInterval)
        {
            pause = q.Options.MaxPollInterval;
        }
        var until = _clock.Add(_clock.Now, pause);
        MaxWrite(ref q.UnknownJobBackoffUntil, until);
        SetFlag(q, FlagUnknownJobReleased);
    }

    public void Wake() => _wake.Set();

    /// <summary>
    /// Wakes the dispatcher and resets backoff/limit gates across queues after a cluster queue-settings change (for
    /// example, resuming a paused queue or increasing a concurrency limit).
    /// </summary>
    public void OnQueueSettingsChanged()
    {
        for (var i = 0; i < _queues.Length; i++)
        {
            SetFlag(_queues[i], FlagLeaseFreed);
        }
        _wake.Set();
    }

    /// <summary>
    /// The cluster limit is exhausted and this server has no running jobs for the queue. An outcome commit will free
    /// capacity.
    /// </summary>
    internal bool WaitingForLease(string queue) =>
        _byName[queue].LimitReached && _slots.InUse(queue) == 0;

    private static void MaxWrite(ref long location, long candidate)
    {
        var current = Volatile.Read(ref location);
        while (candidate > current)
        {
            var seen = Interlocked.CompareExchange(ref location, candidate, current);
            if (seen == current)
            {
                return;
            }
            current = seen;
        }
    }

    private long ComputeRefillAt(long now, double missingTokens, double rate)
    {
        var rawTicks = Math.Ceiling((missingTokens / rate) * TimeSpan.TicksPerSecond);
        var delayTicks = double.IsNaN(rawTicks) || rawTicks <= TimeSpan.TicksPerMillisecond
            ? TimeSpan.TicksPerMillisecond
            : rawTicks >= PgBoltServerOptions.MaxInterval.Ticks
                ? PgBoltServerOptions.MaxInterval.Ticks
                : (long)rawTicks;
        var clockDelta = _clock.Ticks(TimeSpan.FromTicks(delayTicks));
        return now + Math.Max(1L, clockDelta);
    }

    private void SetFlag(QueueState q, int bit)
    {
        if ((Volatile.Read(ref q.Flags) & bit) == 0)
        {
            Interlocked.Or(ref q.Flags, bit);
        }
        _wake.Set();
    }

    private async Task RunAsync()
    {
        var subscriptions = Subscribe();
        try
        {
            var errorPause = TimeSpan.Zero;
            long pausedUntil = 0;
            while (!_stopping)
            {
                try
                {
                    if (_keeper.HeartbeatLost)
                    {
                        // Pause fetching until recovery (onRecovered -> Wake); timeout is a safety net.
                        await IdleAsync(_options.HeartbeatInterval);
                        ApplyFlags();
                        continue;
                    }
                    if (pausedUntil != 0 && _clock.Now < pausedUntil)
                    {
                        await IdleAsync(_clock.Until(pausedUntil));
                        ApplyFlags();
                        continue;
                    }

                    (errorPause, pausedUntil) = await RunPlanAsync(errorPause, pausedUntil);
                    if (_stopping)
                    {
                        break;
                    }
                    if (pausedUntil != 0 && _clock.Now < pausedUntil)
                    {
                        continue; // error pause is awaited at the top of the loop
                    }
                    ApplyFlags();
                    await IdleAsync(NextPollDelay());
                    ApplyFlags();
                }
                catch (Exception e)
                {
                    // Non-dequeue error (failed execution start already rolled back in StartOne, registration, or plan
                    // strategy). Keep the loop alive so fetching does not silently stop while heartbeats continue.
                    errorPause = NextErrorPause(errorPause);
                    pausedUntil = _clock.Add(_clock.Now, errorPause);
                    Log.DispatcherIterationFailed(_logger, e, errorPause);
                }
            }
        }
        finally
        {
            DisposeSubscriptions(subscriptions);
        }
    }

    /// <summary>Walks the SlotAllocator plan; each entry is computed after Take calls for the previous entry.</summary>
    private async Task<(TimeSpan ErrorPause, long PausedUntil)> RunPlanAsync(TimeSpan errorPause, long pausedUntil)
    {
        foreach (var (name, n) in _slots.PlanByIndex(_isDue))
        {
            if (_stopping || _keeper.HeartbeatLost)
            {
                break;
            }
            var q = _byName[name];
            var fetchMax = n;
            if (q.Rate is { } rate)
            {
                var beforeFetch = _clock.Now;
                q.Refill(_clock, beforeFetch);
                var availTokens = (int)Math.Floor(q.Tokens);
                if (availTokens <= 0)
                {
                    var refillAt = ComputeRefillAt(beforeFetch, 1.0 - q.Tokens, rate);
                    var unknownFloor = Volatile.Read(ref q.UnknownJobBackoffUntil);
                    Volatile.Write(ref _nextPolls[q.Index], unknownFloor > refillAt ? unknownFloor : refillAt);
                    q.RateLimitedUntil = refillAt;
                    continue;
                }
                q.RateLimitedUntil = 0;
                if (fetchMax > availTokens)
                {
                    fetchMax = availTokens;
                }
            }

            var fetchStartedAt = _clock.Now;
            var pollBeforeSlot = q.PollBeforeSlot;
            q.PollBeforeSlot = null;
            IReadOnlyList<LeasedJob> jobs;
            var measure = _options.FetchMeasured;
            var started = fetchStartedAt;
            try
            {
                using var timeout = new CancellationTokenSource(_options.HeartbeatInterval, _clock.Time);
                if (measure is not null)
                {
                    started = _clock.Now;
                }
                var result = await _fetch.FetchAsync(name, fetchMax, timeout.Token);
                measure?.Invoke(_clock.Elapsed(started), result.Jobs.Count);
                jobs = result.Jobs;
                q.LimitReached = result.LimitReached;
            }
            catch (Exception e)
            {
                measure?.Invoke(_clock.Elapsed(started), null);
                _metrics.StorageError(StorageOperations.Dequeue);
                errorPause = NextErrorPause(errorPause);
                pausedUntil = _clock.Add(_clock.Now, errorPause);
                Log.DequeueFailed(_logger, e, name, errorPause);
                break;
            }
            errorPause = TimeSpan.Zero;
            if (q.Rate is not null && jobs.Count > 0)
            {
                q.Tokens = Math.Max(0, q.Tokens - jobs.Count);
            }

            if (q.LimitReached && jobs.Count == 0)
            {
                _sink.RecheckBufferedAcks(name);
            }

            var validUntil = _clock.Add(fetchStartedAt, _options.LeaseDuration);
            if (_stopping || _keeper.HeartbeatLost)
            {
                // Fetched after shutdown signal or during heartbeat loss: release without starting.
                ReleaseBatch(jobs, name, validUntil);
                break;
            }

            var now = _clock.Now;
            HandleFetchedJobs(jobs, name, fetchStartedAt, validUntil, now);

            // An empty probe triggered by a slot release does not push back the scheduled poll.
            if (jobs.Count == 0 && !q.LimitReached && pollBeforeSlot is { } deadline && fetchStartedAt < deadline)
            {
                var unknownFloor = Volatile.Read(ref q.UnknownJobBackoffUntil);
                Volatile.Write(ref _nextPolls[q.Index], unknownFloor > deadline ? unknownFloor : deadline);
                continue;
            }

            UpdatePollSchedule(q, jobs.Count, fetchMax, now);
        }
        return (errorPause, pausedUntil);
    }

    private void HandleFetchedJobs(IReadOnlyList<LeasedJob> jobs, string name, long fetchStartedAt, long validUntil, long now)
    {
        if (now > _clock.Add(fetchStartedAt, _options.HeartbeatInterval))
        {
            // Dequeue outlived its timeout: Npgsql delivers cancellation over the network, and without connectivity
            // the call may return late. Less than HeartbeatInterval remains until lease cancellation, so running these
            // jobs would waste an attempt on HeartbeatLost. Release them instead.
            ReleaseBatch(jobs, name, validUntil);
            if (jobs.Count > 0)
            {
                Log.DequeueTimedOutJobsReleased(_logger, name, jobs.Count, _clock.Elapsed(fetchStartedAt), _options.HeartbeatInterval);
            }
            return;
        }
        foreach (var job in jobs)
        {
            StartOne(job, name, validUntil);
        }
    }

    private void ReleaseBatch(IReadOnlyList<LeasedJob> jobs, string name, long validUntil)
    {
        foreach (var job in jobs)
        {
            _sink.EnqueueRegistered(_keeper.RegisterForRelease(job, name, validUntil));
        }
    }

    private void UpdatePollSchedule(QueueState q, int jobCount, int requested, long now)
    {
        // At an exhausted limit, no capacity is available regardless of how many rows were returned.
        if (jobCount == 0 || q.LimitReached)
        {
            q.Interval = Min(q.Interval * 2, q.Options.MaxPollInterval);
            var pollAt = _clock.Add(now, q.Interval * (1 + PollJitter * (2 * NextRandom() - 1)));
            var unknownFloorEmpty = Volatile.Read(ref q.UnknownJobBackoffUntil);
            Volatile.Write(ref _nextPolls[q.Index], unknownFloorEmpty > pollAt ? unknownFloorEmpty : pollAt);
            return;
        }
        q.Interval = q.Options.MinPollInterval;
        var nextAt = jobCount >= requested ? now : _clock.Add(now, q.Interval);
        if (q.Rate is { } rate)
        {
            q.Refill(_clock, now);
            if (q.Tokens < 1.0)
            {
                var refillAt = ComputeRefillAt(now, 1.0 - q.Tokens, rate);
                q.RateLimitedUntil = refillAt;
                if (refillAt > nextAt)
                {
                    nextAt = refillAt;
                }
            }
        }
        var unknownFloor = Volatile.Read(ref q.UnknownJobBackoffUntil);
        if (unknownFloor > nextAt)
        {
            nextAt = unknownFloor;
        }
        Volatile.Write(ref _nextPolls[q.Index], nextAt);
    }

    private void DisposeSubscriptions(List<IDisposable> subscriptions)
    {
        foreach (var subscription in subscriptions)
        {
            try
            {
                subscription.Dispose();
            }
            catch (Exception e)
            {
                Log.WakeupSubscriptionDisposeFailed(_logger, e);
            }
        }
    }

    /// <summary>
    /// Subscribes to IWakeupSignal for all queues. If a user implementation fails, that queue runs without wakeup
    /// signals.
    /// </summary>
    private List<IDisposable> Subscribe()
    {
        var subscriptions = new List<IDisposable>(_queues.Length);
        foreach (var q in _queues)
        {
            try
            {
                subscriptions.Add(_wakeup.Subscribe(q.Options.Name, () => SetFlag(q, FlagSignaled)));
            }
            catch (Exception e)
            {
                Log.WakeupSubscriptionFailed(_logger, e, q.Options.Name);
            }
        }
        return subscriptions;
    }

    /// <summary>
    /// Registers one job, takes its slot and calls startExecution. On failure after Register, rollback removes the entry
    /// first so it cannot remain Running or receive heartbeats, then returns the slot before forwarding the original
    /// exception to the iteration handler. Unregister cannot throw. Release may throw on a slot-accounting error, which
    /// is logged without preventing entry removal or masking the original exception. By contract, startExecution either
    /// starts the execution or throws before starting it.
    /// </summary>
    private void StartOne(LeasedJob job, string queue, long validUntil)
    {
        var execution = _keeper.Register(job, queue, validUntil);
        var slotTaken = false;
        try
        {
            execution.FromReserved = _slots.Take(queue);
            slotTaken = true;
            _startExecution(execution);
        }
        catch
        {
            _keeper.Unregister(execution, DropReasons.Abandoned);
            if (slotTaken)
            {
                try
                {
                    _slots.Release(queue, execution.FromReserved);
                }
                catch (Exception releaseError)
                {
                    Log.StartRollbackSlotReleaseFailed(_logger, releaseError, queue, job.Id);
                }
            }
            Log.JobStartRolledBack(_logger, job.Id, queue);
            throw;
        }
    }

    /// <summary>
    /// Waits until the nearest nextPoll among queues with a free slot, or until a wakeup if none have a slot. Uses a
    /// single lock acquisition on <see cref="SlotAllocator"/> instead of one per queue.
    /// </summary>
    private TimeSpan NextPollDelay() =>
        _slots.TryGetNextPoll(_nextPolls, out var minNextPoll)
            ? _clock.Until(minNextPoll)
            : Timeout.InfiniteTimeSpan;

    /// <summary>
    /// Flags latch until the dequeue result updates LimitReached, preserving signals received during dequeue. At an
    /// exhausted limit, signaled and slotFreed are cleared without acting. An enqueue signal would trigger a locked
    /// dequeue on every iteration, and a slot is released before the outcome commits, while the row is still leased.
    /// Without LimitReached, leaseFreed is cleared because the dequeue triggered by slotFreed already accounted for the
    /// capacity.
    /// </summary>
    private void ApplyFlags()
    {
        var now = _clock.Now;
        foreach (var q in _queues)
        {
            if (Volatile.Read(ref q.Flags) == 0)
            {
                continue;
            }
            var flags = Interlocked.Exchange(ref q.Flags, 0);
            var floor = Math.Max(now, Math.Max(q.RateLimitedUntil, Volatile.Read(ref q.UnknownJobBackoffUntil)));
            if (q.LimitReached)
            {
                if ((flags & FlagLeaseFreed) != 0)
                {
                    Volatile.Write(ref _nextPolls[q.Index], floor);
                }
                continue;
            }
            if ((flags & FlagSignaled) != 0)
            {
                q.PollBeforeSlot = null;
                Volatile.Write(ref _nextPolls[q.Index], floor);
                q.Interval = q.Options.MinPollInterval;
            }
            else if ((flags & FlagSlotFreed) != 0)
            {
                // Several slots may be freed in succession before the next fetch.
                q.PollBeforeSlot ??= Volatile.Read(ref _nextPolls[q.Index]);
                Volatile.Write(ref _nextPolls[q.Index], floor);
            }
            else if ((flags & FlagUnknownJobReleased) != 0)
            {
                var current = Volatile.Read(ref _nextPolls[q.Index]);
                var unknownFloor = Volatile.Read(ref q.UnknownJobBackoffUntil);
                if (unknownFloor > current)
                {
                    Volatile.Write(ref _nextPolls[q.Index], unknownFloor);
                }
            }
        }
    }

    private async Task IdleAsync(TimeSpan timeout)
    {
        var wait = _wake.WaitAsync(timeout, _clock.Time, CancellationToken.None);
        Interlocked.Increment(ref _idleWaits);
        await wait;
    }

    private static TimeSpan NextErrorPause(TimeSpan current) =>
        current == TimeSpan.Zero ? MinErrorPause : Min(current * 2, MaxErrorPause);

    private static TimeSpan Min(TimeSpan a, TimeSpan b) => a < b ? a : b;

    private sealed class QueueState(int index, QueueOptions options, long now)
    {
        public int Index { get; } = index;
        public QueueOptions Options { get; } = options;
        public double? Rate { get; } = options.MaxJobsPerSecond;
        public double Burst { get; } = options.MaxJobsPerSecond is { } r ? Math.Max(1.0, r) : 0;
        public double Tokens = options.MaxJobsPerSecond is { } r ? Math.Max(1.0, r) : 0;
        public long LastRefill = now;
        public long RateLimitedUntil;
        public long UnknownJobBackoffUntil;
        public TimeSpan Interval = options.MinPollInterval;
        public long? PollBeforeSlot;
        public int Flags;
        public volatile bool LimitReached; // written by dispatcher, also read by ACK sender

        public void Refill(MonoClock clock, long current)
        {
            if (Rate is not { } rate)
            {
                return;
            }
            var elapsed = clock.Elapsed(LastRefill, current).TotalSeconds;
            if (elapsed > 0)
            {
                Tokens = Math.Min(Burst, Tokens + elapsed * rate);
                LastRefill = current;
            }
        }
    }

    private static partial class Log
    {
        [LoggerMessage(EventId = 2000, EventName = nameof(DequeueFailed), Level = LogLevel.Error,
            Message = "PgBolt: dequeue from queue {Queue} failed; fetching paused for {Pause}.")]
        internal static partial void DequeueFailed(ILogger logger, Exception e, string queue, TimeSpan pause);

        [LoggerMessage(EventId = 2001, EventName = nameof(DequeueTimedOutJobsReleased), Level = LogLevel.Warning,
            Message = "PgBolt: dequeue from queue {Queue} returned {Count} jobs after {Elapsed}, past its timeout {Timeout}; they are released without running.")]
        internal static partial void DequeueTimedOutJobsReleased(ILogger logger, string queue, int count, TimeSpan elapsed, TimeSpan timeout);

        [LoggerMessage(EventId = 2002, EventName = nameof(DispatcherIterationFailed), Level = LogLevel.Critical,
            Message = "PgBolt: dispatcher iteration failed unexpectedly; fetching paused for {Pause}.")]
        internal static partial void DispatcherIterationFailed(ILogger logger, Exception e, TimeSpan pause);

        [LoggerMessage(EventId = 2003, EventName = nameof(WakeupSubscriptionDisposeFailed), Level = LogLevel.Warning,
            Message = "PgBolt: disposing a wakeup subscription failed.")]
        internal static partial void WakeupSubscriptionDisposeFailed(ILogger logger, Exception e);

        [LoggerMessage(EventId = 2004, EventName = nameof(WakeupSubscriptionFailed), Level = LogLevel.Error,
            Message = "PgBolt: wakeup subscription for queue {Queue} failed; the queue is polled without wakeup signals.")]
        internal static partial void WakeupSubscriptionFailed(ILogger logger, Exception e, string queue);

        [LoggerMessage(EventId = 2005, EventName = nameof(StartRollbackSlotReleaseFailed), Level = LogLevel.Error,
            Message = "PgBolt: slot of queue {Queue} was not returned after the failed start of job {JobId}.")]
        internal static partial void StartRollbackSlotReleaseFailed(ILogger logger, Exception releaseError, string queue, Guid jobId);

        [LoggerMessage(EventId = 2006, EventName = nameof(JobStartRolledBack), Level = LogLevel.Warning,
            Message = "PgBolt: job {JobId} of queue {Queue} was not started; its registration is rolled back, the lease will expire.")]
        internal static partial void JobStartRolledBack(ILogger logger, Guid jobId, string queue);
    }
}
