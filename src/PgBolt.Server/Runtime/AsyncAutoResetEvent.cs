using System.Threading.Tasks.Sources;

namespace PgBolt.Server.Runtime;

/// <summary>
/// Lock-free latched auto-reset event (§4.3) for a single waiter at a time (dispatcher loop, resolver loop) and any
/// number of Set callers. Set without a waiter latches until the next WaitAsync (repeats coalesce); Set wakes exactly
/// one waiter. WaitAsync does not throw on timeout: true means signaled (including latch), false means timed out.
/// A second concurrent WaitAsync throws InvalidOperationException.
/// </summary>
/// <remarks>
/// Zero-allocation implementation over <see cref="ManualResetValueTaskSourceCore{TResult}"/>, a reusable
/// <see cref="ITimer"/>, and <see cref="CancellationToken.UnsafeRegister(Action{object?, CancellationToken}, object?)"/>. State is a single <c>int</c>: the low
/// 2 bits store status (<see cref="StatusIdle"/>, <see cref="StatusSignaled"/>, <see cref="StatusWaiting"/>) and the
/// high 30 bits store the wait generation (ABA guard for late timer callbacks).
/// </remarks>
internal sealed class AsyncAutoResetEvent : IValueTaskSource<bool>
{
    private const int StatusMask = 3;
    private const int StatusShift = 2;
    private const int StatusIdle = 0;
    private const int StatusSignaled = 1;
    private const int StatusWaiting = 2;
    private static readonly TimeSpan MaxTimerDue = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    private readonly Lock _timerLock = new();
    private ManualResetValueTaskSourceCore<bool> _core = new() { RunContinuationsAsynchronously = true };
    private int _state;
    private int _generation;
    private int _activeWaitState;
    private CancellationTokenRegistration _ctr;
    private TimeProvider? _timerProvider;
    private MonoClock? _timerClock;
    private ITimer? _timer;
    private long _timerDeadline;
    private int _timerState;
    private bool _timerArmed;

    public void Set()
    {
        var state = Volatile.Read(ref _state);
        while ((state & StatusMask) != StatusSignaled)
        {
            // Idle -> latched; waiting -> idle, and the CAS winner completes it.
            var next = (state & StatusMask) == StatusIdle ? StatusSignaled : StatusIdle;
            var seen = Interlocked.CompareExchange(ref _state, next, state);
            if (seen == state)
            {
                if ((state & StatusMask) == StatusWaiting)
                {
                    _core.SetResult(true);
                }
                return;
            }
            state = seen;
        }
    }

    public ValueTask<bool> WaitAsync(TimeSpan timeout, TimeProvider time, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(time);
        if (timeout != Timeout.InfiniteTimeSpan && (timeout < TimeSpan.Zero || timeout > MaxTimerDue))
        {
            throw new ArgumentOutOfRangeException(nameof(timeout));
        }

        while (true)
        {
            var seen = Volatile.Read(ref _state);
            if ((seen & StatusMask) == StatusSignaled)
            {
                if (Interlocked.CompareExchange(ref _state, StatusIdle, seen) == seen)
                {
                    return ValueTask.FromResult(true);
                }
                continue;
            }
            if ((seen & StatusMask) == StatusWaiting)
            {
                throw new InvalidOperationException("AsyncAutoResetEvent supports a single waiter at a time.");
            }
            if (ct.IsCancellationRequested)
            {
                return ValueTask.FromCanceled<bool>(ct);
            }
            if (timeout == TimeSpan.Zero)
            {
                return ValueTask.FromResult(false);
            }

            var nextGen = unchecked(_generation + 1);
            var waitState = (nextGen << StatusShift) | StatusWaiting;
            if (Interlocked.CompareExchange(ref _state, waitState, seen) == seen)
            {
                _generation = nextGen;
                return WaitCore(waitState, timeout, time, ct);
            }
        }
    }

    public bool GetResult(short token)
    {
        try
        {
            return _core.GetResult(token);
        }
        finally
        {
            CleanupWait();
            _core.Reset();
        }
    }

    public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);

    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(continuation, state, token, flags);

    private ValueTask<bool> WaitCore(int waitState, TimeSpan timeout, TimeProvider time, CancellationToken ct)
    {
        var token = _core.Version;
        Volatile.Write(ref _activeWaitState, waitState);
        if (ct.CanBeCanceled)
        {
            _ctr = ct.UnsafeRegister(static (s, t) => ((AsyncAutoResetEvent)s!).OnCancel(t), this);
        }
        if (timeout != Timeout.InfiniteTimeSpan && Volatile.Read(ref _state) == waitState)
        {
            try
            {
                ArmTimer(time, timeout, waitState);
            }
            catch
            {
                CleanupWait();
                TryRetire(waitState);
                throw;
            }
        }
        return new ValueTask<bool>(this, token);
    }

    private void ArmTimer(TimeProvider time, TimeSpan timeout, int waitState)
    {
        lock (_timerLock)
        {
            if (!ReferenceEquals(time, _timerProvider))
            {
                _timer?.Dispose();
                _timerProvider = time;
                _timerClock = new MonoClock(time);
                var callbackState = new TimerState(this, time);
                _timer = time.CreateTimer(static s =>
                {
                    var ts = (TimerState)s!;
                    ts.Event.OnTimeout(ts.Provider);
                }, callbackState, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            }
            _timerState = waitState;
            _timerDeadline = _timerClock!.Add(_timerClock.Now, timeout);
            _timerArmed = true;
            try
            {
                _timer!.Change(timeout, Timeout.InfiniteTimeSpan);
            }
            catch
            {
                _timerArmed = false;
                throw;
            }
        }
    }

    private void CleanupWait()
    {
        lock (_timerLock)
        {
            if (_timerArmed)
            {
                _timerArmed = false;
                _timer!.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            }
        }
        var ctr = _ctr;
        _ctr = default;
        ctr.Dispose();
    }

    private void OnCancel(CancellationToken ct)
    {
        var waitState = Volatile.Read(ref _activeWaitState);
        if (TryRetire(waitState))
        {
            _core.SetException(new OperationCanceledException(ct));
        }
    }

    private void OnTimeout(TimeProvider provider)
    {
        int waitState;
        lock (_timerLock)
        {
            if (!_timerArmed || !ReferenceEquals(provider, _timerProvider))
            {
                return;
            }
            // Late callback from a previous wait or early OS wakeup: re-arm for the remaining duration.
            var remaining = _timerClock!.Until(_timerDeadline);
            if (remaining > TimeSpan.Zero)
            {
                _timer!.Change(remaining, Timeout.InfiniteTimeSpan);
                return;
            }
            waitState = _timerState;
            _timerArmed = false;
        }
        if (TryRetire(waitState))
        {
            _core.SetResult(false);
        }
    }

    /// <summary>Returns true if this call retired the waiter; false if Set, timeout, or cancellation already claimed it.</summary>
    private bool TryRetire(int waitState) => Interlocked.CompareExchange(ref _state, StatusIdle, waitState) == waitState;

    private sealed class TimerState(AsyncAutoResetEvent @event, TimeProvider provider)
    {
        public AsyncAutoResetEvent Event { get; } = @event;
        public TimeProvider Provider { get; } = provider;
    }
}
