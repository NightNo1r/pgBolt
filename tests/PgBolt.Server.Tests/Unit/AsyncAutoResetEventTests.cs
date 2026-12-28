using Microsoft.Extensions.Time.Testing;
using PgBolt.Server.Runtime;

namespace PgBolt.Server.Tests.Unit;

public sealed class AsyncAutoResetEventTests
{
    private readonly FakeTimeProvider _time = new();
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public void Set_without_waiter_is_latched_until_next_wait()
    {
        var wake = new AsyncAutoResetEvent();
        wake.Set();

        Assert.True(wake.WaitAsync(Timeout.InfiniteTimeSpan, _time, Ct).IsCompletedSuccessfully);
        Assert.False(wake.WaitAsync(Timeout.InfiniteTimeSpan, _time, Ct).IsCompleted);   // auto-reset: латч израсходован
    }

    [Fact]
    public void Repeated_sets_without_waiter_collapse_into_one()
    {
        var wake = new AsyncAutoResetEvent();
        wake.Set();
        wake.Set();

        Assert.True(wake.WaitAsync(TimeSpan.FromSeconds(1), _time, Ct).IsCompletedSuccessfully);
        Assert.False(wake.WaitAsync(TimeSpan.FromSeconds(1), _time, Ct).IsCompleted);
    }

    [Fact]
    public async Task Set_wakes_waiter()
    {
        var wake = new AsyncAutoResetEvent();
        var wait = wake.WaitAsync(Timeout.InfiniteTimeSpan, _time, Ct);
        Assert.False(wait.IsCompleted);

        wake.Set();

        await wait;
        Assert.False(wake.WaitAsync(TimeSpan.FromSeconds(1), _time, Ct).IsCompleted);   // сигнал не остался в латче
    }

    [Fact]
    public async Task Timeout_completes_without_exception()
    {
        var wake = new AsyncAutoResetEvent();
        var wait = wake.WaitAsync(TimeSpan.FromMilliseconds(100), _time, Ct);

        _time.Advance(TimeSpan.FromMilliseconds(99));
        Assert.False(wait.IsCompleted);
        _time.Advance(TimeSpan.FromMilliseconds(1));

        await wait;
    }

    [Fact]
    public async Task Set_after_timed_out_wait_is_not_lost()
    {
        var wake = new AsyncAutoResetEvent();
        var wait = wake.WaitAsync(TimeSpan.FromMilliseconds(10), _time, Ct);
        _time.Advance(TimeSpan.FromMilliseconds(10));
        await wait;

        wake.Set();

        Assert.True(wake.WaitAsync(Timeout.InfiniteTimeSpan, _time, Ct).IsCompletedSuccessfully);
    }

    [Fact]
    public async Task Wait_reports_whether_it_was_set_or_timed_out()   // resolver: проверка работы только после таймера
    {
        var wake = new AsyncAutoResetEvent();
        var timed = wake.WaitAsync(TimeSpan.FromMilliseconds(10), _time, Ct);
        _time.Advance(TimeSpan.FromMilliseconds(10));
        Assert.False(await timed);

        var woken = wake.WaitAsync(Timeout.InfiniteTimeSpan, _time, Ct);
        wake.Set();
        Assert.True(await woken);

        wake.Set();
        Assert.True(await wake.WaitAsync(TimeSpan.Zero, _time, Ct));    // латч
        Assert.False(await wake.WaitAsync(TimeSpan.Zero, _time, Ct));   // нулевой таймаут без латча
    }

    [Fact]
    public async Task Set_after_timeout_is_preserved_in_latch()   // таймаут завершился до Set — сигнал уходит в латч
    {
        var wake = new AsyncAutoResetEvent();
        var wait = wake.WaitAsync(TimeSpan.FromMilliseconds(10), _time, Ct);

        _time.Advance(TimeSpan.FromMilliseconds(10));
        Assert.True(wait.IsCompleted);
        wake.Set();

        Assert.False(await wait);
        Assert.True(await wake.WaitAsync(TimeSpan.Zero, _time, Ct));   // сигнал сохранён в латче
        Assert.False(await wake.WaitAsync(TimeSpan.Zero, _time, Ct));  // латч пуст
    }

    [Fact]
    public async Task Timed_out_waits_free_the_slot()   // простаивающий диспетчер ждёт с таймаутом каждую итерацию
    {
        var wake = new AsyncAutoResetEvent();
        for (var i = 0; i < 100; i++)
        {
            var wait = wake.WaitAsync(TimeSpan.FromMilliseconds(10), _time, Ct);   // занятая ячейка дала бы InvalidOperationException
            _time.Advance(TimeSpan.FromMilliseconds(10));
            Assert.False(await wait);
        }

        wake.Set();
        Assert.True(await wake.WaitAsync(TimeSpan.Zero, _time, Ct));   // сигнал ушёл в латч, а не снятому ожидающему
    }

    [Fact]
    public async Task Cancelled_wait_frees_the_slot()
    {
        var wake = new AsyncAutoResetEvent();
        using var cts = new CancellationTokenSource();
        var wait = wake.WaitAsync(Timeout.InfiniteTimeSpan, _time, cts.Token);

        await cts.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => wait.AsTask());
        var next = wake.WaitAsync(Timeout.InfiniteTimeSpan, _time, Ct);
        wake.Set();
        Assert.True(await next);
    }

    [Fact]
    public async Task Concurrent_second_wait_throws()   // контракт: один ожидающий за раз (цикл диспетчера, цикл resolver'а)
    {
        var wake = new AsyncAutoResetEvent();
        var first = wake.WaitAsync(Timeout.InfiniteTimeSpan, _time, Ct);

        var error = Record.Exception(() => { _ = wake.WaitAsync(Timeout.InfiniteTimeSpan, _time, Ct); });   // синхронно
        Assert.IsType<InvalidOperationException>(error);

        wake.Set();
        Assert.True(await first);
    }

    [Fact]
    public async Task Concurrent_sets_never_lose_a_wakeup()
    {
        var wake = new AsyncAutoResetEvent();
        for (var i = 0; i < 10_000; i++)
        {
            var wait = wake.WaitAsync(Timeout.InfiniteTimeSpan, TimeProvider.System, Ct);
            var sets = Task.WhenAll(Task.Run(wake.Set, Ct), Task.Run(wake.Set, Ct));
            Assert.True(await wait.AsTask().WaitAsync(TimeSpan.FromSeconds(10), Ct));
            await sets;
            await wake.WaitAsync(TimeSpan.Zero, TimeProvider.System, Ct);   // второй Set мог уйти в латч — сбросить
        }
    }

    [Fact]
    public async Task Set_racing_timeout_or_cancel_is_delivered_exactly_once()
    {
        var wake = new AsyncAutoResetEvent();
        for (var i = 0; i < 5_000; i++)
        {
            using var cts = new CancellationTokenSource();
            var wait = wake.WaitAsync(i % 2 == 0 ? TimeSpan.FromTicks(1) : Timeout.InfiniteTimeSpan, TimeProvider.System, cts.Token);
            var set = Task.Run(wake.Set, Ct);
            if (i % 2 == 1)
                await cts.CancelAsync();
            bool delivered;
            try
            {
                delivered = await wait;
            }
            catch (OperationCanceledException)
            {
                delivered = false;
            }
            await set;

            // Сигнал либо получен ожидающим, либо остался в латче — ровно один раз.
            Assert.Equal(!delivered, await wake.WaitAsync(TimeSpan.Zero, TimeProvider.System, Ct));
        }
    }

    [Fact]
    public async Task Set_after_cancel_is_preserved_in_latch()   // отмена завершилась до Set — сигнал уходит в латч
    {
        var wake = new AsyncAutoResetEvent();
        using var cts = new CancellationTokenSource();
        var wait = wake.WaitAsync(Timeout.InfiniteTimeSpan, _time, cts.Token);

        await cts.CancelAsync();
        Assert.True(wait.IsCompleted);
        wake.Set();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => wait.AsTask());
        Assert.True(await wake.WaitAsync(TimeSpan.Zero, _time, Ct));   // сигнал сохранён в латче
    }

    [Fact]
    public async Task Ping_pong_stress_never_loses_wakeup()
    {
        var ping = new AsyncAutoResetEvent();
        var pong = new AsyncAutoResetEvent();
        const int rounds = 5_000;

        var responder = Task.Run(async () =>
        {
            for (var i = 0; i < rounds; i++)
            {
                Assert.True(await ping.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, Ct));
                pong.Set();
            }
        }, Ct);

        for (var i = 0; i < rounds; i++)
        {
            ping.Set();
            Assert.True(await pong.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, Ct));
        }

        await responder;
    }

    [Fact]
    public void Wait_with_synchronization_context_posts_continuation()
    {
        var wake = new AsyncAutoResetEvent();
        var context = new QueueSynchronizationContext();
        var previous = SynchronizationContext.Current;
        var continued = false;
        var result = false;
        SynchronizationContext.SetSynchronizationContext(context);
        try
        {
            var wait = wake.WaitAsync(Timeout.InfiniteTimeSpan, _time, Ct);
            var awaiter = wait.GetAwaiter();
            awaiter.OnCompleted(() =>
            {
                result = awaiter.GetResult();
                continued = true;
            });
            wake.Set();
            Assert.False(continued);
            context.RunAll();
            Assert.True(continued);
            Assert.True(result);
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(previous);
        }
    }

    private sealed class QueueSynchronizationContext : SynchronizationContext
    {
        private readonly Queue<(SendOrPostCallback Callback, object? State)> _posted = new();

        public override void Post(SendOrPostCallback d, object? state)
        {
            lock (_posted)
                _posted.Enqueue((d, state));
        }

        public void RunAll()
        {
            while (true)
            {
                (SendOrPostCallback Callback, object? State) next;
                lock (_posted)
                {
                    if (!_posted.TryDequeue(out next))
                        return;
                }
                next.Callback(next.State);
            }
        }
    }

    [Fact]
    public void Zero_timeout_returns_immediately()
    {
        var wake = new AsyncAutoResetEvent();
        Assert.True(wake.WaitAsync(TimeSpan.Zero, _time, Ct).IsCompletedSuccessfully);
    }

    [Fact]
    public async Task Stale_timer_callback_does_not_timeout_next_wait()
    {
        var provider = new ManualTimerProvider();
        var wake = new AsyncAutoResetEvent();

        // Wait #1 arms for 10 ms and completes via Set before the queued callback executes.
        var wait1 = wake.WaitAsync(TimeSpan.FromMilliseconds(10), provider, Ct);
        var staleCallback = provider.LastTimer!.CaptureCallback();
        wake.Set();
        Assert.True(await wait1);

        // Wait #2 arms for 30 s; stale callback fires at t = 10 ms.
        var wait2 = wake.WaitAsync(TimeSpan.FromSeconds(30), provider, Ct);
        provider.Advance(TimeSpan.FromMilliseconds(10));
        staleCallback();

        Assert.False(wait2.IsCompleted);
        Assert.Equal(TimeSpan.FromSeconds(29.99), provider.LastTimer.LastDueTime);

        // Actual deadline expires -> Wait #2 times out cleanly.
        provider.Advance(TimeSpan.FromSeconds(29.99));
        provider.LastTimer.Fire();
        Assert.False(await wait2);
    }

    [Fact]
    public async Task Stale_timer_callback_from_previous_provider_is_ignored()
    {
        var provider1 = new ManualTimerProvider();
        var provider2 = new ManualTimerProvider();
        var wake = new AsyncAutoResetEvent();

        var wait1 = wake.WaitAsync(TimeSpan.FromMilliseconds(10), provider1, Ct);
        var oldCallback = provider1.LastTimer!.CaptureCallback();
        wake.Set();
        Assert.True(await wait1);

        var wait2 = wake.WaitAsync(TimeSpan.FromSeconds(30), provider2, Ct);
        provider1.Advance(TimeSpan.FromSeconds(60));
        oldCallback();

        Assert.False(wait2.IsCompleted);

        provider2.Advance(TimeSpan.FromSeconds(30));
        provider2.LastTimer!.Fire();
        Assert.False(await wait2);
    }

    [Fact]
    public async Task Invalid_arguments_do_not_wedge_event()
    {
        var wake = new AsyncAutoResetEvent();

        Assert.Throws<ArgumentNullException>(() => { _ = wake.WaitAsync(TimeSpan.FromSeconds(1), null!, Ct); });
        Assert.Throws<ArgumentOutOfRangeException>(() => { _ = wake.WaitAsync(TimeSpan.FromMilliseconds(-2), _time, Ct); });
        Assert.Throws<ArgumentOutOfRangeException>(() => { _ = wake.WaitAsync(TimeSpan.FromDays(60), _time, Ct); });

        var wait = wake.WaitAsync(TimeSpan.FromSeconds(1), _time, Ct);
        wake.Set();
        Assert.True(await wait);
    }

    private sealed class ManualTimerProvider : TimeProvider
    {
        private long _timestamp;

        public ManualTimer? LastTimer { get; private set; }

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => _timestamp;

        public void Advance(TimeSpan delta) => _timestamp += delta.Ticks;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            LastTimer = new ManualTimer(callback, state);
            return LastTimer;
        }
    }

    private sealed class ManualTimer(TimerCallback callback, object? state) : ITimer
    {
        public TimeSpan LastDueTime { get; private set; }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            LastDueTime = dueTime;
            return true;
        }

        public Action CaptureCallback() => () => callback(state);

        public void Fire() => callback(state);

        public void Dispose() { }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
