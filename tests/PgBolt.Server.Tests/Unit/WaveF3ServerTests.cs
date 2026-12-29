using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text.Json.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using PgBolt.Postgres;
using PgBolt.Postgres.Client;
using PgBolt.Postgres.Diagnostics;
using PgBolt.Postgres.Hosting;
using PgBolt.Postgres.Jobs;
using PgBolt.Postgres.Storage;
using PgBolt.Server.Runtime;
using PgBolt.Server.Tests.Fakes;
using PgBolt.Testing;
using I = PgBolt.PgBoltDiagnostics.Instruments;

namespace PgBolt.Server.Tests.Unit;

[Collection(TelemetryCollection.Name)]
public sealed partial class WaveF3ServerTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public sealed record SimpleArgs(string Value);
    public sealed record SecretArgs(string Value);
    public sealed record CompositeArgs(string Value);
    public sealed record TimedArgs(string Value);
    public sealed record BaggageArgs(string Value);

    [JsonSerializable(typeof(SimpleArgs))]
    [JsonSerializable(typeof(SecretArgs))]
    [JsonSerializable(typeof(CompositeArgs))]
    [JsonSerializable(typeof(TimedArgs))]
    [JsonSerializable(typeof(BaggageArgs))]
    internal sealed partial class WaveF3Json : JsonSerializerContext;

    public sealed class DelegateJob<TArgs>(Func<CancellationToken, Task> run) : IJob<TArgs>
    {
        public Task ExecuteAsync(TArgs args, JobContext context, CancellationToken cancellationToken) => run(cancellationToken);
    }

    private sealed class TelemetryScope : IDisposable
    {
        public MonoClock Clock { get; }
        public PgBoltInstrumentation Inst { get; }
        public ClusterQueueStats Cluster { get; }
        public ClusterTableStats Tables { get; }
        public PgBoltMetrics Metrics { get; }

        public TelemetryScope(TimeProvider time, PgBoltProcessingOptions? processing = null)
        {
            processing ??= new PgBoltProcessingOptions();
            Clock = new MonoClock(time);
            Inst = TestTelemetry.Instrumentation(time);
            Cluster = new ClusterQueueStats(Clock, processing);
            Tables = new ClusterTableStats(Clock, processing);
            Metrics = TestTelemetry.Metrics(Inst, Cluster, Tables);
        }

        public void Dispose() => Inst.Dispose();
    }

    private static JobRegistry CreateRegistry<TArgs>(string jobType,
        System.Text.Json.Serialization.Metadata.JsonTypeInfo<TArgs> jsonInfo,
        Func<CancellationToken, Task> run,
        IServiceCollection services)
    {
        services.AddSingleton(new DelegateJob<TArgs>(run));
        var registry = new JobRegistry();
        new JobsBuilder(services, registry).AddExecutor<TArgs, DelegateJob<TArgs>>(
            new JobDescriptor(jobType, "q", 3, 0, null), jsonInfo);
        return registry;
    }

    // Item 1: PartitionDaysAhead = 1 healthy + non-owner pod clears missing status + TTL expiry
    [Fact]
    public async Task WorkerHealthCheck_with_PartitionDaysAhead_1_reports_Healthy()
    {
        var time = new FakeTimeProvider();
        var processing = new PgBoltProcessingOptions { RunMaintenance = true };
        var core = new PgBoltOptions { PartitionDaysAhead = 1 };
        using var t = new TelemetryScope(time, processing);
        var services = new ServiceCollection()
            .AddSingleton<TimeProvider>(time)
            .AddSingleton<IServerStore>(new FakeServerStore())
            .AddSingleton(new JobRegistry())
            .AddSingleton<IWakeupSignal>(new InProcessWakeupSignal())
            .AddSingleton(t.Clock)
            .AddSingleton(core)
            .AddSingleton(processing)
            .AddSingleton(t.Cluster)
            .AddSingleton(t.Tables)
            .AddSingleton(t.Metrics)
            .AddSingleton(t.Inst)
            .AddSingleton<IPgBoltMaintenance>(new FakeMaintenance())
            .BuildServiceProvider();

        var service = new PgBoltProcessingService(services, _ => Task.CompletedTask);
        var health = new PgBoltWorkerHealthCheck(service, t.Metrics, t.Cluster, processing, core);

        await service.StartAsync(Ct);
        try
        {
            t.Metrics.SetPartitionsStatus(todayPresent: true, horizonDays: 1);
            var result = await health.CheckHealthAsync(new HealthCheckContext(), Ct);
            Assert.Equal(HealthStatus.Healthy, result.Status);

            t.Metrics.SetPartitionsStatus(todayPresent: true, horizonDays: 0);
            Assert.Equal(HealthStatus.Degraded, (await health.CheckHealthAsync(new HealthCheckContext(), Ct)).Status);
        }
        finally
        {
            await service.StopAsync(Ct);
        }
    }

    [Fact]
    public async Task Non_owner_pod_clears_today_partitions_missing_when_other_pod_owns_claim()
    {
        var time = new FakeTimeProvider();
        var processing = new PgBoltProcessingOptions { RunMaintenance = true, PartitionsInterval = TimeSpan.FromHours(1) };
        using var t = new TelemetryScope(time, processing);
        var store = new FakeServerStore
        {
            OnClaim = (_, _, _) => Task.FromResult<DateTime?>(null),
        };
        var maintenance = new ProcessingMaintenance(
            store, new InProcessWakeupSignal(), processing, new FakeMaintenance(), new PgBoltOptions(),
            t.Clock, NullLogger.Instance, t.Metrics, t.Cluster, t.Tables);

        t.Metrics.SetPartitionsStatus(todayPresent: false, horizonDays: 0);
        Assert.True(t.Metrics.TodayPartitionsMissing);

        time.Advance(ProcessingMaintenance.HousekeepingRetryDelay);
        await maintenance.HousekeepingOnceAsync(Ct);

        Assert.False(t.Metrics.TodayPartitionsMissing);
        Assert.Null(t.Metrics.PartitionsHorizonDays);
    }

    [Fact]
    public async Task Missed_claim_within_retry_delay_keeps_today_partitions_missing()
    {
        var time = new FakeTimeProvider();
        var processing = new PgBoltProcessingOptions { RunMaintenance = true, PartitionsInterval = TimeSpan.FromHours(1) };
        using var t = new TelemetryScope(time, processing);
        var store = new FakeServerStore
        {
            OnClaim = (_, _, _) => Task.FromResult<DateTime?>(null),
        };
        var maintenance = new ProcessingMaintenance(
            store, new InProcessWakeupSignal(), processing, new FakeMaintenance(), new PgBoltOptions(),
            t.Clock, NullLogger.Instance, t.Metrics, t.Cluster, t.Tables);

        t.Metrics.SetPartitionsStatus(todayPresent: false, horizonDays: 0);
        Assert.True(t.Metrics.TodayPartitionsMissing);

        time.Advance(ProcessingMaintenance.HousekeepingRetryDelay - TimeSpan.FromSeconds(1));
        await maintenance.HousekeepingOnceAsync(Ct);

        Assert.True(t.Metrics.TodayPartitionsMissing);
        Assert.Equal(0, t.Metrics.PartitionsHorizonDays);
    }

    [Fact]
    public void Partitions_and_retention_metrics_expire_after_ttl()
    {
        var time = new FakeTimeProvider();
        var processing = new PgBoltProcessingOptions
        {
            PartitionsInterval = TimeSpan.FromHours(1),
            RetentionInterval = TimeSpan.FromHours(1),
        };
        using var t = new TelemetryScope(time, processing);
        using var _ = t.Metrics.RegisterServer("s1", new SlotAllocator(1, new PgBoltServerOptions().Queue("q").Queues), 1, ["q"],
            () => QueueSettingsSnapshot.Empty);

        t.Metrics.SetPartitionsStatus(todayPresent: false, horizonDays: 0);
        t.Metrics.SetRetentionPartitions(10, 2);
        Assert.True(t.Metrics.TodayPartitionsMissing);
        Assert.Equal(0, t.Metrics.PartitionsHorizonDays);

        time.Advance(TimeSpan.FromHours(2) + TimeSpan.FromSeconds(1));

        Assert.False(t.Metrics.TodayPartitionsMissing);
        Assert.Null(t.Metrics.PartitionsHorizonDays);
        using var attached = new MetricCollector<int>(t.Inst.Meter, I.RetentionAttachedPartitions);
        using var pinned = new MetricCollector<int>(t.Inst.Meter, I.RetentionPinnedPartitions);
        attached.RecordObservableInstruments();
        pinned.RecordObservableInstruments();
        Assert.Empty(attached.GetMeasurementSnapshot());
        Assert.Empty(pinned.GetMeasurementSnapshot());
    }

    // Item 2: Multiple IJobArgsRedactor registrations + redacted exception logging
    private sealed class ReplacingRedactor(string target, string replacement) : IJobArgsRedactor
    {
        public string RedactArgs(string jobType, string argsJson) => argsJson.Replace(target, replacement, StringComparison.Ordinal);
        public string RedactException(string jobType, string messageOrStackTrace) =>
            messageOrStackTrace.Replace(target, replacement, StringComparison.Ordinal);
    }

    private sealed class ThrowingRedactor : IJobArgsRedactor
    {
        public string RedactArgs(string jobType, string argsJson) => throw new InvalidOperationException("redactor boom");
        public string RedactException(string jobType, string messageOrStackTrace) => throw new InvalidOperationException("redactor boom");
    }

    [Fact]
    public async Task ProcessingService_applies_multiple_redactors_in_order_and_logs_do_not_leak()
    {
        var time = new FakeTimeProvider();
        using var t = new TelemetryScope(time);
        var logs = new ListLogger();
        var services = new ServiceCollection();
        var registry = CreateRegistry("secret.job", WaveF3Json.Default.SecretArgs,
            _ => throw new InvalidOperationException("secret-A and secret-B"), services);
        var store = new FakeServerStore();
        var failedMessage = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        store.OnRetry = (_, _, _) => Task.FromResult(FailOutcome.Retried);

        services
            .AddSingleton<TimeProvider>(time)
            .AddSingleton<ILoggerFactory>(logs)
            .AddSingleton<IServerStore>(store)
            .AddSingleton(registry)
            .AddSingleton<IWakeupSignal>(new InProcessWakeupSignal())
            .AddSingleton(t.Clock)
            .AddSingleton(new PgBoltOptions())
            .AddSingleton(new PgBoltProcessingOptions { RunMaintenance = false, RunScheduler = false })
            .AddSingleton(t.Cluster)
            .AddSingleton(t.Tables)
            .AddSingleton(t.Metrics)
            .AddSingleton(t.Inst)
            .AddSingleton<IPgBoltMaintenance>(new FakeMaintenance())
            .AddSingleton(new ServerDefinition("s1", new PgBoltServerOptions { Workers = 1 }.Queue("q")))
            .AddSingleton<IJobArgsRedactor>(new ReplacingRedactor("secret-A", "[A]"))
            .AddSingleton<IJobArgsRedactor>(new ReplacingRedactor("secret-B", "[B]"))
            .AddSingleton(sp => new QueueSettingsCache(sp.GetRequiredService<IServerStore>(),
                sp.GetRequiredService<PgBoltProcessingOptions>(), t.Clock, NullLogger.Instance, t.Metrics));

        Activity? captured = null;
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == PgBoltDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => captured = activity,
        };
        ActivitySource.AddActivityListener(listener);

        var served = 0;
        store.OnDequeue = (_, _, _) =>
        {
            if (Interlocked.Exchange(ref served, 1) == 0)
            {
                return Task.FromResult<IReadOnlyList<LeasedJob>>([Leased.Job(type: "secret.job", args: """{"Value":"ok"}""")]);
            }
            return Task.FromResult<IReadOnlyList<LeasedJob>>([]);
        };
        store.OnRetry = (_, _, _) =>
        {
            var retryCall = store.CallsOf("Retry").Last();
            failedMessage.TrySetResult((((TimeSpan, JobEventKind, string?))retryCall.Detail!).Item3);
            return Task.FromResult(FailOutcome.Retried);
        };

        await using var provider = services.BuildServiceProvider();
        var service = new PgBoltProcessingService(provider, _ => Task.CompletedTask);
        await service.StartAsync(Ct);
        try
        {
            var msg = await failedMessage.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);
            Assert.Equal("[A] and [B]", msg);

            await Eventually.True(() => captured is not null, "span stopped");
            var exEvent = Assert.Single(captured!.Events, e => e.Name == "exception");
            Assert.Equal("[A] and [B]", exEvent.Tags.First(x => x.Key == "exception.message").Value);

            var warningLogs = logs.Entries.Where(e => e.Level >= LogLevel.Warning).ToList();
            Assert.NotEmpty(warningLogs);
            foreach (var entry in warningLogs)
            {
                Assert.DoesNotContain("secret-A", entry.Exception?.Message ?? string.Empty);
                Assert.DoesNotContain("secret-B", entry.Exception?.Message ?? string.Empty);
                Assert.DoesNotContain("secret-A", entry.Exception?.ToString() ?? string.Empty);
                Assert.DoesNotContain("secret-B", entry.Exception?.ToString() ?? string.Empty);
            }
        }
        finally
        {
            await service.StopAsync(Ct);
        }
    }

    [Fact]
    public async Task Composite_redactor_fails_closed_when_any_redactor_throws()
    {
        var time = new FakeTimeProvider();
        using var t = new TelemetryScope(time);
        var services = new ServiceCollection();
        var registry = CreateRegistry("composite.job", WaveF3Json.Default.CompositeArgs,
            _ => throw new InvalidOperationException("top-secret-token"), services);
        var store = new FakeServerStore();
        var failedMessage = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);

        var served = 0;
        store.OnDequeue = (_, _, _) => Task.FromResult<IReadOnlyList<LeasedJob>>(
            Interlocked.Exchange(ref served, 1) == 0 ? [Leased.Job(type: "composite.job", args: """{"Value":"ok"}""")] : []);
        store.OnRetry = (_, _, _) =>
        {
            var retryCall = store.CallsOf("Retry").Last();
            failedMessage.TrySetResult((((TimeSpan, JobEventKind, string?))retryCall.Detail!).Item3);
            return Task.FromResult(FailOutcome.Retried);
        };

        services
            .AddSingleton<TimeProvider>(time)
            .AddSingleton<IServerStore>(store)
            .AddSingleton(registry)
            .AddSingleton<IWakeupSignal>(new InProcessWakeupSignal())
            .AddSingleton(t.Clock)
            .AddSingleton(new PgBoltOptions())
            .AddSingleton(new PgBoltProcessingOptions { RunMaintenance = false, RunScheduler = false })
            .AddSingleton(t.Cluster)
            .AddSingleton(t.Tables)
            .AddSingleton(t.Metrics)
            .AddSingleton(t.Inst)
            .AddSingleton<IPgBoltMaintenance>(new FakeMaintenance())
            .AddSingleton(new ServerDefinition("s1", new PgBoltServerOptions { Workers = 1 }.Queue("q")))
            .AddSingleton<IJobArgsRedactor>(new ReplacingRedactor("top", "masked"))
            .AddSingleton<IJobArgsRedactor>(new ThrowingRedactor())
            .AddSingleton(sp => new QueueSettingsCache(sp.GetRequiredService<IServerStore>(),
                sp.GetRequiredService<PgBoltProcessingOptions>(), t.Clock, NullLogger.Instance, t.Metrics));

        await using var provider = services.BuildServiceProvider();
        var service = new PgBoltProcessingService(provider, _ => Task.CompletedTask);
        await service.StartAsync(Ct);
        try
        {
            var msg = await failedMessage.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);
            Assert.Equal("[REDACTED]", msg);
        }
        finally
        {
            await service.StopAsync(Ct);
        }
    }

    // Item 3: LeaseKeeper broadcast cancel via InProcessCancelSignal
    [Fact]
    public async Task LeaseKeeper_cancels_via_InProcessCancelSignal_broadcast_and_disposes_on_stop()
    {
        var time = new FakeTimeProvider();
        using var t = new TelemetryScope(time);
        var signal = new InProcessCancelSignal();
        var options = new PgBoltServerOptions().Queue("q");
        var keeper = new LeaseKeeper(new ServerRegistration(Guid.NewGuid(), "s", "h", ["q"], 1), new FakeServerStore(),
            new ExecutionTable(), options, t.Clock, NullLogger.Instance, () => { }, t.Metrics, signal);
        keeper.Start();

        var job1 = Leased.Job();
        var job2 = Leased.Job();
        var e1 = keeper.Register(job1, "q", t.Clock.Add(t.Clock.Now, TimeSpan.FromMinutes(1)));
        var e2 = keeper.Register(job2, "q", t.Clock.Add(t.Clock.Now, TimeSpan.FromMinutes(1)));

        signal.Signal(job1.Id, "stop-one");
        Assert.Equal(CancelReason.CancelRequested, e1.FirstReason);
        Assert.Equal("stop-one", e1.CancelReasonMessage);
        Assert.Equal(CancelReason.None, e2.FirstReason);

        await keeper.StopAsync();

        signal.Signal(job2.Id, "after-stop");
        Assert.Equal(CancelReason.None, e2.FirstReason);
    }

    [Fact]
    public async Task LeaseKeeper_Register_after_StopAsync_does_not_resubscribe_broadcast_cancel()
    {
        var time = new FakeTimeProvider();
        using var t = new TelemetryScope(time);
        var signal = new InProcessCancelSignal();
        var options = new PgBoltServerOptions().Queue("q");
        var keeper = new LeaseKeeper(new ServerRegistration(Guid.NewGuid(), "s", "h", ["q"], 1), new FakeServerStore(),
            new ExecutionTable(), options, t.Clock, NullLogger.Instance, () => { }, t.Metrics, signal);
        keeper.Start();
        await keeper.StopAsync();

        var job = Leased.Job();
        var execution = keeper.Register(job, "q", t.Clock.Add(t.Clock.Now, TimeSpan.FromMinutes(1)));

        signal.Signal(job.Id, "after-stop-register");
        Assert.Equal(CancelReason.None, execution.FirstReason);
    }

    [Fact]
    public async Task LeaseKeeper_broadcast_cancel_cancels_all_leases_for_same_job_id()
    {
        var time = new FakeTimeProvider();
        using var t = new TelemetryScope(time);
        var signal = new InProcessCancelSignal();
        var options = new PgBoltServerOptions().Queue("q");
        var keeper = new LeaseKeeper(new ServerRegistration(Guid.NewGuid(), "s", "h", ["q"], 2), new FakeServerStore(),
            new ExecutionTable(), options, t.Clock, NullLogger.Instance, () => { }, t.Metrics, signal);
        keeper.Start();
        try
        {
            var jobId = Guid.NewGuid();
            var staleLease = Leased.Job() with { Id = jobId };
            var activeLease = Leased.Job() with { Id = jobId };
            var e1 = keeper.Register(staleLease, "q", t.Clock.Add(t.Clock.Now, TimeSpan.FromMinutes(1)));
            var e2 = keeper.Register(activeLease, "q", t.Clock.Add(t.Clock.Now, TimeSpan.FromMinutes(1)));

            signal.Signal(jobId, "cancel-both");

            Assert.Equal(CancelReason.CancelRequested, e1.FirstReason);
            Assert.Equal("cancel-both", e1.CancelReasonMessage);
            Assert.Equal(CancelReason.CancelRequested, e2.FirstReason);
            Assert.Equal("cancel-both", e2.CancelReasonMessage);
        }
        finally
        {
            await keeper.StopAsync();
        }
    }

    // Item 6: IsTransientStartupError includes PostgresException.IsTransient
    [Theory]
    [InlineData("40P01")]
    [InlineData("40001")]
    [InlineData("57P01")]
    public async Task ProcessingService_retries_transient_PostgresException(string sqlState)
    {
        var time = new FakeTimeProvider();
        var processing = new PgBoltProcessingOptions { RunMaintenance = false, RunScheduler = false };
        using var t = new TelemetryScope(time, processing);
        var attempts = 0;
        var store = new FakeServerStore
        {
            OnRegisterServer = (_, _) =>
            {
                if (++attempts < 2)
                {
                    throw new PostgresException("transient", "ERROR", "ERROR", sqlState);
                }
                return Task.CompletedTask;
            },
        };
        var core = new PgBoltOptions
        {
            StartupRetryAttempts = 3,
            StartupRetryBaseDelay = TimeSpan.FromMilliseconds(5),
            StartupRetryMaxDelay = TimeSpan.FromMilliseconds(10),
        };
        var services = new ServiceCollection()
            .AddSingleton<TimeProvider>(time)
            .AddSingleton<IServerStore>(store)
            .AddSingleton(new JobRegistry())
            .AddSingleton<IWakeupSignal>(new InProcessWakeupSignal())
            .AddSingleton(t.Clock)
            .AddSingleton(core)
            .AddSingleton(processing)
            .AddSingleton(t.Cluster)
            .AddSingleton(t.Tables)
            .AddSingleton(t.Metrics)
            .AddSingleton(t.Inst)
            .AddSingleton<IPgBoltMaintenance>(new FakeMaintenance())
            .AddSingleton(new ServerDefinition("s1", new PgBoltServerOptions().Queue("q")))
            .AddSingleton(sp => new QueueSettingsCache(sp.GetRequiredService<IServerStore>(), processing, t.Clock,
                NullLogger.Instance, t.Metrics))
            .BuildServiceProvider();

        var service = new PgBoltProcessingService(services, _ => Task.CompletedTask);
        var startTask = service.StartAsync(Ct);
        for (var i = 0; i < 5 && !startTask.IsCompleted; i++)
        {
            time.Advance(TimeSpan.FromMilliseconds(20));
            await Task.Delay(10, Ct);
        }
        await startTask.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        Assert.Equal(2, attempts);
        await service.StopAsync(Ct);
    }

    // Item 7: Execution.Cancel observes faulted callbacks and publishes CancelReasonMessage before FirstReason
    [Fact]
    public async Task Execution_Cancel_observes_throwing_callback_and_publishes_reason_first()
    {
        var execution = new Execution(Leased.Job(), "q", 1000, ExecutionState.Running);
        var observed = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        execution.AttachCancelErrorCallback((_, ex) => observed.TrySetResult(ex));

        var boom = new InvalidOperationException("callback boom");
        execution.Token.Register(() => throw boom);

        Assert.True(execution.Cancel(CancelReason.CancelRequested, "cancel-msg"));
        Assert.Equal(CancelReason.CancelRequested, execution.FirstReason);
        Assert.Equal("cancel-msg", execution.CancelReasonMessage);

        var caught = await observed.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        var aggregate = Assert.IsType<AggregateException>(caught);
        Assert.Same(boom, aggregate.InnerException);
    }

    // Item 8 & 9: CompletionSink ack batch cap + coalescing + HasCooldown + single _onLeaseFreed per queue
    [Fact]
    public async Task CompletionSink_caps_concurrent_ack_batches_and_notifies_once_per_queue()
    {
        var time = new FakeTimeProvider();
        using var t = new TelemetryScope(time);
        var active = 0;
        var maxSeen = 0;
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstBatchStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var store = new FakeServerStore
        {
            OnAck = async (leases, _) =>
            {
                var now = Interlocked.Increment(ref active);
                while (true)
                {
                    var prev = Volatile.Read(ref maxSeen);
                    if (now <= prev || Interlocked.CompareExchange(ref maxSeen, now, prev) == prev)
                    {
                        break;
                    }
                }
                firstBatchStarted.TrySetResult();
                await gate.Task;
                Interlocked.Decrement(ref active);
                return [.. leases.Select(l => l.JobId)];
            },
        };
        var freed = new ConcurrentQueue<string>();
        var options = new PgBoltServerOptions
        {
            MaxConcurrentOutcomeSends = 2, // MaxConcurrentAckSends = 1
            AckBatchSize = 2,
            AckFlushInterval = TimeSpan.FromMinutes(1),
        }.Queue("q1").Queue("q2");
        var table = new ExecutionTable();
        var sink = new CompletionSink(Guid.NewGuid(), store, table, options, t.Clock, NullLogger.Instance,
            new OutcomeStats(time), t.Metrics, q => freed.Enqueue(q));
        Assert.Equal(1, sink.MaxConcurrentAckSends);
        sink.Start();

        var j1 = Leased.Job() with { HasCooldown = true };
        var j2 = Leased.Job() with { HasCooldown = false };
        var e1 = new Execution(j1, "q1", t.Clock.Add(t.Clock.Now, TimeSpan.FromMinutes(1)), ExecutionState.Running);
        var e2 = new Execution(j2, "q1", t.Clock.Add(t.Clock.Now, TimeSpan.FromMinutes(1)), ExecutionState.Running);
        var e3 = new Execution(Leased.Job(), "q2", t.Clock.Add(t.Clock.Now, TimeSpan.FromMinutes(1)), ExecutionState.Running);
        var e4 = new Execution(Leased.Job(), "q2", t.Clock.Add(t.Clock.Now, TimeSpan.FromMinutes(1)), ExecutionState.Running);
        table.Add(e1);
        table.Add(e2);
        table.Add(e3);
        table.Add(e4);

        Assert.True(e1.Lease.HasCooldown);
        Assert.False(e2.Lease.HasCooldown);

        sink.Complete(e1, JobOutcome.Ack.Instance);
        sink.Complete(e2, JobOutcome.Ack.Instance);
        await firstBatchStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);

        // Enqueue second batch while first is in flight: must wait behind cap.
        sink.Complete(e3, JobOutcome.Ack.Instance);
        sink.Complete(e4, JobOutcome.Ack.Instance);
        await Task.Delay(30, Ct);
        Assert.Equal(1, Volatile.Read(ref maxSeen));

        gate.SetResult();
        await sink.StopAsync(Ct);

        Assert.Equal(1, Volatile.Read(ref maxSeen));
        Assert.Equal(2, freed.Count); // once for q1, once for q2
        Assert.Contains("q1", freed);
        Assert.Contains("q2", freed);
        var firstAck = (LeaseRef[])store.CallsOf("Ack").First().Detail!;
        Assert.True(firstAck[0].HasCooldown);
        Assert.False(firstAck[1].HasCooldown);
    }

    // Item 10: Pooled FilterCursor for ordered filters
    [Fact]
    public async Task FilterPipeline_ordered_filters_pool_safely_across_runs_and_errors()
    {
        var log = new List<string>();
        var throwOnce = false;
        await using var s2 = new ServiceCollection()
            .AddScoped(_ => new OrderedA(log))
            .AddScoped(_ => new OrderedB(log, () => throwOnce))
            .BuildServiceProvider();
        var p2 = new FilterPipeline([typeof(OrderedA), typeof(OrderedB)]);
        var ctx = new JobExecutingContext(
            new JobContext(new JobId(Guid.NewGuid()), "t", 1, 3, null, null, NullLogger.Instance, null, null, null),
            s2, ReadOnlyMemory<byte>.Empty, CancellationToken.None, "q", new JobDescriptor("t", "q", 3, 0, null));

        await p2.InvokeAsync(ctx, () => { log.Add("run1"); return ValueTask.CompletedTask; });
        Assert.Equal(["B", "A", "run1"], log);

        log.Clear();
        throwOnce = true;
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await p2.InvokeAsync(ctx, async () => { await Task.Yield(); log.Add("run2"); }));
        Assert.Equal(["B", "A", "run2"], log);

        log.Clear();
        throwOnce = false;
        await p2.InvokeAsync(ctx, () => { log.Add("run3"); return ValueTask.CompletedTask; });
        Assert.Equal(["B", "A", "run3"], log);
    }

    private sealed class OrderedA(List<string> log) : IJobFilter, IOrderedJobFilter
    {
        public int Order => 10;
        public ValueTask InvokeAsync(JobExecutingContext context, JobExecutionDelegate next)
        {
            log.Add("A");
            return next();
        }
    }

    private sealed class OrderedB(List<string> log, Func<bool> shouldThrow) : IJobFilter, IOrderedJobFilter
    {
        public int Order => 5;
        public async ValueTask InvokeAsync(JobExecutingContext context, JobExecutionDelegate next)
        {
            log.Add("B");
            await next();
            if (shouldThrow())
            {
                throw new InvalidOperationException("ordered boom");
            }
        }
    }

    // Item 11: LeaseKeeper coalesced timeout
    [Fact]
    public async Task LeaseKeeper_coalesces_job_timeout_onto_deadline_timer()
    {
        var time = new FakeTimeProvider();
        using var t = new TelemetryScope(time);
        var services = new ServiceCollection();
        var registry = CreateRegistry("timed.job", WaveF3Json.Default.TimedArgs,
            async ct => await Task.Delay(Timeout.InfiniteTimeSpan, ct), services);
        await using var provider = services.BuildServiceProvider();
        var options = new PgBoltServerOptions
        {
            LeaseDuration = TimeSpan.FromMinutes(1),
            HeartbeatInterval = TimeSpan.FromSeconds(15),
            DefaultJobTimeout = TimeSpan.FromSeconds(5),
        }.Queue("q");
        var keeper = new LeaseKeeper(new ServerRegistration(Guid.NewGuid(), "s", "h", ["q"], 1), new FakeServerStore(),
            new ExecutionTable(), options, t.Clock, NullLogger.Instance, () => { }, t.Metrics);
        keeper.Start();
        try
        {
            var execution = keeper.Register(Leased.Job(type: "timed.job", args: """{"Value":"x"}"""), "q",
                t.Clock.Add(t.Clock.Now, TimeSpan.FromMinutes(1)));
            var runner = new JobRunner(registry, provider.GetRequiredService<IServiceScopeFactory>(), new FilterPipeline([]),
                new RetryDecider(RetryPolicy.Default, NullLogger.Instance), options, t.Clock, NullLoggerFactory.Instance,
                t.Metrics, "s");

            var runTask = runner.RunAsync(execution, CancellationToken.None);
            time.Advance(TimeSpan.FromSeconds(5));
            var outcome = await runTask.WaitAsync(TimeSpan.FromSeconds(5), Ct);

            Assert.Equal(CancelReason.Timeout, execution.FirstReason);
            Assert.IsType<JobOutcome.Retry>(outcome);
            Assert.Equal(long.MaxValue, execution.TimeoutDeadline);
        }
        finally
        {
            await keeper.StopAsync();
        }
    }

    // Item 12: Health check startup grace, non-maintenance stale check, pending_outcomes, ignored cancellations
    [Fact]
    public async Task WorkerHealthCheck_respects_startup_grace_and_non_maintenance_stale_check()
    {
        var time = new FakeTimeProvider();
        var processing = new PgBoltProcessingOptions
        {
            RunMaintenance = false,
            RunScheduler = false,
            StatsSnapshotInterval = TimeSpan.FromSeconds(10),
        };
        using var t = new TelemetryScope(time, processing);
        var store = new FakeServerStore
        {
            OnReadQueueStats = _ => Task.FromException<QueueStatsSnapshot>(new IOException("stats down")),
        };
        var services = new ServiceCollection()
            .AddSingleton<TimeProvider>(time)
            .AddSingleton<IServerStore>(store)
            .AddSingleton(new JobRegistry())
            .AddSingleton<IWakeupSignal>(new InProcessWakeupSignal())
            .AddSingleton(t.Clock)
            .AddSingleton(new PgBoltOptions())
            .AddSingleton(processing)
            .AddSingleton(t.Cluster)
            .AddSingleton(t.Tables)
            .AddSingleton(t.Metrics)
            .AddSingleton(t.Inst)
            .AddSingleton<IPgBoltMaintenance>(new FakeMaintenance())
            .AddSingleton(new ServerDefinition("s1", new PgBoltServerOptions().Queue("q")))
            .AddSingleton(sp => new QueueSettingsCache(sp.GetRequiredService<IServerStore>(), processing, t.Clock,
                NullLogger.Instance, t.Metrics))
            .BuildServiceProvider();

        var service = new PgBoltProcessingService(services, _ => Task.CompletedTask);
        var health = new PgBoltWorkerHealthCheck(service, t.Metrics, t.Cluster, processing);
        await service.StartAsync(Ct);
        try
        {
            // Inside startup grace (no snapshot yet) -> Healthy
            var initial = await health.CheckHealthAsync(new HealthCheckContext(), Ct);
            Assert.Equal(HealthStatus.Healthy, initial.Status);
            Assert.True(initial.Data.ContainsKey("pending_outcomes"));
            Assert.Equal(false, initial.Data["dispatcher_faulted"]);

            // Past startup grace (2 * 10s = 20s) without snapshot -> Degraded even when RunMaintenance == false
            time.Advance(TimeSpan.FromSeconds(21));
            var stale = await health.CheckHealthAsync(new HealthCheckContext(), Ct);
            Assert.Equal(HealthStatus.Degraded, stale.Status);
        }
        finally
        {
            await service.StopAsync(Ct);
        }
    }

    // Item 14: SweepOnceAsync calls CancelExpiredBatchesAsync
    [Fact]
    public async Task SweepOnceAsync_cancels_expired_batches_until_partial_batch()
    {
        var time = new FakeTimeProvider();
        using var t = new TelemetryScope(time);
        var batchResults = new Queue<int>([1000, 7]);
        var store = new FakeServerStore
        {
            OnCancelExpiredBatches = (_, _) => Task.FromResult(batchResults.Dequeue()),
        };
        var maintenance = new ProcessingMaintenance(
            store, new InProcessWakeupSignal(), new PgBoltProcessingOptions(), new FakeMaintenance(), new PgBoltOptions(),
            t.Clock, NullLogger.Instance, t.Metrics, t.Cluster, t.Tables);

        var total = await maintenance.SweepOnceAsync(Ct);

        Assert.Equal(1007, total);
        Assert.Equal(2, store.CallsOf("CancelExpiredBatches").Count());
    }

    // Item 14: Stats read failure triggers backoff in LoopAsync
    [Fact]
    public async Task Stats_read_failure_triggers_backoff_in_loop()
    {
        var time = new FakeTimeProvider();
        var processing = new PgBoltProcessingOptions
        {
            RunMaintenance = false,
            RunScheduler = false,
            StatsSnapshotInterval = TimeSpan.FromSeconds(10),
        };
        using var t = new TelemetryScope(time, processing);
        var reads = 0;
        var store = new FakeServerStore
        {
            OnReadQueueStats = _ =>
            {
                Interlocked.Increment(ref reads);
                return Task.FromException<QueueStatsSnapshot>(new IOException("db down"));
            },
        };
        var maintenance = new ProcessingMaintenance(
            store, new InProcessWakeupSignal(), processing, new FakeMaintenance(), new PgBoltOptions(),
            t.Clock, NullLogger.Instance, t.Metrics, t.Cluster, t.Tables)
        {
            NextRandom = () => 0.5,
        };
        maintenance.Start();
        try
        {
            await Eventually.True(() => Volatile.Read(ref reads) == 1 && maintenance.IdleWaits == 1, "first read failed");

            time.Advance(TimeSpan.FromSeconds(10));
            await Eventually.True(() => Volatile.Read(ref reads) == 2 && maintenance.IdleWaits == 2, "second read after 10s");

            // 2nd consecutive failure doubles delay to 20s: advancing 10s must NOT trigger a 3rd read.
            time.Advance(TimeSpan.FromSeconds(10));
            await Task.Delay(30, Ct);
            Assert.Equal(2, Volatile.Read(ref reads));

            time.Advance(TimeSpan.FromSeconds(10));
            await Eventually.True(() => Volatile.Read(ref reads) == 3, "third read after 20s backoff");
        }
        finally
        {
            await maintenance.StopAsync();
        }
    }

    [Fact]
    public async Task Stats_success_after_throwing_claim_and_failed_read_resets_backoff()
    {
        var time = new FakeTimeProvider();
        var processing = new PgBoltProcessingOptions
        {
            RunMaintenance = true,
            RunScheduler = false,
            StatsSnapshotInterval = TimeSpan.FromSeconds(10),
            PromoterInterval = TimeSpan.FromHours(1),
            SweeperInterval = TimeSpan.FromHours(1),
            ResolverInterval = TimeSpan.FromHours(1),
            MaintenancePollInterval = TimeSpan.FromHours(1),
        };
        using var t = new TelemetryScope(time, processing);
        var claims = 0;
        var reads = 0;
        var store = new FakeServerStore
        {
            OnClaim = (name, _, _) =>
            {
                if (name == "stats" && Interlocked.Increment(ref claims) == 1)
                {
                    return Task.FromException<DateTime?>(new IOException("claim boom"));
                }
                return Task.FromResult<DateTime?>(null);
            },
            OnReadQueueStats = _ =>
            {
                if (Interlocked.Increment(ref reads) == 1)
                {
                    return Task.FromException<QueueStatsSnapshot>(new IOException("read boom"));
                }
                return Task.FromResult(new QueueStatsSnapshot([], 0));
            },
        };
        var maintenance = new ProcessingMaintenance(
            store, new InProcessWakeupSignal(), processing, new FakeMaintenance(), new PgBoltOptions(),
            t.Clock, NullLogger.Instance, t.Metrics, t.Cluster, t.Tables)
        {
            NextRandom = () => 0.5,
        };
        maintenance.Start();
        try
        {
            // All 5 maintenance loops (promoter, sweeper, housekeeping, resolver, stats) enter their first wait.
            // Stats iteration 1: claim throws AND queue stats read fails -> _statsReadFailed = 1, consecutiveFailures = 1 (10s delay).
            await Eventually.True(() => Volatile.Read(ref reads) == 1 && maintenance.IdleWaits == 5, "first iteration finished");

            // Stats iteration 2: claim returns null AND both reads succeed -> must clear _statsReadFailed and reset backoff to 10s.
            time.Advance(TimeSpan.FromSeconds(10));
            await Eventually.True(() => Volatile.Read(ref reads) == 2 && maintenance.IdleWaits == 6, "second iteration finished");

            // If stale _statsReadFailed wasn't cleared, consecutiveFailures would become 2 (20s delay) and 3rd read wouldn't fire at +10s.
            time.Advance(TimeSpan.FromSeconds(10));
            await Eventually.True(() => Volatile.Read(ref reads) == 3, "third iteration ran after base 10s interval");
        }
        finally
        {
            await maintenance.StopAsync();
        }
    }

    // Item 15: Cluster gauges cleared when no servers registered
    [Fact]
    public void Cluster_metric_gauges_return_empty_when_no_servers_registered()
    {
        var time = new FakeTimeProvider();
        using var t = new TelemetryScope(time);
        t.Metrics.SetResolverLag(12.5);
        t.Metrics.SetPartitionsStatus(todayPresent: false, horizonDays: 3);
        t.Metrics.SetRetentionPartitions(15, 2);

        using var lag = new MetricCollector<double>(t.Inst.Meter, I.ResolverLag);
        using var missing = new MetricCollector<int>(t.Inst.Meter, I.PartitionsTodayMissing);
        using var horizon = new MetricCollector<int>(t.Inst.Meter, I.PartitionsHorizonDays);
        using var attached = new MetricCollector<int>(t.Inst.Meter, I.RetentionAttachedPartitions);
        using var pinned = new MetricCollector<int>(t.Inst.Meter, I.RetentionPinnedPartitions);

        lag.RecordObservableInstruments();
        missing.RecordObservableInstruments();
        horizon.RecordObservableInstruments();
        attached.RecordObservableInstruments();
        pinned.RecordObservableInstruments();

        Assert.Empty(lag.GetMeasurementSnapshot());
        Assert.Empty(missing.GetMeasurementSnapshot());
        Assert.Empty(horizon.GetMeasurementSnapshot());
        Assert.Empty(attached.GetMeasurementSnapshot());
        Assert.Empty(pinned.GetMeasurementSnapshot());
    }

    private sealed class ZeroTimestampTimeProvider : TimeProvider
    {
        private long _timestamp;
        public override long GetTimestamp() => Interlocked.Read(ref _timestamp);
        public void Advance(TimeSpan delta) => Interlocked.Add(ref _timestamp, (long)(delta.TotalSeconds * TimestampFrequency));
    }

    // Item 16: Dedicated _stopInitiated flag works when clock starts at timestamp 0
    [Fact]
    public async Task PgBoltServer_BeginDrain_works_at_clock_timestamp_zero()
    {
        var time = new ZeroTimestampTimeProvider();
        var clock = new MonoClock(time);
        Assert.Equal(0, clock.Now);

        using var t = new TelemetryScope(time);
        var store = new FakeServerStore();
        var services = new ServiceCollection().BuildServiceProvider();
        var server = new PgBoltServer(
            new ServerDefinition("s1", new PgBoltServerOptions { DrainBeforeCancel = TimeSpan.FromSeconds(5) }.Queue("q")),
            store,
            new JobRegistry(),
            services.GetRequiredService<IServiceScopeFactory>(),
            [],
            new InProcessWakeupSignal(),
            clock,
            NullLoggerFactory.Instance,
            new OutcomeStats(time),
            new QueueSettingsCache(store, new PgBoltProcessingOptions(), clock, NullLogger.Instance, t.Metrics),
            t.Metrics);
        server.Start();
        server.BeginDrain();
        // Calling BeginDrain again at a later timestamp must NOT reset stop state.
        time.Advance(TimeSpan.FromSeconds(10));
        server.BeginDrain();
        await server.WaitExecutionsAsync(Ct);
        await server.FlushAndStopAsync(Ct);
    }

    // Item 17: Zero-alloc ReadOnlySpan<char>.Split(',') in JobRunner.ApplyBaggage
    [Fact]
    public async Task JobRunner_ApplyBaggage_parses_multiple_entries_properties_and_escaped_values()
    {
        var time = new FakeTimeProvider();
        using var t = new TelemetryScope(time);
        var services = new ServiceCollection();
        var registry = CreateRegistry("bag.job", WaveF3Json.Default.BaggageArgs, _ => Task.CompletedTask, services);
        await using var provider = services.BuildServiceProvider();

        Activity? captured = null;
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == PgBoltDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a => captured = a,
        };
        ActivitySource.AddActivityListener(listener);

        var runner = new JobRunner(registry, provider.GetRequiredService<IServiceScopeFactory>(), new FilterPipeline([]),
            new RetryDecider(RetryPolicy.Default, NullLogger.Instance), new PgBoltServerOptions().Queue("q"), t.Clock,
            NullLoggerFactory.Instance, t.Metrics, "s");
        var job = Leased.Job(type: "bag.job", args: """{"Value":"ok"}""") with
        {
            Baggage = "tenant=acme, region = eu%2Dwest;prop=1, , =bad, empty=",
        };

        var outcome = await runner.RunAsync(new Execution(job, "q", 0, ExecutionState.Running), Ct);
        Assert.IsType<JobOutcome.Ack>(outcome);
        Assert.NotNull(captured);
        var items = captured!.Baggage.ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal);
        Assert.Equal("acme", items["tenant"]);
        Assert.Equal("eu-west", items["region"]);
        Assert.Equal(string.Empty, items["empty"]);
        Assert.Equal(3, items.Count);
    }
}
