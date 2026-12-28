using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using PgBolt.Postgres;
using PgBolt.Postgres.Client;
using PgBolt.Postgres.Diagnostics;
using PgBolt.Postgres.Hosting;
using PgBolt.Postgres.Jobs;
using PgBolt.Postgres.Recurring;
using PgBolt.Postgres.Schema;
using PgBolt.Postgres.Storage;
using PgBolt.Server.Runtime;
using PgBolt.Server.Tests.Fakes;
using PgBolt.Testing;
using I = PgBolt.PgBoltDiagnostics.Instruments;

namespace PgBolt.Server.Tests.Unit;

[Collection(TelemetryCollection.Name)]
public sealed class ProductionResilienceTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static JobRegistry CreateRegistry<TJob>(string name, JobInvoker invoke)
    {
        var registry = new JobRegistry();
        var descriptor = new JobDescriptor(name, "default", 3, 0, null);
        var typeInfo = JsonTypeInfo.CreateJsonTypeInfo<string>(new JsonSerializerOptions());
        registry.TryAdd(new JobExecutorRegistration(descriptor, typeof(string), typeof(TJob), typeInfo, invoke));
        return registry;
    }

    private sealed class DummyJob;

    [JobFilter(typeof(OrderFilterB), Order = 20)]
    [JobFilter(typeof(OrderFilterA), Order = -10)]
    private sealed class FilteredJob;

    private sealed class OrderFilterA(List<string> log) : IJobFilter
    {
        public async ValueTask InvokeAsync(JobExecutingContext context, JobExecutionDelegate next)
        {
            log.Add($"A:{context.Queue}:{context.JobDescriptor?.Name}");
            await next();
        }
    }

    private sealed class OrderFilterB(List<string> log) : IJobFilter
    {
        public async ValueTask InvokeAsync(JobExecutingContext context, JobExecutionDelegate next)
        {
            log.Add("B");
            await next();
        }
    }

    private sealed class GlobalFilter(List<string> log) : IJobFilter
    {
        public async ValueTask InvokeAsync(JobExecutingContext context, JobExecutionDelegate next)
        {
            log.Add("G");
            await next();
        }
    }

    private sealed class TestRedactor : IJobArgsRedactor
    {
        public string RedactArgs(string jobType, string argsJson) => "[REDACTED_ARGS]";
        public string RedactException(string jobType, string messageOrStackTrace) =>
            messageOrStackTrace.Replace("secret-token", "[REDACTED]", StringComparison.Ordinal);
    }

    private sealed class TelemetryFixture(PgBoltInstrumentation inst, ClusterQueueStats cluster, ClusterTableStats tables, PgBoltMetrics metrics, MonoClock clock) : IDisposable
    {
        public PgBoltInstrumentation Inst { get; } = inst;
        public ClusterQueueStats Cluster { get; } = cluster;
        public ClusterTableStats Tables { get; } = tables;
        public PgBoltMetrics Metrics { get; } = metrics;
        public MonoClock Clock { get; } = clock;
        public void Dispose() => Inst.Dispose();
    }

    private static TelemetryFixture CreateTelemetry(FakeTimeProvider time, PgBoltProcessingOptions? processing = null)
    {
        var clock = new MonoClock(time);
        var opts = processing ?? new PgBoltProcessingOptions();
        var inst = TestTelemetry.Instrumentation(time, new ListLogger());
        var cluster = new ClusterQueueStats(clock, opts);
        var tables = new ClusterTableStats(clock, opts);
        var metrics = TestTelemetry.Metrics(inst, cluster);
        return new TelemetryFixture(inst, cluster, tables, metrics, clock);
    }

    // 1. UnknownJobBehavior.Release
    [Fact]
    public async Task UnknownJobBehavior_Release_returns_RanFalse_without_burning_attempt()
    {
        var time = new FakeTimeProvider();
        using var t = CreateTelemetry(time);
        var options = new PgBoltServerOptions { UnknownJobBehavior = UnknownJobBehavior.Release }.Queue("q");
        var services = new ServiceCollection().BuildServiceProvider();
        var runner = new JobRunner(
            new JobRegistry(),
            services.GetRequiredService<IServiceScopeFactory>(),
            new FilterPipeline([]),
            new RetryDecider(RetryPolicy.Default, NullLogger.Instance),
            options,
            t.Clock,
            NullLoggerFactory.Instance,
            t.Metrics,
            "srv");

        var execution = new Execution(Leased.Job(type: "future.job", attempt: 1, maxAttempts: 3), "q", 0, ExecutionState.Running);
        var outcome = await runner.RunAsync(execution, CancellationToken.None);

        Assert.Equal(JobOutcome.Release.RanFalse, outcome);
    }

    // 2. RetryPolicy IsPermanentException & JobRetryContext overriding RetryDelaysSeconds
    [Fact]
    public void RetryPolicy_IsPermanentException_overrides_job_retry_delays()
    {
        var policy = RetryPolicy.Default.WithPermanentFilter(ex => ex is ArgumentException);
        var decider = new RetryDecider(policy, NullLogger.Instance);
        var exec = new Execution(Leased.Job(type: "mail.send", attempt: 1, maxAttempts: 5, retryDelays: [1, 2, 3]), "emails", 0, ExecutionState.Running);

        var permanent = OutcomeClassifier.Classify(exec, exec.FirstReason, new ArgumentException("bad email"), decider, null);
        Assert.IsType<JobOutcome.Fail>(permanent);

        var transient = OutcomeClassifier.Classify(exec, exec.FirstReason, new IOException("temp"), decider, null);
        Assert.Equal(TimeSpan.FromSeconds(1), Assert.IsType<JobOutcome.Retry>(transient).Delay);
    }

    [Fact]
    public void RetryPolicy_Custom_with_JobRetryContext_overrides_job_retry_delays_when_returning_null()
    {
        JobRetryContext? seen = null;
        var policy = RetryPolicy.Custom(ctx =>
        {
            seen = ctx;
            return ctx.JobType == "mail.send" && ctx.Exception is InvalidOperationException
                ? null
                : TimeSpan.FromSeconds(99);
        });
        var decider = new RetryDecider(policy, NullLogger.Instance);
        var exec = new Execution(Leased.Job(type: "mail.send", attempt: 2, maxAttempts: 5, retryDelays: [7]), "critical", 0, ExecutionState.Running);

        var fail = OutcomeClassifier.Classify(exec, exec.FirstReason, new InvalidOperationException("stop"), decider, null);
        Assert.IsType<JobOutcome.Fail>(fail);
        Assert.Equal(new JobRetryContext("mail.send", "critical", 2, 5, seen!.Value.Exception), seen.Value);

        var retry = OutcomeClassifier.Classify(exec, exec.FirstReason, new IOException("net"), decider, null);
        Assert.Equal(TimeSpan.FromSeconds(7), Assert.IsType<JobOutcome.Retry>(retry).Delay);
    }

    // 3. CompletionSink MaxConcurrentOutcomeSends & PendingCount & LogThrottle
    [Fact]
    public async Task CompletionSink_bounds_concurrent_single_sends_and_tracks_PendingCount()
    {
        var time = new FakeTimeProvider();
        using var t = CreateTelemetry(time);
        var store = new FakeServerStore();
        var options = new PgBoltServerOptions { MaxConcurrentOutcomeSends = 2, AckFlushInterval = TimeSpan.FromMinutes(1) }.Queue("q");
        var table = new ExecutionTable();
        var stats = new OutcomeStats(time);
        var logs = new ListLogger();
        var sink = new CompletionSink(Guid.NewGuid(), store, table, options, t.Clock, logs, stats, t.Metrics);
        sink.Start();

        var inFlight = 0;
        var maxObserved = 0;
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var twoEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        store.OnFail = async (_, _, _) =>
        {
            var current = Interlocked.Increment(ref inFlight);
            int prev;
            while (current > (prev = Volatile.Read(ref maxObserved)))
            {
                Interlocked.CompareExchange(ref maxObserved, current, prev);
            }
            if (current == 2)
            {
                twoEntered.TrySetResult();
            }
            await gate.Task;
            Interlocked.Decrement(ref inFlight);
            return FailOutcome.Failed;
        };

        for (var i = 0; i < 6; i++)
        {
            var exec = new Execution(Leased.Job(), "q", t.Clock.Add(t.Clock.Now, TimeSpan.FromMinutes(1)), ExecutionState.Running);
            table.Add(exec);
            Assert.True(sink.Complete(exec, new JobOutcome.Fail(JobEventKind.Failed, "boom", null)));
        }

        await twoEntered.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        await Task.Delay(50, Ct);

        Assert.Equal(2, Volatile.Read(ref maxObserved));
        Assert.Equal(6, sink.PendingCount);

        gate.SetResult();
        await sink.StopAsync(Ct);

        Assert.Equal(0, sink.PendingCount);
        Assert.Equal(6, store.CallsOf("Fail").Count());
    }

    // 4. OutcomeStats MaxPendingBuckets cap
    [Fact]
    public void OutcomeStats_Restore_caps_pending_buckets_and_drops_oldest()
    {
        var time = new FakeTimeProvider();
        var stats = new OutcomeStats(time);
        var serverId = Guid.NewGuid();
        var start = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var rows = Enumerable.Range(0, OutcomeStats.MaxPendingBuckets + 100)
            .Select(i => new OutcomeStatsRow(start.AddMinutes(i), serverId, "q", 1, 0, 0))
            .ToArray();

        stats.Restore(rows);
        var taken = stats.Take();

        Assert.Equal(OutcomeStats.MaxPendingBuckets, taken.Count);
        Assert.Equal(start.AddMinutes(100), taken[0].BucketUtc);
        Assert.Equal(start.AddMinutes(OutcomeStats.MaxPendingBuckets + 99), taken[^1].BucketUtc);
    }

    // 5. DrainBeforeCancel lets short in-flight jobs finish before cancellation
    [Fact]
    public async Task DrainBeforeCancel_lets_short_job_complete_without_cancel()
    {
        var time = new FakeTimeProvider();
        using var t = CreateTelemetry(time);
        var store = new FakeServerStore();
        var options = new PgBoltServerOptions
        {
            Workers = 1,
            DrainBeforeCancel = TimeSpan.FromSeconds(5),
            ShutdownTimeout = TimeSpan.FromSeconds(10),
        }.Queue("q");
        var jobStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseJob = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var wasCanceled = false;
        var registry = CreateRegistry<DummyJob>("drain.job", async (_, _, _, ct) =>
        {
            jobStarted.TrySetResult();
            await releaseJob.Task;
            wasCanceled = ct.IsCancellationRequested;
        });

        var delivered = 0;
        store.OnDequeue = (_, _, _) =>
            Interlocked.Exchange(ref delivered, 1) == 0
                ? Task.FromResult<IReadOnlyList<LeasedJob>>([Leased.Job(type: "drain.job")])
                : Task.FromResult<IReadOnlyList<LeasedJob>>([]);

        var services = new ServiceCollection().BuildServiceProvider();
        var server = new PgBoltServer(
            new ServerDefinition("drain-srv", options),
            store,
            registry,
            services.GetRequiredService<IServiceScopeFactory>(),
            [],
            new FakeWakeup(),
            t.Clock,
            NullLoggerFactory.Instance,
            new OutcomeStats(time),
            new QueueSettingsCache(store, new PgBoltProcessingOptions(), t.Clock, NullLogger.Instance, t.Metrics),
            t.Metrics);

        server.Start();
        await jobStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);

        server.BeginDrain();
        var waitTask = server.WaitExecutionsAsync(Ct);
        await Task.Delay(50, Ct);
        Assert.False(waitTask.IsCompleted);

        releaseJob.SetResult();
        await waitTask.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        await server.FlushAndStopAsync(Ct);

        Assert.False(wasCanceled);
        Assert.Single(store.CallsOf("Ack"));
        Assert.Empty(store.CallsOf("Release"));
    }

    // 6. Per-queue MaxJobsPerSecond token-bucket rate limiting
    [Fact]
    public async Task Dispatcher_MaxJobsPerSecond_caps_fetch_and_waits_for_refill()
    {
        var time = new FakeTimeProvider();
        using var t = CreateTelemetry(time);
        var store = new FakeServerStore();
        var options = new PgBoltServerOptions { Workers = 10 }.Queue("q", q =>
        {
            q.MaxJobsPerSecond = 2;
            q.MinPollInterval = TimeSpan.FromMilliseconds(10);
            q.MaxPollInterval = TimeSpan.FromSeconds(10);
        });
        var fetchedMax = new List<int>();
        var fetchCalls = 0;
        var fetch = new DelegateFetchStrategy((queue, max, _) =>
        {
            Interlocked.Increment(ref fetchCalls);
            lock (fetchedMax)
            {
                fetchedMax.Add(max);
            }
            var jobs = Enumerable.Range(0, max).Select(_ => Leased.Job()).ToArray();
            return Task.FromResult(new LimitedDequeueResult(jobs, false));
        });

        var slots = new SlotAllocator(options.Workers, options.Queues);
        var table = new ExecutionTable();
        var keeper = new LeaseKeeper(new ServerRegistration(Guid.NewGuid(), "s", "h", ["q"], 10), store, table, options, t.Clock,
            NullLogger.Instance, () => { }, t.Metrics);
        var sink = new CompletionSink(Guid.NewGuid(), store, table, options, t.Clock, NullLogger.Instance, new OutcomeStats(time), t.Metrics);
        var dispatcher = new Dispatcher(options, slots, fetch, keeper, sink, new FakeWakeup(), t.Clock, NullLogger.Instance, _ => { }, t.Metrics);
        dispatcher.NextRandom = () => 0.5;
        dispatcher.Start();

        await Eventually.True(() => Volatile.Read(ref fetchCalls) == 1 && dispatcher.IdleWaits >= 1, "initial burst fetched");
        lock (fetchedMax)
        {
            Assert.Equal([2], fetchedMax);
        }

        // Before 500ms passes, no refill yet.
        time.Advance(TimeSpan.FromMilliseconds(200));
        await Task.Delay(50, Ct);
        Assert.Equal(1, Volatile.Read(ref fetchCalls));

        // At 500ms, exactly 1 token refilled.
        time.Advance(TimeSpan.FromMilliseconds(350));
        await Eventually.True(() => Volatile.Read(ref fetchCalls) == 2, "refilled 1 token fetched");
        lock (fetchedMax)
        {
            Assert.Equal([2, 1], fetchedMax);
        }

        dispatcher.SignalStop();
        await dispatcher.Completion.WaitAsync(TimeSpan.FromSeconds(5), Ct);
    }

    // 7. Fast local ICancelSignal + cancel_reason propagation
    [Fact]
    public async Task CancelSignal_cancels_execution_immediately_and_propagates_reason()
    {
        var time = new FakeTimeProvider();
        using var t = CreateTelemetry(time);
        var store = new FakeServerStore();
        var signal = new InProcessCancelSignal();
        var options = new PgBoltServerOptions().Queue("q");
        var table = new ExecutionTable();
        var keeper = new LeaseKeeper(new ServerRegistration(Guid.NewGuid(), "s", "h", ["q"], 1), store, table, options, t.Clock,
            NullLogger.Instance, () => { }, t.Metrics, signal);
        var job = Leased.Job();
        var execution = keeper.Register(job, "q", t.Clock.Add(t.Clock.Now, TimeSpan.FromMinutes(1)));

        signal.Signal(job.Id, "operator requested abort");

        Assert.True(execution.Token.IsCancellationRequested);
        Assert.Equal(CancelReason.CancelRequested, execution.FirstReason);
        Assert.Equal("operator requested abort", execution.CancelReasonMessage);

        var outcome = OutcomeClassifier.Classify(execution, execution.FirstReason, new OperationCanceledException("fallback"),
            new RetryDecider(RetryPolicy.Default, NullLogger.Instance), null);
        Assert.Equal(new JobOutcome.ConfirmCancel("operator requested abort"), outcome);

        Assert.True(keeper.Unregister(execution));
        await Task.CompletedTask;
    }

    // 8. JobContext Queue/Headers, JobFilterAttribute ordering, IJobArgsRedactor, tracestate/baggage, UseActivityLinks
    [Fact]
    public async Task JobRunner_passes_queue_headers_orders_filters_and_redacts_exceptions()
    {
        var time = new FakeTimeProvider();
        using var t = CreateTelemetry(time);
        var filterLog = new List<string>();
        var services = new ServiceCollection()
            .AddSingleton(filterLog)
            .AddScoped<GlobalFilter>()
            .AddScoped<OrderFilterA>()
            .AddScoped<OrderFilterB>()
            .BuildServiceProvider();

        JobContext? captured = null;
        var registry = CreateRegistry<FilteredJob>("mail.send", (_, _, ctx, _) =>
        {
            captured = ctx;
            throw new InvalidOperationException("failed with secret-token");
        });

        var options = new PgBoltServerOptions { UseActivityLinks = true }.Queue("emails");
        var redactor = new TestRedactor();
        var runner = new JobRunner(
            registry,
            services.GetRequiredService<IServiceScopeFactory>(),
            new FilterPipeline([typeof(GlobalFilter)]),
            new RetryDecider(RetryPolicy.Default, NullLogger.Instance),
            options,
            t.Clock,
            NullLoggerFactory.Instance,
            t.Metrics,
            "srv",
            redactor);

        Activity? capturedActivity = null;
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == PgBoltDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => capturedActivity = activity,
        };
        ActivitySource.AddActivityListener(listener);

        var headers = new Dictionary<string, string> { ["x-tenant"] = "acme" };
        var job = Leased.Job(type: "mail.send") with
        {
            TraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            TraceState = "vendor=val1",
            Baggage = "tenant=acme,user=42",
            Headers = headers,
        };
        var execution = new Execution(job, "emails", 0, ExecutionState.Running);

        var outcome = await runner.RunAsync(execution, CancellationToken.None);

        Assert.NotNull(captured);
        Assert.Equal("emails", captured!.Queue);
        Assert.Equal("acme", captured.Headers!["x-tenant"]);
        Assert.Equal(["A:emails:mail.send", "G", "B"], filterLog);

        var retry = Assert.IsType<JobOutcome.Retry>(outcome);
        Assert.DoesNotContain("secret-token", retry.Message);
        Assert.Contains("[REDACTED]", retry.Message);
        Assert.DoesNotContain("secret-token", retry.Exception);

        Assert.NotNull(capturedActivity);
        var link = Assert.Single(capturedActivity!.Links);
        Assert.Equal("4bf92f3577b34da6a3ce929d0e0e4736", link.Context.TraceId.ToString());
        Assert.Equal("vendor=val1", link.Context.TraceState);
        Assert.NotEqual(link.Context.TraceId, capturedActivity.TraceId);
        Assert.Equal("acme", capturedActivity.GetBaggageItem("tenant"));
        Assert.Equal("42", capturedActivity.GetBaggageItem("user"));
        var exEvent = Assert.Single(capturedActivity.Events, e => e.Name == "exception");
        Assert.DoesNotContain("secret-token", exEvent.Tags.First(x => x.Key == "exception.message").Value?.ToString());
        Assert.Contains("[REDACTED]", exEvent.Tags.First(x => x.Key == "exception.message").Value?.ToString());
    }

    // 9. SRE metrics: partitions today_missing vs deferred, horizon_days, retention attached/pinned, recurring events, resolver lag
    [Fact]
    public async Task ProcessingMaintenance_and_Metrics_report_all_sre_gauges_and_today_missing()
    {
        var time = new FakeTimeProvider();
        using var t = CreateTelemetry(time);
        var store = new FakeServerStore();
        store.OnClaim = (name, _, _) => Task.FromResult<DateTime?>(name == "partitions" ? DateTime.UtcNow : null);
        store.OnOldest = _ => Task.FromResult<TimeSpan?>(TimeSpan.FromSeconds(12.5));
        store.OnTick = (_, _, _, _) => Task.FromResult(new RecurringTickResult(
            0, 0, false, [],
            [new RecurringRowError("r1", "err")],
            [new RecurringMissed("r2", DateTime.UtcNow, DateTime.UtcNow)],
            ["r3"],
            [],
            ["r4"]));

        var stubMaint = new FakeMaintenance();
        var processing = new PgBoltProcessingOptions { SweeperRetryDelay = TimeSpan.FromSeconds(30) };
        var maint = new ProcessingMaintenance(store, new FakeWakeup(), processing, stubMaint, new PgBoltOptions(), t.Clock,
            NullLogger.Instance, t.Metrics, t.Cluster, t.Tables);
        using var serverReg = t.Metrics.RegisterServer("s1",
            new SlotAllocator(1, new PgBoltServerOptions().Queue("q").Queues), 1, ["q"], () => QueueSettingsSnapshot.Empty);

        using var runs = new MetricCollector<long>(t.Inst.Meter, I.MaintenanceRuns);
        using var recurringEvents = new MetricCollector<long>(t.Inst.Meter, I.RecurringEvents);
        using var todayMissing = new MetricCollector<int>(t.Inst.Meter, I.PartitionsTodayMissing);
        using var horizonDays = new MetricCollector<int>(t.Inst.Meter, I.PartitionsHorizonDays);
        using var resolverLag = new MetricCollector<double>(t.Inst.Meter, I.ResolverLag);
        using var attached = new MetricCollector<int>(t.Inst.Meter, I.RetentionAttachedPartitions);
        using var pinned = new MetricCollector<int>(t.Inst.Meter, I.RetentionPinnedPartitions);

        // Today missing
        stubMaint.OnEnsure = _ => Task.FromResult(new PartitionEnsureResult(0, true, false, 0));
        await maint.HousekeepingOnceAsync(Ct);
        todayMissing.RecordObservableInstruments();
        horizonDays.RecordObservableInstruments();
        Assert.Contains(runs.GetMeasurementSnapshot(), m =>
            m.Tags.Any(kv => kv.Key == "pgbolt.maintenance.task" && (string?)kv.Value == "partitions")
            && m.Tags.Any(kv => kv.Key == "pgbolt.maintenance.result" && (string?)kv.Value == "today_missing"));
        Assert.Equal(1, todayMissing.GetMeasurementSnapshot()[^1].Value);
        Assert.Equal(0, horizonDays.GetMeasurementSnapshot()[^1].Value);

        // Future deferred (today present, horizon 5)
        stubMaint.OnEnsure = _ => Task.FromResult(new PartitionEnsureResult(0, true, true, 5));
        await maint.HousekeepingOnceAsync(Ct);
        todayMissing.RecordObservableInstruments();
        horizonDays.RecordObservableInstruments();
        Assert.Contains(runs.GetMeasurementSnapshot(), m =>
            m.Tags.Any(kv => kv.Key == "pgbolt.maintenance.result" && (string?)kv.Value == "deferred"));
        Assert.Equal(0, todayMissing.GetMeasurementSnapshot()[^1].Value);
        Assert.Equal(5, horizonDays.GetMeasurementSnapshot()[^1].Value);

        // Recurring events
        await maint.TickOnceAsync(Ct);
        var eventKinds = recurringEvents.GetMeasurementSnapshot()
            .Select(m => (string)m.Tags.First(kv => kv.Key == "pgbolt.recurring.event.kind").Value!)
            .Order(StringComparer.Ordinal)
            .ToArray();
        Assert.Equal(["error", "exhausted", "misfire", "overlap_skipped"], eventKinds);

        // Resolver lag
        await maint.ResolveOnTimerAsync(Ct);
        resolverLag.RecordObservableInstruments();
        Assert.Equal(12.5, resolverLag.GetMeasurementSnapshot()[^1].Value);

        // Retention gauges
        RetentionReport.Write(NullLogger.Instance,
            new RetentionResult([], [], 0, [new PinnedPartition(new DateOnly(2026, 1, 1), 3, 10, false)], [], 12),
            new PgBoltOptions(), t.Metrics);
        attached.RecordObservableInstruments();
        pinned.RecordObservableInstruments();
        Assert.Equal(12, attached.GetMeasurementSnapshot()[^1].Value);
        Assert.Equal(1, pinned.GetMeasurementSnapshot()[^1].Value);

        // SweeperRetryDelay forwarded
        TimeSpan? observedDelay = null;
        store.OnSweepWithDelay = (_, delay, _) => { observedDelay = delay; return Task.FromResult(0); };
        await maint.SweepOnceAsync(Ct);
        Assert.Equal(TimeSpan.FromSeconds(30), observedDelay);
    }

    // 10. PgBoltWorkerHealthCheck
    [Fact]
    public async Task WorkerHealthCheck_reports_Healthy_Degraded_and_Unhealthy()
    {
        var time = new FakeTimeProvider();
        var processingOptions = new PgBoltProcessingOptions { RunMaintenance = true };
        using var t = CreateTelemetry(time, processingOptions);
        var services = new ServiceCollection()
            .AddSingleton<TimeProvider>(time)
            .AddSingleton<IServerStore>(new FakeServerStore())
            .AddSingleton(new JobRegistry())
            .AddSingleton<IWakeupSignal>(new FakeWakeup())
            .AddSingleton(t.Clock)
            .AddSingleton(new PgBoltOptions())
            .AddSingleton(processingOptions)
            .AddSingleton(t.Cluster)
            .AddSingleton(t.Tables)
            .AddSingleton(t.Metrics)
            .AddSingleton(t.Inst)
            .AddSingleton<IPgBoltMaintenance>(new FakeMaintenance())
            .AddSingleton(sp => new QueueSettingsCache(sp.GetRequiredService<IServerStore>(), processingOptions, t.Clock,
                NullLogger.Instance, t.Metrics))
            .BuildServiceProvider();

        var service = new PgBoltProcessingService(services, _ => Task.CompletedTask);
        var health = new PgBoltWorkerHealthCheck(service, t.Metrics, t.Cluster, processingOptions);
        var ctx = new HealthCheckContext();

        // Not started -> Unhealthy
        Assert.Equal(HealthStatus.Unhealthy, (await health.CheckHealthAsync(ctx, Ct)).Status);

        await service.StartAsync(Ct);
        try
        {
            // Running, no servers, healthy partitions -> Healthy
            t.Metrics.SetPartitionsStatus(true, 7);
            Assert.Equal(HealthStatus.Healthy, (await health.CheckHealthAsync(ctx, Ct)).Status);

            // Low horizon -> Degraded
            t.Metrics.SetPartitionsStatus(true, 1);
            Assert.Equal(HealthStatus.Degraded, (await health.CheckHealthAsync(ctx, Ct)).Status);

            // Today missing -> Unhealthy
            t.Metrics.SetPartitionsStatus(false, 0);
            Assert.Equal(HealthStatus.Unhealthy, (await health.CheckHealthAsync(ctx, Ct)).Status);
        }
        finally
        {
            await service.StopAsync(Ct);
        }
    }

    [Fact]
    public async Task WorkerHealthCheck_reports_Degraded_on_stale_stats_and_Unhealthy_on_HeartbeatLost()
    {
        var time = new FakeTimeProvider();
        var processingOptions = new PgBoltProcessingOptions { RunMaintenance = true, StatsSnapshotInterval = TimeSpan.FromSeconds(10) };
        using var t = CreateTelemetry(time, processingOptions);
        var store = new FakeServerStore();
        var serverOptions = new PgBoltServerOptions
        {
            LeaseDuration = TimeSpan.FromSeconds(30),
            HeartbeatInterval = TimeSpan.FromSeconds(10),
        }.Queue("q");
        var services = new ServiceCollection()
            .AddSingleton<TimeProvider>(time)
            .AddSingleton<IServerStore>(store)
            .AddSingleton(new JobRegistry())
            .AddSingleton<IWakeupSignal>(new FakeWakeup())
            .AddSingleton(t.Clock)
            .AddSingleton(new PgBoltOptions())
            .AddSingleton(processingOptions)
            .AddSingleton(t.Cluster)
            .AddSingleton(t.Tables)
            .AddSingleton(t.Metrics)
            .AddSingleton(t.Inst)
            .AddSingleton<IPgBoltMaintenance>(new FakeMaintenance())
            .AddSingleton(new ServerDefinition("s1", serverOptions))
            .AddSingleton(sp => new QueueSettingsCache(sp.GetRequiredService<IServerStore>(), processingOptions, t.Clock,
                NullLogger.Instance, t.Metrics))
            .BuildServiceProvider();

        var service = new PgBoltProcessingService(services, _ => Task.CompletedTask);
        var health = new PgBoltWorkerHealthCheck(service, t.Metrics, t.Cluster, processingOptions);
        var ctx = new HealthCheckContext();

        await service.StartAsync(Ct);
        try
        {
            t.Metrics.SetPartitionsStatus(true, 7);
            // Fresh snapshot -> Healthy
            t.Cluster.Publish(new QueueStatsSnapshot([], 0));
            Assert.Equal(HealthStatus.Healthy, (await health.CheckHealthAsync(ctx, Ct)).Status);

            // Stale stats (heartbeat healthy, stats snapshot old) -> Degraded
            store.OnReadQueueStats = _ => Task.FromException<QueueStatsSnapshot>(new IOException("stats down"));
            t.Cluster.Publish(new QueueStatsSnapshot([], 60));
            var stale = await health.CheckHealthAsync(ctx, Ct);
            Assert.Equal(HealthStatus.Degraded, stale.Status);

            // Heartbeat fails and clock advances past LeaseDuration - HeartbeatInterval (20s) -> Unhealthy
            store.OnHeartbeat = (_, _) => Task.FromException<IReadOnlyList<HeartbeatLease>>(new IOException("db down"));
            time.Advance(TimeSpan.FromSeconds(25));
            var lost = await health.CheckHealthAsync(ctx, Ct);
            Assert.Equal(HealthStatus.Unhealthy, lost.Status);
            Assert.Equal(true, lost.Data["heartbeat_lost"]);
        }
        finally
        {
            await service.StopAsync(Ct);
        }
    }

    [Fact]
    public void QueueSettings_and_Maintenance_backoff_cap_at_one_minute()
    {
        Assert.Equal(TimeSpan.FromSeconds(10), ProcessingMaintenance.ComputeBackoffDelay(TimeSpan.FromSeconds(10), 0));
        Assert.Equal(TimeSpan.FromSeconds(10), ProcessingMaintenance.ComputeBackoffDelay(TimeSpan.FromSeconds(10), 1));
        Assert.Equal(TimeSpan.FromSeconds(20), ProcessingMaintenance.ComputeBackoffDelay(TimeSpan.FromSeconds(10), 2));
        Assert.Equal(TimeSpan.FromSeconds(40), ProcessingMaintenance.ComputeBackoffDelay(TimeSpan.FromSeconds(10), 3));
        Assert.Equal(TimeSpan.FromMinutes(1), ProcessingMaintenance.ComputeBackoffDelay(TimeSpan.FromSeconds(10), 4));
        Assert.Equal(TimeSpan.FromMinutes(1), ProcessingMaintenance.ComputeBackoffDelay(TimeSpan.FromSeconds(10), 100));
        Assert.Equal(TimeSpan.FromMinutes(5), ProcessingMaintenance.ComputeBackoffDelay(TimeSpan.FromMinutes(5), 3));
    }

    // Regression 1: repeating fractions (3.0, 7.0) must not spin or livelock
    [Theory]
    [InlineData(3.0, 3)]
    [InlineData(7.0, 7)]
    public async Task Dispatcher_MaxJobsPerSecond_repeating_fraction_does_not_spin(double rate, int burst)
    {
        var time = new FakeTimeProvider();
        using var t = CreateTelemetry(time);
        var store = new FakeServerStore();
        var options = new PgBoltServerOptions { Workers = 20 }.Queue("q", q =>
        {
            q.MaxJobsPerSecond = rate;
            q.MinPollInterval = TimeSpan.FromMilliseconds(10);
            q.MaxPollInterval = TimeSpan.FromSeconds(10);
        });
        var fetchCalls = 0;
        var fetch = new DelegateFetchStrategy((_, max, _) =>
        {
            Interlocked.Increment(ref fetchCalls);
            var jobs = Enumerable.Range(0, max).Select(_ => Leased.Job()).ToArray();
            return Task.FromResult(new LimitedDequeueResult(jobs, false));
        });

        var slots = new SlotAllocator(options.Workers, options.Queues);
        var table = new ExecutionTable();
        var keeper = new LeaseKeeper(new ServerRegistration(Guid.NewGuid(), "s", "h", ["q"], 20), store, table, options, t.Clock,
            NullLogger.Instance, () => { }, t.Metrics);
        var sink = new CompletionSink(Guid.NewGuid(), store, table, options, t.Clock, NullLogger.Instance, new OutcomeStats(time), t.Metrics);
        var dispatcher = new Dispatcher(options, slots, fetch, keeper, sink, new FakeWakeup(), t.Clock, NullLogger.Instance, _ => { }, t.Metrics);
        dispatcher.NextRandom = () => 0.5;
        dispatcher.Start();

        await Eventually.True(() => Volatile.Read(ref fetchCalls) == 1 && dispatcher.IdleWaits >= 1, $"initial burst ({burst}) fetched");

        // Advance almost 1/rate (must NOT spin or fetch again yet)
        var justBeforeRefill = TimeSpan.FromSeconds(1.0 / rate) - TimeSpan.FromMilliseconds(20);
        time.Advance(justBeforeRefill);
        await Task.Delay(30, Ct);
        Assert.Equal(1, Volatile.Read(ref fetchCalls));

        // Cross the exact ceiling refill boundary
        time.Advance(TimeSpan.FromMilliseconds(30));
        await Eventually.True(() => Volatile.Read(ref fetchCalls) == 2 && dispatcher.IdleWaits >= 2, "next token fetched without spin");
        Assert.True(dispatcher.IdleWaits < 10);

        dispatcher.SignalStop();
        await dispatcher.Completion.WaitAsync(TimeSpan.FromSeconds(5), Ct);
    }

    // Regression 2: OnUnknownJobReleased backoff must survive FlagSlotFreed
    [Fact]
    public async Task Dispatcher_OnUnknownJobReleased_backoff_survives_FlagSlotFreed()
    {
        var time = new FakeTimeProvider();
        using var t = CreateTelemetry(time);
        var store = new FakeServerStore();
        var options = new PgBoltServerOptions { Workers = 1 }.Queue("q", q =>
        {
            q.MinPollInterval = TimeSpan.FromMilliseconds(10);
            q.MaxPollInterval = TimeSpan.FromSeconds(10);
        });
        var fetchCalls = 0;
        var fetch = new DelegateFetchStrategy((_, _, _) =>
        {
            Interlocked.Increment(ref fetchCalls);
            return Task.FromResult(new LimitedDequeueResult([Leased.Job(type: "unknown")], false));
        });

        var slots = new SlotAllocator(options.Workers, options.Queues);
        var table = new ExecutionTable();
        var keeper = new LeaseKeeper(new ServerRegistration(Guid.NewGuid(), "s", "h", ["q"], 1), store, table, options, t.Clock,
            NullLogger.Instance, () => { }, t.Metrics);
        var sink = new CompletionSink(Guid.NewGuid(), store, table, options, t.Clock, NullLogger.Instance, new OutcomeStats(time), t.Metrics);
        Dispatcher? dispatcher = null;
        dispatcher = new Dispatcher(options, slots, fetch, keeper, sink, new FakeWakeup(), t.Clock, NullLogger.Instance, exec =>
        {
            slots.Release(exec.Queue, exec.FromReserved);
            dispatcher!.OnSlotFreed(exec.Queue);
            dispatcher.OnUnknownJobReleased(exec.Queue);
        }, t.Metrics);
        dispatcher.NextRandom = () => 0.5;
        dispatcher.Start();

        await Eventually.True(() => Volatile.Read(ref fetchCalls) == 1 && dispatcher.IdleWaits >= 1, "first unknown fetch");

        // After 200ms (<< 500ms backoff), FlagSlotFreed must NOT trigger a refetch
        time.Advance(TimeSpan.FromMilliseconds(200));
        await Task.Delay(30, Ct);
        Assert.Equal(1, Volatile.Read(ref fetchCalls));

        // After 500ms total, refetch happens
        time.Advance(TimeSpan.FromMilliseconds(350));
        await Eventually.True(() => Volatile.Read(ref fetchCalls) >= 2, "refetched after 500ms backoff");

        dispatcher.SignalStop();
        await dispatcher.Completion.WaitAsync(TimeSpan.FromSeconds(5), Ct);
    }

    // Regression 3: IOrderedJobFilter respected + tie-breaking at Order == 0
    private sealed class OrderedGlobalFilter(List<string> log) : IJobFilter, IOrderedJobFilter
    {
        public int Order => 0;
        public ValueTask InvokeAsync(JobExecutingContext context, JobExecutionDelegate next)
        {
            log.Add("G0");
            return next();
        }
    }

    private sealed class OrderedServerFilter(List<string> log) : IJobFilter, IOrderedJobFilter
    {
        public int Order => -5;
        public ValueTask InvokeAsync(JobExecutingContext context, JobExecutionDelegate next)
        {
            log.Add("S-5");
            return next();
        }
    }

    private sealed class OrderedJobZeroFilter(List<string> log) : IJobFilter, IOrderedJobFilter
    {
        public int Order => 0;
        public ValueTask InvokeAsync(JobExecutingContext context, JobExecutionDelegate next)
        {
            log.Add("J0");
            return next();
        }
    }

    private sealed class OrderedJobLateFilter(List<string> log) : IJobFilter, IOrderedJobFilter
    {
        public int Order => 10;
        public ValueTask InvokeAsync(JobExecutingContext context, JobExecutionDelegate next)
        {
            log.Add("J10");
            return next();
        }
    }

    [Fact]
    public async Task FilterPipeline_respects_IOrderedJobFilter_and_preserves_tie_breaking()
    {
        var log = new List<string>();
        var services = new ServiceCollection()
            .AddSingleton(log)
            .AddScoped<OrderedGlobalFilter>()
            .AddScoped<OrderedServerFilter>()
            .AddScoped<OrderedJobZeroFilter>()
            .AddScoped<OrderedJobLateFilter>()
            .BuildServiceProvider();

        var pipeline = new FilterPipeline([
            typeof(OrderedGlobalFilter),
            typeof(OrderedJobLateFilter),
            typeof(OrderedServerFilter),
            typeof(OrderedJobZeroFilter),
        ]);
        var ctx = new JobExecutingContext(
            new JobContext(new JobId(Guid.NewGuid()), "t", 1, 3, null, null, NullLogger.Instance),
            services,
            ReadOnlyMemory<byte>.Empty,
            CancellationToken.None);

        await pipeline.InvokeAsync(ctx, () =>
        {
            log.Add("RUN");
            return ValueTask.CompletedTask;
        });

        Assert.Equal(["S-5", "G0", "J0", "J10", "RUN"], log);
    }

    // Regression 4: Throwing / null-returning IJobArgsRedactor never crashes or leaks
    private sealed class ThrowingRedactor : IJobArgsRedactor
    {
        public string RedactArgs(string jobType, string argsJson) => throw new InvalidOperationException("boom");
        public string RedactException(string jobType, string messageOrStackTrace) => throw new InvalidOperationException("boom");
    }

    private sealed class NullRedactor : IJobArgsRedactor
    {
        public string RedactArgs(string jobType, string argsJson) => null!;
        public string RedactException(string jobType, string messageOrStackTrace) => null!;
    }

    [Fact]
    public async Task Redactor_throwing_and_null_returning_do_not_crash_or_leak()
    {
        var time = new FakeTimeProvider();
        using var t = CreateTelemetry(time);
        var services = new ServiceCollection().BuildServiceProvider();
        var registry = CreateRegistry<DummyJob>("secret.job", (_, _, _, _) => throw new InvalidOperationException("top-secret-password"));
        var options = new PgBoltServerOptions().Queue("q");

        Activity? capturedActivity = null;
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == PgBoltDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => capturedActivity = activity,
        };
        ActivitySource.AddActivityListener(listener);

        var throwingRunner = new JobRunner(registry, services.GetRequiredService<IServiceScopeFactory>(), new FilterPipeline([]),
            new RetryDecider(RetryPolicy.Default, NullLogger.Instance), options, t.Clock, NullLoggerFactory.Instance,
            t.Metrics, "srv", new ThrowingRedactor());
        var throwingOutcome = Assert.IsType<JobOutcome.Retry>(
            await throwingRunner.RunAsync(new Execution(Leased.Job(type: "secret.job"), "q", 0, ExecutionState.Running), CancellationToken.None));
        Assert.Equal("[redaction failed]", throwingOutcome.Message);
        Assert.Equal("[redaction failed]", throwingOutcome.Exception);
        var exEvent = Assert.Single(capturedActivity!.Events, e => e.Name == "exception");
        Assert.Equal("[redaction failed]", exEvent.Tags.First(x => x.Key == "exception.message").Value);
        Assert.Equal("[redaction failed]", exEvent.Tags.First(x => x.Key == "exception.stacktrace").Value);

        var nullRunner = new JobRunner(registry, services.GetRequiredService<IServiceScopeFactory>(), new FilterPipeline([]),
            new RetryDecider(RetryPolicy.Default, NullLogger.Instance), options, t.Clock, NullLoggerFactory.Instance,
            t.Metrics, "srv", new NullRedactor());
        var nullOutcome = Assert.IsType<JobOutcome.Retry>(
            await nullRunner.RunAsync(new Execution(Leased.Job(type: "secret.job"), "q", 0, ExecutionState.Running), CancellationToken.None));
        Assert.Equal(string.Empty, nullOutcome.Message);
        Assert.Equal(string.Empty, nullOutcome.Exception);
    }

    // Regression 5: Host ct cancellation during DrainBeforeCancel triggers BeginStop()
    [Fact]
    public async Task DrainBeforeCancel_host_cancel_still_cancels_running_jobs_with_Shutdown()
    {
        var time = new FakeTimeProvider();
        using var t = CreateTelemetry(time);
        var store = new FakeServerStore();
        var options = new PgBoltServerOptions
        {
            Workers = 1,
            DrainBeforeCancel = TimeSpan.FromSeconds(5),
            ShutdownTimeout = TimeSpan.FromSeconds(10),
        }.Queue("q");
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelledReasonObserved = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var registry = CreateRegistry<DummyJob>("host.cancel", async (_, _, _, ct) =>
        {
            started.TrySetResult();
            try
            {
                await Task.Delay(Timeout.Infinite, ct);
            }
            catch (OperationCanceledException)
            {
                cancelledReasonObserved.TrySetResult(true);
            }
        });
        var delivered = 0;
        store.OnDequeue = (_, _, _) =>
            Interlocked.Exchange(ref delivered, 1) == 0
                ? Task.FromResult<IReadOnlyList<LeasedJob>>([Leased.Job(type: "host.cancel")])
                : Task.FromResult<IReadOnlyList<LeasedJob>>([]);

        var services = new ServiceCollection().BuildServiceProvider();
        var server = new PgBoltServer(new ServerDefinition("s", options), store, registry,
            services.GetRequiredService<IServiceScopeFactory>(), [], new FakeWakeup(), t.Clock,
            NullLoggerFactory.Instance, new OutcomeStats(time),
            new QueueSettingsCache(store, new PgBoltProcessingOptions(), t.Clock, NullLogger.Instance, t.Metrics),
            t.Metrics);

        server.Start();
        await started.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);

        server.BeginDrain();
        using var hostCancel = new CancellationTokenSource();
        var waitTask = server.WaitExecutionsAsync(hostCancel.Token);
        await hostCancel.CancelAsync();
        await waitTask.WaitAsync(TimeSpan.FromSeconds(5), Ct);

        Assert.True(await cancelledReasonObserved.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct));
        await server.FlushAndStopAsync(Ct);
    }

    // Regression 6: LeaseKeeper.StopAsync disposes remaining ICancelSignal subscriptions
    private sealed class TrackingCancelSignal : ICancelSignal
    {
        public int ActiveSubscriptions;
        public void Signal(Guid jobId, string? reason) { }
        public IDisposable Subscribe(Guid jobId, Action<string?> onCancel)
        {
            Interlocked.Increment(ref ActiveSubscriptions);
            return new TrackingSub(this);
        }
        private sealed class TrackingSub(TrackingCancelSignal owner) : IDisposable
        {
            private int _disposed;
            public void Dispose()
            {
                if (Interlocked.Exchange(ref _disposed, 1) == 0)
                {
                    Interlocked.Decrement(ref owner.ActiveSubscriptions);
                }
            }
        }
    }

    [Fact]
    public async Task LeaseKeeper_StopAsync_disposes_remaining_cancel_subscriptions()
    {
        var time = new FakeTimeProvider();
        using var t = CreateTelemetry(time);
        var signal = new TrackingCancelSignal();
        var options = new PgBoltServerOptions().Queue("q");
        var keeper = new LeaseKeeper(new ServerRegistration(Guid.NewGuid(), "s", "h", ["q"], 1), new FakeServerStore(),
            new ExecutionTable(), options, t.Clock, NullLogger.Instance, () => { }, t.Metrics, signal);
        keeper.Start();
        _ = keeper.Register(Leased.Job(), "q", t.Clock.Add(t.Clock.Now, TimeSpan.FromMinutes(1)));
        Assert.Equal(1, Volatile.Read(ref signal.ActiveSubscriptions));

        await keeper.StopAsync();

        Assert.Equal(0, Volatile.Read(ref signal.ActiveSubscriptions));
    }

    // Regression 7: ProcessingService.StartAsync records StartFailure on early errors (_waitReady)
    [Fact]
    public async Task ProcessingService_StartAsync_records_StartFailure_on_early_waitReady_error()
    {
        var time = new FakeTimeProvider();
        var processingOptions = new PgBoltProcessingOptions();
        using var t = CreateTelemetry(time, processingOptions);
        var services = new ServiceCollection()
            .AddSingleton<TimeProvider>(time)
            .BuildServiceProvider();

        var boom = new InvalidOperationException("init failed");
        var service = new PgBoltProcessingService(services, _ => Task.FromException(boom));

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => service.StartAsync(Ct));
        Assert.Same(boom, ex);
        Assert.Same(boom, service.StartFailure);
        Assert.False(service.IsRunning);
    }

    // 11. Startup retry in PgBoltProcessingService
    [Fact]
    public async Task ProcessingService_retries_transient_startup_error()
    {
        var time = new FakeTimeProvider();
        var processingOptions = new PgBoltProcessingOptions();
        using var t = CreateTelemetry(time, processingOptions);
        var attempts = 0;
        var store = new FakeServerStore
        {
            OnRegisterServer = (_, _) =>
            {
                if (++attempts < 3)
                {
                    throw new TimeoutException("transient");
                }
                return Task.CompletedTask;
            },
        };
        var core = new PgBoltOptions
        {
            StartupRetryAttempts = 3,
            StartupRetryBaseDelay = TimeSpan.FromMilliseconds(10),
            StartupRetryMaxDelay = TimeSpan.FromMilliseconds(50),
        };
        var services = new ServiceCollection()
            .AddSingleton<TimeProvider>(time)
            .AddSingleton<IServerStore>(store)
            .AddSingleton(new JobRegistry())
            .AddSingleton<IWakeupSignal>(new FakeWakeup())
            .AddSingleton(t.Clock)
            .AddSingleton(core)
            .AddSingleton(processingOptions)
            .AddSingleton(t.Cluster)
            .AddSingleton(t.Tables)
            .AddSingleton(t.Metrics)
            .AddSingleton(t.Inst)
            .AddSingleton<IPgBoltMaintenance>(new FakeMaintenance())
            .AddSingleton(new ServerDefinition("s1", new PgBoltServerOptions().Queue("q")))
            .AddSingleton(sp => new QueueSettingsCache(sp.GetRequiredService<IServerStore>(), processingOptions, t.Clock,
                NullLogger.Instance, t.Metrics))
            .BuildServiceProvider();

        var service = new PgBoltProcessingService(services, _ => Task.CompletedTask);
        var startTask = service.StartAsync(Ct);
        for (var i = 0; i < 5 && !startTask.IsCompleted; i++)
        {
            time.Advance(TimeSpan.FromMilliseconds(100));
            await Task.Delay(20, Ct);
        }
        await startTask.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        Assert.Equal(3, attempts);
        await service.StopAsync(Ct);
    }

    private sealed class DelegateFetchStrategy(
        Func<string, int, CancellationToken, Task<LimitedDequeueResult>> fn) : IFetchStrategy
    {
        public Task<LimitedDequeueResult> FetchAsync(string queue, int max, CancellationToken ct) => fn(queue, max, ct);
    }

    private sealed class FakeWakeup : IWakeupSignal
    {
        public void Signal(string queue) { }
        public IDisposable Subscribe(string queue, Action onSignal) => EmptyDisposable.Instance;
    }

    private sealed class EmptyDisposable : IDisposable
    {
        public static readonly EmptyDisposable Instance = new();
        public void Dispose() { }
    }
}
