using System.Collections.Frozen;
using System.Diagnostics;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using PgBolt.Postgres;
using PgBolt.Postgres.Client;
using PgBolt.Postgres.Diagnostics;
using PgBolt.Postgres.Hosting;
using PgBolt.Postgres.Jobs;
using PgBolt.Postgres.Schema;
using PgBolt.Postgres.Storage;
using PgBolt.Server.Runtime;
using PgBolt.Server.Tests.Fakes;
using PgBolt.Testing;
using I = PgBolt.PgBoltDiagnostics.Instruments;

namespace PgBolt.Server.Tests.Unit;

[Collection(TelemetryCollection.Name)]
public sealed class WaveE3ServerTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static LeasedJob MakeJob(
        string type = "test-job",
        int attempt = 1,
        int maxAttempts = 3,
        string? baggage = null,
        string? traceParent = null,
        IReadOnlyDictionary<string, string>? headers = null,
        ReadOnlyMemory<byte> checkpointUtf8 = default) =>
        new(Guid.CreateVersion7(), Guid.NewGuid(), type, "{}"u8.ToArray(), attempt, maxAttempts, null, null, null, traceParent,
            checkpointUtf8: checkpointUtf8)
        {
            Baggage = baggage,
            Headers = headers,
        };

    private static JobExecutorRegistration MakeExecutor(string name, Func<JobContext, CancellationToken, Task> run) =>
        new(new JobDescriptor(name, "q", 3, 0, null), typeof(RunnerArgs), typeof(object),
            RunnerJson.Default.RunnerArgs,
            (_, _, ctx, ct) => run(ctx, ct));

    private sealed class CapturingRedactor : IJobArgsRedactor
    {
        public string RedactArgs(string jobType, string argsJson) => "[ARGS-REDACTED]";
        public string RedactException(string jobType, string messageOrStackTrace) =>
            messageOrStackTrace.Replace("secret-token", "***", StringComparison.Ordinal);
    }

    private sealed class RecordingFailureHandler(Func<JobFailureContext, CancellationToken, ValueTask>? onFailed = null) : IJobFailureHandler
    {
        public List<JobFailureContext> Received { get; } = [];

        public ValueTask OnJobFailedAsync(JobFailureContext context, CancellationToken ct)
        {
            Received.Add(context);
            return onFailed is not null ? onFailed(context, ct) : ValueTask.CompletedTask;
        }
    }

    private static PgBoltMetrics CreateMetrics(PgBoltInstrumentation inst, FakeTimeProvider time)
    {
        var clock = new MonoClock(time);
        var proc = new PgBoltProcessingOptions();
        return TestTelemetry.Metrics(inst, new ClusterQueueStats(clock, proc), new ClusterTableStats(clock, proc));
    }

    private static (JobRunner Runner, ListLogger Logs, PgBoltInstrumentation Inst) CreateRunner(
        JobExecutorRegistration executor,
        PgBoltServerOptions options,
        FakeTimeProvider time,
        IJobArgsRedactor? redactor = null)
    {
        var registry = new JobRegistry();
        registry.TryAdd(executor);
        var logs = new ListLogger();
        var inst = TestTelemetry.Instrumentation();
        var metrics = CreateMetrics(inst, time);
        var scopes = new ServiceCollection().BuildServiceProvider().GetRequiredService<IServiceScopeFactory>();
        var runner = new JobRunner(registry, scopes, new FilterPipeline([]),
            new RetryDecider(options.RetryPolicy, logs.CreateLogger("retry")),
            options, new MonoClock(time), logs, metrics, "srv", redactor);
        return (runner, logs, inst);
    }

    private static (CompletionSink Sink, ExecutionTable Table, ListLogger Logs, PgBoltInstrumentation Inst) CreateSink(
        FakeServerStore store,
        PgBoltServerOptions options,
        FakeTimeProvider time,
        IReadOnlyList<IJobFailureHandler>? failureHandlers = null,
        IJobArgsRedactor? redactor = null)
    {
        var logs = new ListLogger();
        var inst = TestTelemetry.Instrumentation();
        var metrics = CreateMetrics(inst, time);
        var table = new ExecutionTable();
        var sink = new CompletionSink(Guid.CreateVersion7(), store, table, options, new MonoClock(time),
            logs.CreateLogger("sink"), new OutcomeStats(time), metrics, failureHandlers: failureHandlers, redactor: redactor);
        sink.Start();
        return (sink, table, logs, inst);
    }

    private static ProcessingMaintenance CreateMaintenance(
        FakeServerStore store,
        PgBoltProcessingOptions processing,
        PgBoltOptions core,
        FakeTimeProvider time,
        ListLogger logs,
        PgBoltMetrics metrics,
        IJobArgsRedactor? redactor = null)
    {
        var clock = new MonoClock(time);
        var cluster = new ClusterQueueStats(clock, processing);
        var tables = new ClusterTableStats(clock, processing);
        return new ProcessingMaintenance(store, new InProcessWakeupSignal(), processing, new FakeMaintenance(), core,
            clock, logs.CreateLogger("maint"), metrics, cluster, tables, redactor: redactor);
    }

    [Fact]
    public async Task JobRunner_ApplyBaggage_unescapes_percent_encoded_keys_and_values()
    {
        var time = new FakeTimeProvider();
        var options = new PgBoltServerOptions().Queue("q");
        var (runner, _, inst) = CreateRunner(MakeExecutor("baggage-job", (_, _) => Task.CompletedTask), options, time);
        using var _ = inst;

        var captured = new Dictionary<string, string?>(StringComparer.Ordinal);
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == PgBoltDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a =>
            {
                foreach (var kv in a.Baggage)
                {
                    captured[kv.Key] = kv.Value;
                }
            },
        };
        ActivitySource.AddActivityListener(listener);

        var job = MakeJob("baggage-job", baggage: "tenant%3Aid=acme%2Fcorp,a%2Fb=plain,bad%ZZkey=ok");
        var execution = new Execution(job, "q", new MonoClock(time).Add(new MonoClock(time).Now, TimeSpan.FromMinutes(1)), ExecutionState.Running);
        var outcome = await runner.RunAsync(execution, CancellationToken.None);

        Assert.IsType<JobOutcome.Ack>(outcome);
        Assert.Equal("acme/corp", captured["tenant:id"]);
        Assert.Equal("plain", captured["a/b"]);
        Assert.Equal("ok", captured["bad%ZZkey"]);
    }

    [Fact]
    public async Task SweeperRetryDelay_falls_back_to_core_option_and_processing_option_overrides()
    {
        var time = new FakeTimeProvider();
        var logs = new ListLogger();
        using var inst = TestTelemetry.Instrumentation();
        var metrics = CreateMetrics(inst, time);

        var delays = new List<TimeSpan>();
        var store = new FakeServerStore
        {
            OnSweepWithDelay = (_, delay, _) =>
            {
                delays.Add(delay);
                return Task.FromResult(0);
            },
        };

        var core = new PgBoltOptions { SweeperRetryDelay = TimeSpan.FromSeconds(12) };
        var fallbackMaint = CreateMaintenance(store, new PgBoltProcessingOptions { SweeperRetryDelay = TimeSpan.Zero }, core, time, logs, metrics);
        await fallbackMaint.SweepOnceAsync(Ct);

        var overrideMaint = CreateMaintenance(store, new PgBoltProcessingOptions { SweeperRetryDelay = TimeSpan.FromSeconds(4) }, core, time, logs, metrics);
        await overrideMaint.SweepOnceAsync(Ct);

        Assert.Equal([TimeSpan.FromSeconds(12), TimeSpan.FromSeconds(4)], delays);
    }

    [Fact]
    public async Task LivenessHealthCheck_stays_healthy_during_transient_outages_and_fails_on_fatal_start_failure()
    {
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(new FakeTimeProvider());
        services.AddHealthChecks().AddPgBoltLivenessHealthCheck();
        var sp = services.BuildServiceProvider();

        var service = new PgBoltProcessingService(sp, _ => throw new InvalidOperationException("boom"));
        var liveness = new PgBoltLivenessHealthCheck(service);

        // Before start failure, liveness is healthy even when service is not running / has no DB heartbeat.
        var initial = await liveness.CheckHealthAsync(new HealthCheckContext(), Ct);
        Assert.Equal(HealthStatus.Healthy, initial.Status);

        await Assert.ThrowsAsync<InvalidOperationException>(() => service.StartAsync(Ct));
        var faulted = await liveness.CheckHealthAsync(new HealthCheckContext(), Ct);
        Assert.Equal(HealthStatus.Unhealthy, faulted.Status);

        var regService = sp.GetRequiredService<Microsoft.Extensions.Options.IOptions<HealthCheckServiceOptions>>();
        Assert.Contains(regService.Value.Registrations, r => r.Name == "pgbolt-liveness");
    }

    [Fact]
    public async Task CompletionSink_invokes_failure_handlers_only_on_confirmed_terminal_failure_and_survives_throws()
    {
        var time = new FakeTimeProvider();
        var store = new FakeServerStore();
        var throwing = new RecordingFailureHandler((_, _) => throw new InvalidOperationException("handler boom"));
        var recording = new RecordingFailureHandler();
        var options = new PgBoltServerOptions().Queue("q");
        var (sink, table, logs, inst) = CreateSink(store, options, time, [throwing, recording]);
        using var _ = inst;

        // 1. Retried -> handler NOT called
        var retriedExec = new Execution(MakeJob(attempt: 1), "q", 1000, ExecutionState.Running);
        table.Add(retriedExec);
        sink.Complete(retriedExec, new JobOutcome.Retry(TimeSpan.FromSeconds(5), JobEventKind.Failed, "err", "ex"));
        await Eventually.True(() => sink.PendingCount == 0, "retry sent");

        // 2. LeaseLost on Fail -> handler NOT called
        store.OnFail = (_, _, _) => Task.FromResult(FailOutcome.LeaseLost);
        var lostExec = new Execution(MakeJob(attempt: 3), "q", 1000, ExecutionState.Running);
        table.Add(lostExec);
        sink.Complete(lostExec, new JobOutcome.Fail(JobEventKind.Failed, "lost", "ex"));
        await Eventually.True(() => sink.PendingCount == 0, "lease-lost fail sent");

        // 3. Confirmed Failed -> both handlers called, exception caught & logged (4013)
        store.OnFail = (_, _, _) => Task.FromResult(FailOutcome.Failed);
        var failJob = MakeJob(attempt: 3);
        var failExec = new Execution(failJob, "q", 1000, ExecutionState.Running);
        table.Add(failExec);
        sink.Complete(failExec, new JobOutcome.Fail(JobEventKind.NoExecutor, "no exec", "details"));
        await Eventually.True(() => sink.PendingCount == 0 && recording.Received.Count == 1, "handler invoked");
        await sink.StopAsync(Ct);

        Assert.Single(throwing.Received);
        var ctx = Assert.Single(recording.Received);
        Assert.Equal(new JobId(failJob.Id), ctx.JobId);
        Assert.Equal("NoExecutor", ctx.FailureKind);
        Assert.Contains(logs.Entries, e => e.EventId.Id == 4013 && e.EventId.Name == "FailureHandlerFailed" && e.Level == LogLevel.Warning);
    }

    [Fact]
    public async Task CompletionSink_routes_failed_job_to_dlq_with_redacted_error_and_prevents_dlq_loop()
    {
        var time = new FakeTimeProvider();
        var store = new FakeServerStore();
        var dlqCalls = new List<(string Dlq, IReadOnlyDictionary<string, string> Headers)>();
        store.OnEnqueueDeadLetter = (_, dlq, headers, _, _, _) =>
        {
            dlqCalls.Add((dlq, headers));
            return Task.CompletedTask;
        };

        var options = new PgBoltServerOptions { DeadLetterQueue = "dead-letters" }.Queue("orders");
        var (sink, table, _, inst) = CreateSink(store, options, time, redactor: new CapturingRedactor());
        using var _ = inst;

        var failed = new Execution(MakeJob(headers: new Dictionary<string, string> { ["x-trace"] = "1" }), "orders", 1000, ExecutionState.Running);
        table.Add(failed);
        sink.Complete(failed, new JobOutcome.Fail(JobEventKind.Failed, "bad secret-token", "stack"));

        var alreadyDlq = new Execution(MakeJob(), "dead-letters", 1000, ExecutionState.Running);
        table.Add(alreadyDlq);
        sink.Complete(alreadyDlq, new JobOutcome.Fail(JobEventKind.Failed, "dlq error", "stack"));

        await Eventually.True(() => sink.PendingCount == 0 && dlqCalls.Count == 1, "dlq enqueued once");
        await sink.StopAsync(Ct);

        var (dlq, headers) = Assert.Single(dlqCalls);
        Assert.Equal("dead-letters", dlq);
        Assert.Equal("1", headers["x-trace"]);
        Assert.Equal("orders", headers["x-pgbolt-dlq-source-queue"]);
        Assert.Equal(failed.Job.Id.ToString(), headers["x-pgbolt-dlq-original-job-id"]);
        Assert.Equal("Failed", headers["x-pgbolt-dlq-failure-kind"]);
        Assert.Equal("bad ***", headers["x-pgbolt-dlq-error"]);
    }

    [Fact]
    public async Task JobRunner_wires_checkpoint_progress_and_hooks_through_execution()
    {
        var time = new FakeTimeProvider();
        var clock = new MonoClock(time);
        var store = new FakeServerStore();
        byte[]? savedCheckpoint = null;
        int? savedPercent = null;
        string? savedMessage = null;
        ReadOnlyMemory<byte> seenCheckpoint = default;

        store.OnUpdateProgress = (_, pct, msg, _) =>
        {
            savedPercent = pct;
            savedMessage = msg;
            return Task.FromResult(true);
        };
        store.OnSaveCheckpoint = (_, bytes, _) =>
        {
            savedCheckpoint = bytes.ToArray();
            return Task.FromResult(true);
        };

        var options = new PgBoltServerOptions().Queue("q");
        var (runner, _, inst) = CreateRunner(MakeExecutor("cp-job", async (ctx, ct) =>
        {
            seenCheckpoint = ctx.CheckpointUtf8;
            await ctx.ReportProgressAsync(42, "halfway", ct);
            await ctx.SaveCheckpointAsync("""{"step":2}"""u8.ToArray(), ct);
            ctx.Heartbeat();
        }), options, time);
        using var _ = inst;

        var initial = """{"step":1}"""u8.ToArray();
        var execution = new Execution(MakeJob("cp-job", checkpointUtf8: initial), "q", clock.Add(clock.Now, TimeSpan.FromMinutes(1)), ExecutionState.Running, clock);
        execution.AttachStore(store);

        var outcome = await runner.RunAsync(execution, CancellationToken.None);

        Assert.IsType<JobOutcome.Ack>(outcome);
        Assert.Equal(initial, seenCheckpoint.ToArray());
        Assert.Equal(42, savedPercent);
        Assert.Equal("halfway", savedMessage);
        Assert.Equal("""{"step":2}""", Encoding.UTF8.GetString(savedCheckpoint!));
    }

    [Fact]
    public async Task LeaseKeeper_stops_renewing_and_times_out_hung_execution_when_handler_heartbeat_is_idle()
    {
        var time = new FakeTimeProvider();
        var clock = new MonoClock(time);
        var store = new FakeServerStore();
        var options = new PgBoltServerOptions
        {
            LeaseDuration = TimeSpan.FromSeconds(60),
            HeartbeatInterval = TimeSpan.FromSeconds(15),
            MaxHeartbeatIdleDuration = TimeSpan.FromSeconds(20),
        }.Queue("q");
        var table = new ExecutionTable();
        using var inst = TestTelemetry.Instrumentation();
        var keeper = new LeaseKeeper(new ServerRegistration(Guid.CreateVersion7(), "s", "h", ["q"], 2),
            store, table, options, clock, new ListLogger().CreateLogger("lk"), () => { }, CreateMetrics(inst, time));

        var hung = keeper.Register(MakeJob("hung"), "q", clock.Add(clock.Now, options.LeaseDuration));
        var alive = keeper.Register(MakeJob("alive"), "q", clock.Add(clock.Now, options.LeaseDuration));

        time.Advance(TimeSpan.FromSeconds(15));
        alive.PulseHeartbeat();

        time.Advance(TimeSpan.FromSeconds(10)); // hung: 25s idle (>20s), alive: 10s idle
        await keeper.HeartbeatOnceAsync(Ct);

        Assert.Equal(CancelReason.Timeout, hung.FirstReason);
        Assert.True(hung.Token.IsCancellationRequested);
        Assert.Equal(CancelReason.None, alive.FirstReason);
        Assert.Equal(ExecutionState.Running, alive.State);

        var sentLeases = (LeaseRef[])store.CallsOf("Heartbeat").Single().Detail!;
        Assert.Equal([alive.Lease], sentLeases);
    }

    [Fact]
    public async Task Paused_queue_short_circuits_without_db_call_and_cluster_rate_limit_routes_to_DequeueLimited()
    {
        var store = new FakeServerStore();
        double? seenRate = null;
        store.OnDequeueLimitedWithRate = (_, _, rate, _) =>
        {
            seenRate = rate;
            return Task.FromResult(new LimitedDequeueResult([], LimitReached: false));
        };

        var snapshot = QueueSettingsSnapshot.Empty;
        var strategy = new DequeueFetchStrategy(store, Guid.CreateVersion7(), TimeSpan.FromSeconds(30), () => snapshot);

        snapshot = new QueueSettingsSnapshot(
            FrozenDictionary<string, int>.Empty,
            FrozenDictionary<string, int>.Empty,
            new[] { "paused-q" }.ToFrozenSet(StringComparer.Ordinal),
            new Dictionary<string, double> { ["rate-q"] = 5.5 }.ToFrozenDictionary(StringComparer.Ordinal));

        var pausedResult = await strategy.FetchAsync("paused-q", 4, Ct);
        Assert.Empty(pausedResult.Jobs);
        Assert.True(pausedResult.LimitReached);
        Assert.Empty(store.Calls);

        await strategy.FetchAsync("rate-q", 2, Ct);
        Assert.Equal(5.5, seenRate);
        Assert.Single(store.CallsOf("DequeueLimitedRate"));
    }

    [Fact]
    public async Task QueueSettingsCache_notifies_listener_when_pause_or_rate_changes()
    {
        var time = new FakeTimeProvider();
        var store = new FakeServerStore();
        using var inst = TestTelemetry.Instrumentation();
        var cache = new QueueSettingsCache(store, new PgBoltProcessingOptions(), new MonoClock(time),
            new ListLogger().CreateLogger("qs"), CreateMetrics(inst, time));

        var notifications = 0;
        using var sub = cache.OnChanged(() => notifications++);

        store.OnGetActiveQueueSettings = _ => Task.FromResult<IReadOnlyList<ActiveQueueSetting>>(
            [new ActiveQueueSetting("q", null, null, Paused: true, ClusterMaxJobsPerSecond: 3.0)]);
        await cache.LoadAsync(Ct);
        await cache.LoadAsync(Ct); // unchanged -> no extra notification

        Assert.Equal(1, notifications);
        Assert.True(cache.Current.IsPaused("q"));
        Assert.Equal(3.0, cache.Current.GetClusterRateLimit("q"));

        store.OnGetActiveQueueSettings = _ => Task.FromResult<IReadOnlyList<ActiveQueueSetting>>(
            [new ActiveQueueSetting("q", null, null, Paused: false, ClusterMaxJobsPerSecond: 3.0)]);
        await cache.LoadAsync(Ct);

        Assert.Equal(2, notifications);
        Assert.False(cache.Current.IsPaused("q"));
    }

    [Fact]
    public void AddKeyedPgBoltServer_registers_isolated_services_per_key()
    {
        var services = new ServiceCollection();
        services.AddKeyedPgBolt("alpha", o => o.ConnectionString = "Host=localhost;Database=alpha");
        services.AddKeyedPgBolt("beta", o => o.ConnectionString = "Host=localhost;Database=beta");
        services.ConfigureKeyedPgBoltProcessing("alpha", o => o.SchedulerMaxBatchesPerTick = 2);
        services.ConfigureKeyedPgBoltProcessing("beta", o => o.SchedulerMaxBatchesPerTick = 9);
        services.AddKeyedPgBoltServer("alpha", "srv", o => o.Queue("q1"));
        services.AddKeyedPgBoltServer("beta", "srv", o => o.Queue("q2"));

        var sp = services.BuildServiceProvider();

        var alphaProc = sp.GetRequiredKeyedService<PgBoltProcessingOptions>("alpha");
        var betaProc = sp.GetRequiredKeyedService<PgBoltProcessingOptions>("beta");
        Assert.Equal(2, alphaProc.SchedulerMaxBatchesPerTick);
        Assert.Equal(9, betaProc.SchedulerMaxBatchesPerTick);

        var alphaHost = sp.GetRequiredKeyedService<PgBoltProcessingService>("alpha");
        var betaHost = sp.GetRequiredKeyedService<PgBoltProcessingService>("beta");
        Assert.NotSame(alphaHost, betaHost);

        var hosted = sp.GetServices<IHostedService>().OfType<PgBoltProcessingService>().ToList();
        Assert.Contains(alphaHost, hosted);
        Assert.Contains(betaHost, hosted);

        Assert.NotNull(sp.GetRequiredKeyedService<PgBoltWorkerHealthCheck>("alpha"));
        Assert.NotNull(sp.GetRequiredKeyedService<PgBoltLivenessHealthCheck>("beta"));
    }

    [Fact]
    public void Metrics_expires_resolver_lag_and_emits_attached_event_partitions_and_respects_failed_retention()
    {
        var time = new FakeTimeProvider();
        var clock = new MonoClock(time);
        var proc = new PgBoltProcessingOptions
        {
            StatsSnapshotInterval = TimeSpan.FromSeconds(10),
            ResolverInterval = TimeSpan.FromSeconds(1),
            RetentionInterval = TimeSpan.FromHours(1),
        };
        var cluster = new ClusterQueueStats(clock, proc);
        var tables = new ClusterTableStats(clock, proc);
        using var inst = TestTelemetry.Instrumentation();
        var metrics = new PgBoltMetrics(inst, cluster, tables);
        using var serverReg = metrics.RegisterServer("s", new SlotAllocator(1, new PgBoltServerOptions().Queue("q").Queues),
            1, ["q"], () => QueueSettingsSnapshot.Empty);

        metrics.SetResolverLag(4.5);
        using var lagCollector = new MetricCollector<double>(inst.Meter, I.ResolverLag);
        lagCollector.RecordObservableInstruments();
        Assert.Single(lagCollector.GetMeasurementSnapshot());

        // Stays fresh at 60s because TTL covers 2 * ResolverLagCheckInterval (120s).
        time.Advance(TimeSpan.FromSeconds(60));
        lagCollector.RecordObservableInstruments();
        Assert.Equal(2, lagCollector.GetMeasurementSnapshot().Count);

        // Expires past 120s (60s + 61s = 121s).
        time.Advance(TimeSpan.FromSeconds(61));
        lagCollector.RecordObservableInstruments();
        Assert.Empty(lagCollector.GetMeasurementSnapshot().Skip(2));

        var logs = new ListLogger();
        var core = new PgBoltOptions
        {
            PartitionDaysAhead = 3,
            JobsRetention = TimeSpan.FromDays(7),
            FailedJobsRetention = TimeSpan.FromDays(60),
        };
        // Normal window uses max(JobsRetention, FailedJobsRetention) = 60 days (+ 3 ahead + 1 = 64).
        // 65 attached partitions should NOT emit RetentionTooManyAttachedPartitions (5105).
        var result = new RetentionResult([], [], 0, [], [], AttachedJobsPartitions: 65, DeletedBatches: 0, AttachedEventPartitions: 14);
        RetentionReport.Write(logs.CreateLogger("ret"), result, core, metrics);

        Assert.DoesNotContain(logs.Entries, e => e.EventId.Id == 5105);

        using var eventPartCollector = new MetricCollector<int>(inst.Meter, I.RetentionAttachedEventPartitions);
        eventPartCollector.RecordObservableInstruments();
        Assert.Equal(14, Assert.Single(eventPartCollector.GetMeasurementSnapshot()).Value);
    }

    [Fact]
    public async Task ProcessingMaintenance_cancels_expired_jobs_paces_scheduler_and_redacts_recurring_error()
    {
        var time = new FakeTimeProvider();
        var logs = new ListLogger();
        using var inst = TestTelemetry.Instrumentation();
        var metrics = CreateMetrics(inst, time);

        var expiredJobBatches = 0;
        var tickCalls = 0;
        var store = new FakeServerStore
        {
            OnCancelExpiredJobs = (_, _) =>
            {
                expiredJobBatches++;
                return Task.FromResult(3);
            },
            OnTick = (_, _, _, _) =>
            {
                tickCalls++;
                return Task.FromResult(new RecurringTickResult(1, 1, Full: true, [], [new RecurringRowError("rec-1", "failed secret-token")], [], [], [], []));
            },
        };

        var processing = new PgBoltProcessingOptions { SchedulerMaxBatchesPerTick = 3 };
        var maint = CreateMaintenance(store, processing, new PgBoltOptions(), time, logs, metrics, new CapturingRedactor());

        var swept = await maint.SweepOnceAsync(Ct);
        Assert.Equal(3, swept);
        Assert.Equal(1, expiredJobBatches);

        var fired = await maint.TickOnceAsync(Ct);
        Assert.Equal(3, fired);
        Assert.Equal(3, tickCalls);
        Assert.All(logs.Entries.Where(e => e.EventId.Id == 5002), e => Assert.DoesNotContain("secret-token", e.Message, StringComparison.Ordinal));
        Assert.Contains(logs.Entries, e => e.EventId.Id == 5002 && e.Message.Contains("***", StringComparison.Ordinal));
    }

    [Fact]
    public async Task JobRunner_logs_slow_job_warning_when_duration_reaches_threshold()
    {
        var time = new FakeTimeProvider();
        var clock = new MonoClock(time);
        var options = new PgBoltServerOptions { SlowJobWarningThreshold = TimeSpan.FromSeconds(5) }.Queue("q");
        var (runner, logs, inst) = CreateRunner(MakeExecutor("slow-job", (_, _) =>
        {
            time.Advance(TimeSpan.FromSeconds(6));
            return Task.CompletedTask;
        }), options, time);
        using var _ = inst;

        var execution = new Execution(MakeJob("slow-job"), "q", clock.Add(clock.Now, TimeSpan.FromMinutes(1)), ExecutionState.Running, clock);
        var outcome = await runner.RunAsync(execution, CancellationToken.None);

        Assert.IsType<JobOutcome.Ack>(outcome);
        var slow = Assert.Single(logs.Entries, e => e.EventId.Id == 3009);
        Assert.Equal(("JobSlow", LogLevel.Warning), (slow.EventId.Name, slow.Level));
    }

    [Fact]
    public async Task Dispatcher_OnQueueSettingsChanged_wakes_and_resumes_paused_queue_immediately()
    {
        var time = new FakeTimeProvider();
        var clock = new MonoClock(time);
        var store = new FakeServerStore();
        var options = new PgBoltServerOptions().Queue("q", q =>
        {
            q.MinPollInterval = TimeSpan.FromMilliseconds(50);
            q.MaxPollInterval = TimeSpan.FromSeconds(30);
        });
        var slots = new SlotAllocator(1, options.Queues);
        var table = new ExecutionTable();
        using var inst = TestTelemetry.Instrumentation();
        var metrics = CreateMetrics(inst, time);
        var logs = new ListLogger();
        var logger = logs.CreateLogger("disp");
        var keeper = new LeaseKeeper(new ServerRegistration(Guid.CreateVersion7(), "s", "h", ["q"], 1),
            store, table, options, clock, logger, () => { }, metrics);
        var sink = new CompletionSink(Guid.CreateVersion7(), store, table, options, clock, logger, new OutcomeStats(time), metrics);

        var snapshot = new QueueSettingsSnapshot(
            FrozenDictionary<string, int>.Empty,
            FrozenDictionary<string, int>.Empty,
            new[] { "q" }.ToFrozenSet(StringComparer.Ordinal),
            FrozenDictionary<string, double>.Empty);
        var fetch = new DequeueFetchStrategy(store, Guid.CreateVersion7(), options.LeaseDuration, () => snapshot);
        var dispatcher = new Dispatcher(options, slots, fetch, keeper, sink, new InProcessWakeupSignal(),
            clock, logger, _ => { }, metrics);
        dispatcher.NextRandom = () => 0.5;
        dispatcher.Start();

        try
        {
            await Eventually.True(() => dispatcher.IdleWaits >= 1, "dispatcher entered idle wait while paused");
            Assert.Empty(store.CallsOf("Dequeue"));

            snapshot = QueueSettingsSnapshot.Empty;
            dispatcher.OnQueueSettingsChanged();

            await Eventually.True(() => store.CallsOf("Dequeue").Any(), "dispatcher polled immediately after resume");
        }
        finally
        {
            dispatcher.SignalStop();
            await dispatcher.Completion;
        }
    }

    [Fact]
    public void ServerOptions_validates_dlq_and_max_heartbeat_idle_and_slow_threshold()
    {
        Assert.Throws<InvalidOperationException>(() =>
            new PgBoltServerOptions { DeadLetterQueue = "  " }.Queue("q").Validate("s"));
        Assert.Throws<InvalidOperationException>(() =>
            new PgBoltServerOptions { MaxHeartbeatIdleDuration = TimeSpan.Zero }.Queue("q").Validate("s"));
        Assert.Throws<InvalidOperationException>(() =>
            new PgBoltServerOptions { SlowJobWarningThreshold = TimeSpan.Zero }.Queue("q").Validate("s"));
    }
}
