using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text.Json.Serialization;
using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using PgBolt.Postgres.Client;
using PgBolt.Postgres.Diagnostics;
using PgBolt.Postgres.Jobs;
using PgBolt.Postgres.Storage;
using PgBolt.Server.Runtime;

namespace PgBolt.Server.Benchmarks;

public sealed record BenchArgs(int N);

[JsonSerializable(typeof(BenchArgs))]
internal sealed partial class BenchJson : JsonSerializerContext;

/// <summary>No-op job used to isolate JobRunner overhead.</summary>
public sealed class NoopJob : IJob<BenchArgs>
{
    public Task ExecuteAsync(BenchArgs args, JobContext context, CancellationToken cancellationToken) => Task.CompletedTask;
}

public sealed class UnorderedFilterA : IJobFilter
{
    public ValueTask InvokeAsync(JobExecutingContext context, JobExecutionDelegate next) => next();
}

public sealed class UnorderedFilterB : IJobFilter
{
    public ValueTask InvokeAsync(JobExecutingContext context, JobExecutionDelegate next) => next();
}

public sealed class OrderedFilterA : IJobFilter, IOrderedJobFilter
{
    public int Order => 10;
    public ValueTask InvokeAsync(JobExecutingContext context, JobExecutionDelegate next) => next();
}

public sealed class OrderedFilterB : IJobFilter, IOrderedJobFilter
{
    public int Order => 5;
    public ValueTask InvokeAsync(JobExecutingContext context, JobExecutionDelegate next) => next();
}

/// <summary>Telemetry listeners attached during the measurement.</summary>
public enum Listeners { None, Activity, Meter, Both }

/// <summary>Measures <c>JobRunner.RunAsync</c> overhead across filters, timeouts, tracing and cancellation registration.</summary>
[MemoryDiagnoser]
public class JobRunnerBenchmarks
{
    private const string SampleTraceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    private const string SampleBaggage = "tenant=acme,region=eu-west;p=1";

    private ServiceProvider _provider = null!;
    private PgBoltInstrumentation _instrumentation = null!;
    private ActivityListener? _activityListener;
    private MeterListener? _meterListener;
    private JobRunner _runner = null!;
    private JobRunner _unorderedFilterRunner = null!;
    private JobRunner _orderedFilterRunner = null!;
    private JobRunner _timeoutRunner = null!;
    private JobRunner _linksRunner = null!;
    private LeaseKeeper _keeper = null!;
    private LeasedJob _job = null!;
    private LeasedJob _tracedJob = null!;
    private long _validUntil;

    [Params(Listeners.None, Listeners.Activity, Listeners.Meter, Listeners.Both)]
    public Listeners Subscribed { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        var services = new ServiceCollection();
        services.AddScoped<UnorderedFilterA>();
        services.AddScoped<UnorderedFilterB>();
        services.AddScoped<OrderedFilterA>();
        services.AddScoped<OrderedFilterB>();
        var registry = new JobRegistry();
        new JobsBuilder(services, registry).AddExecutor<BenchArgs, NoopJob>(
            new JobDescriptor("bench.job", "q", 3, 0, null), BenchJson.Default.BenchArgs);
        _provider = services.BuildServiceProvider(validateScopes: true);

        var retry = new RetryDecider(RetryPolicy.Custom((attempt, _) => TimeSpan.FromSeconds(10 * attempt)), NullLogger.Instance);
        var clock = new MonoClock(TimeProvider.System);
        _instrumentation = new PgBoltInstrumentation(null, TimeProvider.System, null);
        var processing = new PgBoltProcessingOptions();
        var metrics = new PgBoltMetrics(_instrumentation, new ClusterQueueStats(clock, processing), new ClusterTableStats(clock, processing));
        var scopes = _provider.GetRequiredService<IServiceScopeFactory>();
        var baseOptions = new PgBoltServerOptions().Queue("q");
        var timeoutOptions = new PgBoltServerOptions { DefaultJobTimeout = TimeSpan.FromSeconds(30) }.Queue("q");
        var linksOptions = new PgBoltServerOptions { UseActivityLinks = true }.Queue("q");

        _runner = new JobRunner(registry, scopes, new FilterPipeline([]), retry,
            baseOptions, clock, NullLoggerFactory.Instance, metrics, serverName: "bench");
        _unorderedFilterRunner = new JobRunner(registry, scopes,
            new FilterPipeline([typeof(UnorderedFilterA), typeof(UnorderedFilterB)]), retry,
            baseOptions, clock, NullLoggerFactory.Instance, metrics, serverName: "bench");
        _orderedFilterRunner = new JobRunner(registry, scopes,
            new FilterPipeline([typeof(OrderedFilterA), typeof(OrderedFilterB)]), retry,
            baseOptions, clock, NullLoggerFactory.Instance, metrics, serverName: "bench");
        _timeoutRunner = new JobRunner(registry, scopes, new FilterPipeline([]), retry,
            timeoutOptions, clock, NullLoggerFactory.Instance, metrics, serverName: "bench");
        _linksRunner = new JobRunner(registry, scopes, new FilterPipeline([]), retry,
            linksOptions, clock, NullLoggerFactory.Instance, metrics, serverName: "bench");

        _keeper = new LeaseKeeper(
            new ServerRegistration(Guid.NewGuid(), "bench", "localhost", ["q"], 1),
            new NoopStore(),
            new ExecutionTable(),
            baseOptions,
            clock,
            NullLogger.Instance,
            static () => { },
            metrics,
            new InProcessCancelSignal());
        _keeper.Start();
        _validUntil = clock.Add(clock.Now, TimeSpan.FromMinutes(1));

        _job = new LeasedJob(Guid.CreateVersion7(), Guid.NewGuid(), "bench.job", """{"N":1}""", 1, 3, null,
            ParentId: null, BatchId: null, TraceParent: null);
        _tracedJob = new LeasedJob(Guid.CreateVersion7(), Guid.NewGuid(), "bench.job", """{"N":1}""", 1, 3, null,
            ParentId: null, BatchId: null, TraceParent: SampleTraceParent)
        {
            Baggage = SampleBaggage,
        };

        if (Subscribed is Listeners.Activity or Listeners.Both)
            _activityListener = SubscribeToActivities();
        if (Subscribed is Listeners.Meter or Listeners.Both)
            _meterListener = SubscribeToMeter();

        // Sanity check: every benchmark exercises the successful Ack path.
        if (Run(_runner, _job).GetAwaiter().GetResult() is not JobOutcome.Ack)
            throw new InvalidOperationException("The benchmark job did not finish with Ack.");
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _keeper.StopAsync().GetAwaiter().GetResult();
        _activityListener?.Dispose();
        _meterListener?.Dispose();
        _provider.Dispose();
        _instrumentation.Dispose();
    }

    [Benchmark]
    public Task RunAsync_success() => Run(_runner, _job);

    [Benchmark]
    public Task RunAsync_unordered_filters() => Run(_unorderedFilterRunner, _job);

    [Benchmark]
    public Task RunAsync_ordered_filters() => Run(_orderedFilterRunner, _job);

    [Benchmark]
    public Task RunAsync_default_timeout_standalone() => Run(_timeoutRunner, _job);

    [Benchmark]
    public async Task RunAsync_default_timeout_coalesced()
    {
        var execution = _keeper.Register(_job, "q", _validUntil);
        try
        {
            await _timeoutRunner.RunAsync(execution, CancellationToken.None);
        }
        finally
        {
            _keeper.Unregister(execution);
        }
    }

    [Benchmark]
    public Task RunAsync_trace_baggage_links() => Run(_linksRunner, _tracedJob);

    [Benchmark]
    public bool LeaseKeeper_register_unregister()
    {
        var execution = _keeper.Register(_job, "q", _validUntil);
        return _keeper.Unregister(execution);
    }

    private static Task<JobOutcome> Run(JobRunner runner, LeasedJob job) =>
        runner.RunAsync(new Execution(job, "q", 0, ExecutionState.Running), CancellationToken.None);

    private static ActivityListener SubscribeToActivities()
    {
        var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == PgBoltDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(listener);
        return listener;
    }

    private MeterListener SubscribeToMeter()
    {
        var listener = new MeterListener
        {
            InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter == _instrumentation.Meter)
                    l.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<double>((_, _, _, _) => { });
        listener.SetMeasurementEventCallback<long>((_, _, _, _) => { });
        listener.Start();
        return listener;
    }

    private sealed class NoopStore : IServerStore
    {
        public Task<IReadOnlyList<LeasedJob>> DequeueAsync(string queue, int max, Guid serverId, TimeSpan lease, CancellationToken ct) =>
            Task.FromResult<IReadOnlyList<LeasedJob>>([]);
        public Task<LimitedDequeueResult> DequeueLimitedAsync(string queue, int max, Guid serverId, TimeSpan lease, CancellationToken ct) =>
            Task.FromResult(new LimitedDequeueResult([], false));
        public Task<IReadOnlyList<Guid>> AckAsync(Guid serverId, IReadOnlyList<LeaseRef> leases, CancellationToken ct) =>
            Task.FromResult<IReadOnlyList<Guid>>([]);
        public Task<FailOutcome> RetryAsync(Guid jobId, Guid leaseId, Guid serverId, TimeSpan delay, JobEventKind kind, string? message, string? exception, CancellationToken ct) =>
            Task.FromResult(FailOutcome.Retried);
        public Task<FailOutcome> FailAsync(Guid jobId, Guid leaseId, Guid serverId, JobEventKind kind, string? message, string? exception, CancellationToken ct) =>
            Task.FromResult(FailOutcome.Failed);
        public Task<FailOutcome> ConfirmCancelAsync(Guid jobId, Guid leaseId, Guid serverId, string? message, CancellationToken ct) =>
            Task.FromResult(FailOutcome.Cancelled);
        public Task<ReleaseOutcome> ReleaseAsync(Guid jobId, Guid leaseId, Guid serverId, bool ran, string? message, CancellationToken ct) =>
            Task.FromResult(ReleaseOutcome.Released);
        public Task<HeartbeatResult> HeartbeatAsync(Guid serverId, IReadOnlyCollection<LeaseRef> leases, TimeSpan lease, CancellationToken ct) =>
            Task.FromResult(new HeartbeatResult(true, []));
        public Task RegisterServerAsync(ServerRegistration server, CancellationToken ct) => Task.CompletedTask;
        public Task RemoveServerAsync(Guid serverId, CancellationToken ct) => Task.CompletedTask;
        public Task<PromoteResult> PromoteDueAsync(int batchSize, CancellationToken ct) => Task.FromResult(new PromoteResult(0, []));
        public Task<int> SweepExpiredLeasesAsync(int batchSize, CancellationToken ct) => Task.FromResult(0);
        public Task<IReadOnlyList<string>> PublishJobTypesAsync(IReadOnlyList<JobTypeRecord> types, string publishedBy, CancellationToken ct) =>
            Task.FromResult<IReadOnlyList<string>>([]);
        public Task<IReadOnlyList<string>> GetJobTypeNamesByQueuesAsync(IReadOnlyList<string> queues, CancellationToken ct) =>
            Task.FromResult<IReadOnlyList<string>>([]);
        public Task<IReadOnlyList<QueueDefaultConflict>> SyncQueueDefaultsAsync(IReadOnlyList<QueueDefault> defaults, string publishedBy, CancellationToken ct) =>
            Task.FromResult<IReadOnlyList<QueueDefaultConflict>>([]);
        public Task<IReadOnlyList<ActiveQueueSetting>> GetActiveQueueSettingsAsync(CancellationToken ct) =>
            Task.FromResult<IReadOnlyList<ActiveQueueSetting>>([]);
        public Task<DateTime?> TryClaimMaintenanceAsync(string name, TimeSpan interval, CancellationToken ct) =>
            Task.FromResult<DateTime?>(null);
        public Task CompleteMaintenanceAsync(string name, DateTime claimedAt, string? error, TimeSpan? retryDelay, CancellationToken ct) =>
            Task.CompletedTask;
        public Task<RecurringTickResult> TickRecurringAsync(int batchSize, int maxFires, TimeSpan misfireThreshold, CancellationToken ct) =>
            Task.FromResult(RecurringTickResult.Empty);
        public Task<RecurringSyncResult> SyncRecurringAsync(string owner, IReadOnlyList<PgBolt.Postgres.Recurring.RecurringDefinition> definitions, Microsoft.Extensions.Logging.ILogger logger, CancellationToken ct) =>
            Task.FromResult(new RecurringSyncResult([], [], [], []));
        public Task<CompletionCountResult> CountCompletionsAsync(int batchSize, CancellationToken ct) =>
            Task.FromResult(CompletionCountResult.Empty);
        public Task<ResolveResult> ResolveAsync(int batchSize, int rowBudget, TimeSpan retryDelay, CancellationToken ct) =>
            Task.FromResult(ResolveResult.Empty);
        public Task<CancelMembersResult> CancelMembersAsync(int portion, int rowBudget, int maxTransactions, TimeSpan retryDelay, CancellationToken ct) =>
            Task.FromResult(CancelMembersResult.Empty);
        public Task<TimeSpan?> OldestCompletionAgeAsync(CancellationToken ct) => Task.FromResult<TimeSpan?>(null);
        public Task<bool> HasReadyCompletionsAsync(CancellationToken ct) => Task.FromResult(false);
        public Task FlushOutcomeStatsAsync(IReadOnlyList<OutcomeStatsRow> rows, CancellationToken ct) => Task.CompletedTask;
        public Task SnapshotQueueStatsAsync(CancellationToken ct) => Task.CompletedTask;
        public Task<QueueStatsSnapshot> ReadQueueStatsAsync(CancellationToken ct) => Task.FromResult(new QueueStatsSnapshot([], 0));
        public Task<IReadOnlyList<TableStatsRow>> ReadTableStatsAsync(CancellationToken ct) => Task.FromResult<IReadOnlyList<TableStatsRow>>([]);
        public Task<int> TrimStatsAsync(TimeSpan retention, int limit, CancellationToken ct) => Task.FromResult(0);
    }
}
