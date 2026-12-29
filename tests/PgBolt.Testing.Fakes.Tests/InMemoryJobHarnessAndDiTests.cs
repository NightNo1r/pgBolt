using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;

namespace PgBolt.Testing.Fakes.Tests;

public sealed class InMemoryJobHarnessAndDiTests
{
    private sealed class CapturingEmailJob : IJob<SendEmailArgs>
    {
        public SendEmailArgs? ReceivedArgs { get; private set; }
        public JobContext? ReceivedContext { get; private set; }
        public bool WasCancelled { get; private set; }

        public Task ExecuteAsync(SendEmailArgs args, JobContext context, CancellationToken cancellationToken)
        {
            ReceivedArgs = args;
            ReceivedContext = context;
            WasCancelled = cancellationToken.IsCancellationRequested;
            return Task.CompletedTask;
        }
    }

    private sealed class DelayJob : IJob<PlainArgs>
    {
        public async Task ExecuteAsync(PlainArgs args, JobContext context, CancellationToken cancellationToken)
        {
            await Task.Delay(TimeSpan.FromSeconds(30), cancellationToken);
        }
    }

    private sealed class DomainUpcaster : IJobArgsUpcaster
    {
        public bool CanUpcast(string jobType) => jobType == "send-email";

        public ReadOnlyMemory<byte> Upcast(string jobType, ReadOnlyMemory<byte> argsUtf8)
        {
            var json = Encoding.UTF8.GetString(argsUtf8.Span).Replace("old@example.com", "new@example.com", StringComparison.Ordinal);
            return Encoding.UTF8.GetBytes(json);
        }
    }

    private sealed class StepUpcaster(string from, string to) : IJobArgsUpcaster
    {
        public bool CanUpcast(string jobType) => jobType == "send-email";

        public ReadOnlyMemory<byte> Upcast(string jobType, ReadOnlyMemory<byte> argsUtf8)
        {
            var json = Encoding.UTF8.GetString(argsUtf8.Span).Replace(from, to, StringComparison.Ordinal);
            return Encoding.UTF8.GetBytes(json);
        }
    }

    private sealed class RecordingEnqueueFilter : IEnqueueFilter
    {
        public ValueTask<EnqueueResult> InvokeAsync(JobEnqueuingContext context, JobEnqueueDelegate next)
        {
            context.Headers["di-filter"] = "applied";
            return next();
        }
    }

    private sealed class KeyedHeaderFilter(string tag) : IEnqueueFilter
    {
        public ValueTask<EnqueueResult> InvokeAsync(JobEnqueuingContext context, JobEnqueueDelegate next)
        {
            context.Headers[$"filter-{tag}"] = "yes";
            return next();
        }
    }

    [Fact]
    public async Task ExecuteAsync_PopulatesJobContextAndDefaultsLogger()
    {
        var job = new CapturingEmailJob();
        var jobId = JobId.New();
        var parentId = JobId.New();
        var batchId = BatchId.New();
        var headers = new Dictionary<string, string> { ["tenant"] = "acme" };

        await InMemoryJobHarness.ExecuteAsync(
            job,
            new SendEmailArgs("u@example.com", "Hello"),
            new JobHarnessOptions
            {
                JobId = jobId,
                Attempt = 2,
                MaxAttempts = 5,
                Headers = headers,
                ParentId = parentId,
                BatchId = batchId,
            },
            TestContext.Current.CancellationToken);

        Assert.Equal("u@example.com", job.ReceivedArgs!.To);
        var ctx = job.ReceivedContext!;
        Assert.Equal(jobId, ctx.JobId);
        Assert.Equal("send-email", ctx.JobName);
        Assert.Equal("emails", ctx.Queue);
        Assert.Equal(2, ctx.Attempt);
        Assert.Equal(5, ctx.MaxAttempts);
        Assert.Equal(parentId, ctx.ParentId);
        Assert.Equal(batchId, ctx.BatchId);
        Assert.Equal("acme", ctx.Headers!["tenant"]);
        Assert.Same(NullLogger.Instance, ctx.Logger);
        Assert.False(job.WasCancelled);
    }

    [Fact]
    public async Task ExecuteAsync_FromServiceProvider_AppliesRegisteredUpcaster()
    {
        var services = new ServiceCollection();
        services.AddSingleton<CapturingEmailJob>();
        services.AddSingleton<IJobArgsUpcaster, DomainUpcaster>();
        using var provider = services.BuildServiceProvider();

        await InMemoryJobHarness.ExecuteAsync<CapturingEmailJob, SendEmailArgs>(
            provider,
            new SendEmailArgs("old@example.com", "Migrated"),
            ct: TestContext.Current.CancellationToken);

        var job = provider.GetRequiredService<CapturingEmailJob>();
        Assert.Equal("new@example.com", job.ReceivedArgs!.To);
    }

    [Fact]
    public async Task ExecuteAsync_WithTimeout_CancelsToken()
    {
        var job = new DelayJob();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            InMemoryJobHarness.ExecuteAsync(
                job,
                new PlainArgs("slow"),
                new JobHarnessOptions { Timeout = TimeSpan.FromMilliseconds(25) },
                TestContext.Current.CancellationToken));

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            InMemoryJobHarness.ExecuteAsync(
                job,
                new PlainArgs("bad"),
                new JobHarnessOptions { Timeout = TimeSpan.FromSeconds(-1) },
                TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task AddPgBoltFakes_RegistersSharedSingletonsAndUsesTimeProvider()
    {
        var start = new DateTimeOffset(2026, 7, 1, 0, 0, 0, TimeSpan.Zero);
        var time = new FakeTimeProvider(start);
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(time);
        services.AddPgBoltFakes();
        services.AddPgBoltFakes(); // idempotent

        using var provider = services.BuildServiceProvider();

        var fakeClient = provider.GetRequiredService<FakeJobClient>();
        var client = provider.GetRequiredService<IJobClient>();
        Assert.Same(fakeClient, client);

        var fakeRecurring = provider.GetRequiredService<FakeRecurringJobManager>();
        var recurring = provider.GetRequiredService<IRecurringJobManager>();
        Assert.Same(fakeRecurring, recurring);

        var fakeQueueSettings = provider.GetRequiredService<FakeQueueSettingsManager>();
        var queueSettings = provider.GetRequiredService<IQueueSettingsManager>();
        Assert.Same(fakeQueueSettings, queueSettings);

        await client.EnqueueAsync(new PlainArgs("clock"), ct: TestContext.Current.CancellationToken);
        Assert.Equal(start, Assert.Single(fakeClient.Jobs).CreatedAt);
    }

    [Fact]
    public async Task AddPgBoltFakes_WiresRegisteredEnqueueFilters()
    {
        var services = new ServiceCollection();
        services.AddSingleton<IEnqueueFilter, RecordingEnqueueFilter>();
        services.AddPgBoltFakes();
        using var provider = services.BuildServiceProvider();

        var client = provider.GetRequiredService<IJobClient>();
        var res = await client.EnqueueAsync(new PlainArgs("filtered"), ct: TestContext.Current.CancellationToken);
        var info = await client.GetAsync(res.Id!.Value, TestContext.Current.CancellationToken);
        Assert.Equal("applied", info!.Headers!["di-filter"]);
    }

    [Fact]
    public async Task ExecuteAsync_AppliesChainedUpcastersInOrderViaDiAndOptions()
    {
        var services = new ServiceCollection();
        services.AddSingleton<CapturingEmailJob>();
        services.AddSingleton<IJobArgsUpcaster>(new StepUpcaster("v1", "v2"));
        services.AddSingleton<IJobArgsUpcaster>(new StepUpcaster("v2", "v3"));
        using var provider = services.BuildServiceProvider();

        await InMemoryJobHarness.ExecuteAsync<CapturingEmailJob, SendEmailArgs>(
            provider,
            new SendEmailArgs("v1@example.com", "Chain"),
            ct: TestContext.Current.CancellationToken);

        Assert.Equal("v3@example.com", provider.GetRequiredService<CapturingEmailJob>().ReceivedArgs!.To);

        var directJob = new CapturingEmailJob();
        await InMemoryJobHarness.ExecuteAsync(
            directJob,
            new SendEmailArgs("v1@example.com", "OptionsChain"),
            new JobHarnessOptions
            {
                Upcasters = [new StepUpcaster("v1", "v2"), new StepUpcaster("v2", "v3")],
            },
            TestContext.Current.CancellationToken);

        Assert.Equal("v3@example.com", directJob.ReceivedArgs!.To);

        var combinedJob = new CapturingEmailJob();
        await InMemoryJobHarness.ExecuteAsync(
            combinedJob,
            new SendEmailArgs("v1@example.com", "Combined"),
            new JobHarnessOptions
            {
                Upcaster = new StepUpcaster("v1", "v2"),
                Upcasters = [new StepUpcaster("v2", "v3")],
            },
            TestContext.Current.CancellationToken);

        Assert.Equal("v3@example.com", combinedJob.ReceivedArgs!.To);
    }

    [Fact]
    public async Task ExecuteAsync_UpcasterWithExplicitJsonOptions_OverridesStaticJobMetadataTypeInfo()
    {
        var job = new CapturingEmailJob();
        var customOptions = new System.Text.Json.JsonSerializerOptions
        {
            PropertyNamingPolicy = System.Text.Json.JsonNamingPolicy.SnakeCaseLower,
            TypeInfoResolver = SnakeCaseTestJsonContext.Default,
        };

        await InMemoryJobHarness.ExecuteAsync(
            job,
            new SendEmailArgs("a@example.com", "Before"),
            new JobHarnessOptions
            {
                JsonOptions = customOptions,
                Upcaster = new StepUpcaster("\"to\":\"a@example.com\"", "\"to\":\"snake-upcast@example.com\""),
            },
            TestContext.Current.CancellationToken);

        Assert.Equal("snake-upcast@example.com", job.ReceivedArgs!.To);
    }

    [Fact]
    public async Task ExecuteAsync_HooksAndInitialCheckpoint_RecordsProgressCheckpointAndHeartbeats()
    {
        var recorder = new JobExecutionRecorder();
        var initial = Encoding.UTF8.GetBytes("cursor:10");
        var job = new HookUsingJob();

        await InMemoryJobHarness.ExecuteAsync(
            job,
            new PlainArgs("work"),
            new JobHarnessOptions
            {
                InitialCheckpointUtf8 = initial,
                Recorder = recorder,
            },
            TestContext.Current.CancellationToken);

        Assert.Equal("cursor:10", job.ObservedInitialCheckpoint);
        Assert.Equal([(25, "quarter"), (100, "done")], recorder.ProgressHistory);
        Assert.Equal("cursor:99", Encoding.UTF8.GetString(recorder.LatestCheckpointUtf8.Span));
        Assert.Equal(2, recorder.HeartbeatCount);
    }

    [Fact]
    public async Task ExecuteAsync_PayloadProtector_RoundTripsBeforeExecution()
    {
        var protector = new XorProtector();
        var job = new CapturingEmailJob();

        await InMemoryJobHarness.ExecuteAsync(
            job,
            new SendEmailArgs("secret@example.com", "TopSecret"),
            new JobHarnessOptions { PayloadProtector = protector },
            TestContext.Current.CancellationToken);

        Assert.Equal(1, protector.ProtectCount);
        Assert.Equal(1, protector.UnprotectCount);
        Assert.Equal("secret@example.com", job.ReceivedArgs!.To);
        Assert.Equal("TopSecret", job.ReceivedArgs.Subject);

        var services = new ServiceCollection();
        services.AddSingleton<CapturingEmailJob>();
        services.AddSingleton<IJobPayloadProtector>(protector);
        using var provider = services.BuildServiceProvider();

        await InMemoryJobHarness.ExecuteAsync<CapturingEmailJob, SendEmailArgs>(
            provider,
            new SendEmailArgs("di-secret@example.com", "S"),
            ct: TestContext.Current.CancellationToken);

        Assert.Equal(2, protector.ProtectCount);
        Assert.Equal(2, protector.UnprotectCount);
    }

    [Fact]
    public async Task ExecuteAsync_FailureHandler_InvokedOnlyOnFinalAttempt()
    {
        var handler = new RecordingFailureHandler();
        var failing = new FailingJob(new InvalidOperationException("boom"));

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            InMemoryJobHarness.ExecuteAsync(
                failing,
                new PlainArgs("retry"),
                new JobHarnessOptions { Attempt = 1, MaxAttempts = 3, FailureHandler = handler },
                TestContext.Current.CancellationToken));
        Assert.Empty(handler.Failures);

        var jobId = JobId.New();
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            InMemoryJobHarness.ExecuteAsync(
                failing,
                new PlainArgs("final"),
                new JobHarnessOptions { JobId = jobId, Attempt = 3, MaxAttempts = 3, FailureHandler = handler },
                TestContext.Current.CancellationToken));

        var failure = Assert.Single(handler.Failures);
        Assert.Equal(jobId, failure.JobId);
        Assert.Equal("boom", failure.ErrorMessage);
        Assert.Equal("exhausted", failure.FailureKind);

        var aborted = new FailingJob(new JobAbortedException("bad-input"));
        await Assert.ThrowsAsync<JobAbortedException>(() =>
            InMemoryJobHarness.ExecuteAsync(
                aborted,
                new PlainArgs("abort"),
                new JobHarnessOptions { Attempt = 3, MaxAttempts = 3, FailureHandler = handler },
                TestContext.Current.CancellationToken));
        Assert.Equal("aborted", handler.Failures[^1].FailureKind);
    }

    [Fact]
    public async Task ExecuteAsync_Aborted_InvokesFailure()
    {
        var handler = new RecordingFailureHandler();
        var aborted = new FailingJob(new JobAbortedException("invalid-payload"));

        await Assert.ThrowsAsync<JobAbortedException>(() =>
            InMemoryJobHarness.ExecuteAsync(
                aborted,
                new PlainArgs("abort-early"),
                new JobHarnessOptions { Attempt = 1, MaxAttempts = 3, FailureHandler = handler },
                TestContext.Current.CancellationToken));

        var failure = Assert.Single(handler.Failures);
        Assert.Equal("aborted", failure.FailureKind);
        Assert.Equal(1, failure.Attempt);
        Assert.Equal(3, failure.MaxAttempts);
    }

    [Fact]
    public async Task AddKeyedPgBoltFakes_UsesKeyedFilters()
    {
        var services = new ServiceCollection();
        services.AddSingleton<IEnqueueFilter>(new KeyedHeaderFilter("unkeyed"));
        services.AddKeyedSingleton<IEnqueueFilter>("a", new KeyedHeaderFilter("a"));
        services.AddKeyedSingleton<IEnqueueFilter>("b", new KeyedHeaderFilter("b"));
        services.AddKeyedPgBoltFakes("a");
        services.AddKeyedPgBoltFakes("b");

        using var provider = services.BuildServiceProvider();
        var ct = TestContext.Current.CancellationToken;

        var clientA = provider.GetRequiredKeyedService<IJobClient>("a");
        var clientB = provider.GetRequiredKeyedService<IJobClient>("b");

        var resA = await clientA.EnqueueAsync(new PlainArgs("a"), ct: ct);
        var resB = await clientB.EnqueueAsync(new PlainArgs("b"), ct: ct);

        var headersA = (await clientA.GetAsync(resA.Id!.Value, ct))!.Headers!;
        var headersB = (await clientB.GetAsync(resB.Id!.Value, ct))!.Headers!;

        Assert.Equal("yes", headersA["filter-a"]);
        Assert.False(headersA.ContainsKey("filter-b"));
        Assert.False(headersA.ContainsKey("filter-unkeyed"));

        Assert.Equal("yes", headersB["filter-b"]);
        Assert.False(headersB.ContainsKey("filter-a"));
        Assert.False(headersB.ContainsKey("filter-unkeyed"));
    }

    [Fact]
    public async Task AddKeyedPgBoltFakes_RegistersIsolatedKeyedSingletons()
    {
        var start = new DateTimeOffset(2026, 8, 1, 0, 0, 0, TimeSpan.Zero);
        var time = new FakeTimeProvider(start);
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(time);
        services.AddKeyedPgBoltFakes("tenant-a");
        services.AddKeyedPgBoltFakes("tenant-b");

        using var provider = services.BuildServiceProvider();

        var clientA = provider.GetRequiredKeyedService<IJobClient>("tenant-a");
        var fakeClientA = provider.GetRequiredKeyedService<FakeJobClient>("tenant-a");
        var clientB = provider.GetRequiredKeyedService<IJobClient>("tenant-b");
        Assert.Same(fakeClientA, clientA);
        Assert.NotSame(clientA, clientB);

        Assert.Same(
            provider.GetRequiredKeyedService<FakeRecurringJobManager>("tenant-a"),
            provider.GetRequiredKeyedService<IRecurringJobManager>("tenant-a"));
        Assert.Same(
            provider.GetRequiredKeyedService<FakeQueueSettingsManager>("tenant-a"),
            provider.GetRequiredKeyedService<IQueueSettingsManager>("tenant-a"));

        await clientA.EnqueueAsync(new PlainArgs("only-a"), ct: TestContext.Current.CancellationToken);
        Assert.Single(fakeClientA.Jobs);
        Assert.Equal(start, fakeClientA.Jobs[0].CreatedAt);
        Assert.Empty(provider.GetRequiredKeyedService<FakeJobClient>("tenant-b").Jobs);
    }

    private sealed class HookUsingJob : IJob<PlainArgs>
    {
        public string? ObservedInitialCheckpoint { get; private set; }

        public async Task ExecuteAsync(PlainArgs args, JobContext context, CancellationToken cancellationToken)
        {
            ObservedInitialCheckpoint = Encoding.UTF8.GetString(context.CheckpointUtf8.Span);
            await context.ReportProgressAsync(25, "quarter", cancellationToken);
            context.Heartbeat();
            await context.SaveCheckpointAsync(Encoding.UTF8.GetBytes("cursor:99"), cancellationToken);
            context.Heartbeat();
            await context.ReportProgressAsync(100, "done", cancellationToken);
        }
    }

    private sealed class XorProtector : IJobPayloadProtector
    {
        public int ProtectCount { get; private set; }
        public int UnprotectCount { get; private set; }

        public ReadOnlyMemory<byte> Protect(string jobType, ReadOnlyMemory<byte> plainUtf8)
        {
            ProtectCount++;
            return Xor(plainUtf8.Span);
        }

        public ReadOnlyMemory<byte> Unprotect(string jobType, ReadOnlyMemory<byte> storedUtf8)
        {
            UnprotectCount++;
            return Xor(storedUtf8.Span);
        }

        private static byte[] Xor(ReadOnlySpan<byte> input)
        {
            var output = new byte[input.Length];
            for (var i = 0; i < input.Length; i++)
            {
                output[i] = (byte)(input[i] ^ 0x5A);
            }

            return output;
        }
    }

    private sealed class FailingJob(Exception exception) : IJob<PlainArgs>
    {
        public Task ExecuteAsync(PlainArgs args, JobContext context, CancellationToken cancellationToken) =>
            Task.FromException(exception);
    }

    private sealed class RecordingFailureHandler : IJobFailureHandler
    {
        public List<JobFailureContext> Failures { get; } = [];

        public ValueTask OnJobFailedAsync(JobFailureContext context, CancellationToken ct)
        {
            Failures.Add(context);
            return ValueTask.CompletedTask;
        }
    }
}
