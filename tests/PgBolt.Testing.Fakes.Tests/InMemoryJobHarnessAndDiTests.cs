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
}
