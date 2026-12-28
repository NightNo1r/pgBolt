using System.Text;
using System.Text.Json.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Npgsql;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using PgBolt;
using PgBolt.AotSmoke;
using PgBolt.Postgres.Hosting;
using PgBolt.Postgres.Storage;
using PgBolt.Server;

[assembly: PgBoltJsonContext(typeof(AotSmokeJsonContext))]

return await AotSmokeProgram.MainAsync(args);

namespace PgBolt.AotSmoke
{
    [Job("aot.smoke", Queue = AotSmokeProgram.QueueName, MaxAttempts = 2)]
    public sealed record AotSmokeArgs(string Message, bool ExpectHeader = false);

    [JsonSerializable(typeof(AotSmokeArgs))]
    internal sealed partial class AotSmokeJsonContext : JsonSerializerContext;

    public sealed class AotSmokeJob(AotSmokeProbe probe) : IJob<AotSmokeArgs>
    {
        public async Task ExecuteAsync(AotSmokeArgs args, JobContext context, CancellationToken cancellationToken)
        {
            if (args.ExpectHeader && (context.Headers is null || !context.Headers.TryGetValue("x-aot-trace", out var value) || value != "ok"))
            {
                throw new InvalidOperationException("Expected header x-aot-trace=ok was missing.");
            }

            await context.ReportProgressAsync(50, "halfway", cancellationToken);
            await context.SaveCheckpointAsync("""{"stage":1}"""u8.ToArray(), cancellationToken);
            context.Heartbeat();
            await context.ReportProgressAsync(100, "done", cancellationToken);
            probe.Record(context.JobId, args.Message);
        }
    }

    public sealed class AotSmokeProbe
    {
        private readonly object _gate = new();
        private readonly Dictionary<JobId, string> _completed = [];

        public void Record(JobId id, string message)
        {
            lock (_gate)
            {
                _completed[id] = message;
            }
        }

        public bool HasCompleted(JobId id)
        {
            lock (_gate)
            {
                return _completed.ContainsKey(id);
            }
        }
    }

    public sealed class AotFailureHandler : IJobFailureHandler
    {
        public ValueTask OnJobFailedAsync(JobFailureContext context, CancellationToken ct) => ValueTask.CompletedTask;
    }

    public sealed class AotPayloadProtector : IJobPayloadProtector
    {
        private const byte XorKey = 0x5A;

        public ReadOnlyMemory<byte> Protect(string jobType, ReadOnlyMemory<byte> plainUtf8) => Transform(plainUtf8.Span);

        public ReadOnlyMemory<byte> Unprotect(string jobType, ReadOnlyMemory<byte> storedUtf8) => Transform(storedUtf8.Span);

        private static byte[] Transform(ReadOnlySpan<byte> input)
        {
            var output = new byte[input.Length];
            for (var i = 0; i < input.Length; i++)
            {
                output[i] = (byte)(input[i] ^ XorKey);
            }

            return output;
        }
    }

    internal static class AotSmokeProgram
    {
        public const string QueueName = "aot";
        private const string ServerName = "aot-smoke-server";
        private const string DefaultSchema = "pgbolt_aot_smoke";

        public static async Task<int> MainAsync(string[] args)
        {
            var (connectionString, schema, selfTest) = ParseArgs(args);
            if (selfTest || string.IsNullOrWhiteSpace(connectionString))
            {
                return RunSelfTest();
            }

            return await RunLiveSmokeAsync(connectionString, schema);
        }

        private static (string? ConnectionString, string Schema, bool SelfTest) ParseArgs(string[] args)
        {
            string? connectionString = Environment.GetEnvironmentVariable("PGBOLT_CONNECTION");
            var schema = DefaultSchema;
            var selfTest = false;

            for (var i = 0; i < args.Length; i++)
            {
                switch (args[i])
                {
                    case "--self-test":
                        selfTest = true;
                        break;
                    case "--connection" when i + 1 < args.Length:
                        connectionString = args[++i];
                        break;
                    case "--schema" when i + 1 < args.Length:
                        schema = args[++i];
                        break;
                }
            }

            return (connectionString, schema, selfTest);
        }

        private static int RunSelfTest()
        {
            var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
            ConfigureServices(builder.Services, dataSource: null, connectionString: "Host=localhost;Database=unused", DefaultSchema, offline: true);

            using var host = builder.Build();
            var sp = host.Services;

            _ = sp.GetRequiredService<IJobClient>();
            _ = sp.GetRequiredService<IRecurringJobManager>();
            _ = sp.GetRequiredService<IQueueSettingsManager>();
            _ = sp.GetRequiredService<IJobFailureHandler>();
            var protector = sp.GetRequiredService<IJobPayloadProtector>();
            _ = sp.GetRequiredService<PgBoltDatabaseHealthCheck>();
            _ = sp.GetRequiredService<PgBoltWorkerHealthCheck>();
            _ = sp.GetRequiredService<PgBoltLivenessHealthCheck>();
            _ = sp.GetRequiredService<HealthCheckService>();
            _ = sp.GetRequiredService<TracerProvider>();
            _ = sp.GetRequiredService<MeterProvider>();

            var sample = """{"Message":"self-test"}"""u8.ToArray();
            var protectedBytes = protector.Protect("aot.smoke", sample);
            var roundtrip = protector.Unprotect("aot.smoke", protectedBytes);
            if (!roundtrip.Span.SequenceEqual(sample))
            {
                Console.Error.WriteLine("Payload protector roundtrip mismatch.");
                return 1;
            }

            Console.WriteLine("AOT_SMOKE_SELF_TEST_OK");
            return 0;
        }

        private static async Task<int> RunLiveSmokeAsync(string connectionString, string schema)
        {
            var dsBuilder = new NpgsqlSlimDataSourceBuilder(connectionString);
            dsBuilder.EnableArrays();
            await using var dataSource = dsBuilder.Build();

            var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
            ConfigureServices(builder.Services, dataSource, connectionString: null, schema, offline: false);

            using var host = builder.Build();
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            var ct = cts.Token;

            await host.StartAsync(ct);
            try
            {
                var sp = host.Services;
                var client = sp.GetRequiredService<IJobClient>();
                var probe = sp.GetRequiredService<AotSmokeProbe>();
                var store = sp.GetRequiredService<PgBoltStore>();
                var recurring = sp.GetRequiredService<IRecurringJobManager>();
                var queueSettings = sp.GetRequiredService<IQueueSettingsManager>();
                var healthChecks = sp.GetRequiredService<HealthCheckService>();

                // 1. Single job with headers, progress, checkpoint, heartbeat, and audit log.
                var enqueueResult = await client.EnqueueAsync(
                    new AotSmokeArgs("hello-aot", ExpectHeader: true),
                    new EnqueueOptions
                    {
                        Headers = new Dictionary<string, string> { ["x-aot-trace"] = "ok" },
                    },
                    ct);
                var jobId = enqueueResult.Id ?? throw new InvalidOperationException("Enqueue did not return a job ID.");
                await WaitForAsync(() => probe.HasCompleted(jobId), "single AOT smoke job completion", ct);

                var jobInfo = await client.GetAsync(jobId, ct) ?? throw new InvalidOperationException("Job not found after completion.");
                if (jobInfo.State != JobState.Succeeded || jobInfo.Progress != 100 || jobInfo.ProgressMessage != "done")
                {
                    throw new InvalidOperationException($"Unexpected job state/progress: {jobInfo.State}, {jobInfo.Progress}, {jobInfo.ProgressMessage}");
                }

                var auditId = await store.WriteAuditLogAsync("aot-smoke", "smoke.verify", "job", jobId.ToString(), details: "ok", ct: ct);
                var audits = await store.ListAuditLogsAsync(limit: 5, targetType: "job", targetId: jobId.ToString(), ct: ct);
                if (audits.Count == 0 || audits[0].Id != auditId)
                {
                    throw new InvalidOperationException("Audit log entry not found.");
                }

                // 2. EnqueueManyAsync.
                var many = await client.EnqueueManyAsync([new AotSmokeArgs("many-1"), new AotSmokeArgs("many-2")], ct: ct);
                if (many.Count != 2)
                {
                    throw new InvalidOperationException($"Expected 2 enqueued jobs, got {many.Count}.");
                }

                // 3. Streaming open batch: CreateOpenBatchAsync + AddManyToBatchAsync + SealBatchAsync.
                var batchId = await client.CreateOpenBatchAsync(new BatchOptions(Timeout: TimeSpan.FromMinutes(5)), ct);
                var members = await client.AddManyToBatchAsync(batchId, [new AotSmokeArgs("batch-1"), new AotSmokeArgs("batch-2")], ct: ct);
                if (members.Count != 2)
                {
                    throw new InvalidOperationException($"Expected 2 batch members, got {members.Count}.");
                }

                if (!await client.SealBatchAsync(batchId, ct))
                {
                    throw new InvalidOperationException("SealBatchAsync returned false.");
                }

                // 4. Recurring job add/update + trigger.
                const string recurringId = "aot.smoke.daily";
                await recurring.AddOrUpdateAsync(recurringId, "0 3 * * *", new AotSmokeArgs("recurring"), ct: ct);
                var triggerResult = await recurring.TriggerAsync(recurringId, ct);
                if (triggerResult?.Id is null)
                {
                    throw new InvalidOperationException("Recurring TriggerAsync did not enqueue a job.");
                }

                // 5. Queue settings pause/resume/rate limit.
                await queueSettings.PauseQueueAsync(QueueName, ct);
                await queueSettings.ResumeQueueAsync(QueueName, ct);
                await queueSettings.SetClusterRateLimitAsync(QueueName, 100.0, ct);
                await queueSettings.SetClusterRateLimitAsync(QueueName, null, ct);

                // 6. Health checks.
                var report = await healthChecks.CheckHealthAsync(ct);
                foreach (var name in new[] { "pgbolt-db", "pgbolt-worker", "pgbolt-liveness" })
                {
                    if (!report.Entries.TryGetValue(name, out var entry) || entry.Status == HealthStatus.Unhealthy)
                    {
                        throw new InvalidOperationException($"Health check '{name}' reported unhealthy or missing: {entry.Status} {entry.Description}");
                    }
                }

                Console.WriteLine("AOT_SMOKE_OK");
                return 0;
            }
            finally
            {
                await host.StopAsync(CancellationToken.None);
            }
        }

        private static void ConfigureServices(
            IServiceCollection services,
            NpgsqlDataSource? dataSource,
            string? connectionString,
            string schema,
            bool offline)
        {
            services.AddSingleton<AotSmokeProbe>();
            services.AddSingleton<IJobFailureHandler, AotFailureHandler>();
            services.AddSingleton<IJobPayloadProtector, AotPayloadProtector>();

            services.AddPgBolt(o =>
            {
                if (dataSource is not null)
                {
                    o.DataSource = dataSource;
                }
                else
                {
                    o.ConnectionString = connectionString;
                }

                o.Schema = schema;
                o.AutoMigrate = !offline;
                o.EnsurePartitionsOnStartup = !offline;
                o.AddJobs(PgBoltJobRegistry.Register);
            });

            services.AddPgBoltServer(ServerName, o =>
            {
                o.Workers = 4;
                o.Queue(QueueName);
            });

            services.AddHealthChecks()
                .AddPgBoltHealthChecks(dbName: "pgbolt-db", workerName: "pgbolt-worker")
                .AddPgBoltLivenessHealthCheck(name: "pgbolt-liveness");

            services.AddSingleton(_ => Sdk.CreateTracerProviderBuilder()
                .AddPgBoltInstrumentation()
                .Build());
            services.AddSingleton(_ => Sdk.CreateMeterProviderBuilder()
                .AddPgBoltInstrumentation(o => o.CardinalityLimit = 64)
                .Build());
        }

        private static async Task WaitForAsync(Func<bool> predicate, string description, CancellationToken ct)
        {
            var deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(30);
            while (!predicate())
            {
                if (DateTimeOffset.UtcNow >= deadline)
                {
                    throw new TimeoutException($"Timed out waiting for {description}.");
                }

                await Task.Delay(50, ct);
            }
        }
    }
}
