using Microsoft.CodeAnalysis.CSharp.Testing;
using Microsoft.CodeAnalysis.Testing;
using PgBolt.Generators.Analysis;
using static PgBolt.Generators.Tests.AnalyzerVerifier;

namespace PgBolt.Generators.Tests;

public sealed class ProductionDiagnosticsTests
{
    private const string Usings = """
        using System.Threading;
        using System.Threading.Tasks;
        using System.Text.Json.Serialization;
        using PgBolt;

        """;

    private const string Context = """

        [JsonSerializable(typeof(A))]
        public abstract partial class AppJson : JsonSerializerContext { protected AppJson() : base(null) { } }
        """;

    private const string AliasStub = """
        namespace PgBolt
        {
            [System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Struct, AllowMultiple = true, Inherited = false)]
            public sealed class JobAliasAttribute : System.Attribute
            {
                public JobAliasAttribute(string name) => Name = name;
                public string Name { get; }
            }
        }
        """;

    [Fact]
    public Task Enqueue_non_job_args_BOLT012() => VerifyAsync(Usings + """
        [assembly: PgBoltJsonContext(typeof(AppJson))]
        [Job("a.job")] public sealed record A(int X);
        public sealed record NotAJob(int X);

        public static class S
        {
            public static async Task Bad(IJobClient c)
            {
                await {|#0:c.EnqueueAsync(new NotAJob(1))|};
                await {|#1:c.EnqueueManyAsync(new[] { new NotAJob(1) })|};
                await {|#2:c.Workflow().Enqueue(new NotAJob(1))|}.SubmitAsync();
            }

            public static async Task Ok(IJobClient c) => await c.EnqueueAsync(new A(1));

            public static void Recurring(PgBolt.Postgres.PgBoltOptions o) =>
                {|#3:o.AddRecurring("r", "* * * * *", new NotAJob(1))|};

            public static Task OpenGeneric<T>(IJobClient c, T args) => c.EnqueueAsync(args);
        }
        """ + Context,
        Diagnostic(Diagnostics.CallArgsNotJob).WithLocation(0).WithArguments("NotAJob", "EnqueueAsync"),
        Diagnostic(Diagnostics.CallArgsNotJob).WithLocation(1).WithArguments("NotAJob", "EnqueueManyAsync"),
        Diagnostic(Diagnostics.CallArgsNotJob).WithLocation(2).WithArguments("NotAJob", "Enqueue"),
        Diagnostic(Diagnostics.CallArgsNotJob).WithLocation(3).WithArguments("NotAJob", "AddRecurring"));

    [Fact]
    public Task Workflow_ContinueWith_non_job_args_BOLT012() => VerifyAsync(Usings + """
        [assembly: PgBoltJsonContext(typeof(AppJson))]
        [Job("a.job")] public sealed record A(int X);
        public sealed record NotAJob(int X);

        public static class S
        {
            public static async Task Bad(IJobClient c) =>
                await {|#0:c.Workflow().Enqueue(new A(1)).ContinueWith(new NotAJob(2))|}.SubmitAsync();
        }
        """ + Context,
        Diagnostic(Diagnostics.CallArgsNotJob).WithLocation(0).WithArguments("NotAJob", "ContinueWith"));

    [Fact]
    public Task EnqueueMany_and_AddOrUpdateAsync_non_job_args_BOLT012() => VerifyAsync(Usings + """
        [assembly: PgBoltJsonContext(typeof(AppJson))]
        [Job("a.job")] public sealed record A(int X);
        public sealed record NotAJob(int X);

        public static class S
        {
            public static async Task Bad(IJobClient c, IRecurringJobManager m)
            {
                await c.Workflow().StartBatch(b => {|#0:b.EnqueueMany(new[] { new NotAJob(1) })|}).SubmitAsync();
                await {|#1:m.AddOrUpdateAsync("r", "* * * * *", new NotAJob(1))|};
            }
        }
        """ + Context,
        Diagnostic(Diagnostics.CallArgsNotJob).WithLocation(0).WithArguments("NotAJob", "EnqueueMany"),
        Diagnostic(Diagnostics.CallArgsNotJob).WithLocation(1).WithArguments("NotAJob", "AddOrUpdateAsync"));

    [Fact]
    public Task AddToBatch_non_job_BOLT012() => VerifyAsync(Usings + """
        [assembly: PgBoltJsonContext(typeof(AppJson))]
        [Job("a.job")] public sealed record A(int X);
        public sealed record NotAJob(int X);

        public static class S
        {
            public static async Task Bad(IJobClient c, BatchId batchId) =>
                await {|#0:c.AddToBatchAsync(batchId, new NotAJob(1))|};

            public static async Task Ok(IJobClient c, BatchId batchId) =>
                await c.AddToBatchAsync(batchId, new A(1));
        }
        """ + Context,
        Diagnostic(Diagnostics.CallArgsNotJob).WithLocation(0).WithArguments("NotAJob", "AddToBatchAsync"));

    [Fact]
    public Task AddManyToBatch_non_job_BOLT012() => VerifyAsync(Usings + """
        [assembly: PgBoltJsonContext(typeof(AppJson))]
        [Job("a.job")] public sealed record A(int X);
        public sealed record NotAJob(int X);

        public static class S
        {
            public static async Task Bad(IJobClient c, BatchId batchId) =>
                await {|#0:c.AddManyToBatchAsync(batchId, new[] { new NotAJob(1) })|};

            public static async Task Ok(IJobClient c, BatchId batchId) =>
                await c.AddManyToBatchAsync(batchId, new[] { new A(1) });
        }
        """ + Context,
        Diagnostic(Diagnostics.CallArgsNotJob).WithLocation(0).WithArguments("NotAJob", "AddManyToBatchAsync"));

    [Fact]
    public Task AddManyToBatch_missing_json_type_BOLT001() => VerifyAsync(Usings + """
        [assembly: PgBoltJsonContext(typeof(AppJson))]
        [Job("a.job")] public sealed record A(int X);
        [Job("b.job")] public sealed record B(int X);

        public static class S
        {
            public static async Task Bad(IJobClient c, BatchId batchId) =>
                await {|#0:c.AddManyToBatchAsync(batchId, new[] { new B(1) })|};
        }
        """ + Context,
        Diagnostic(Diagnostics.MissingJsonType).WithLocation(0).WithArguments("B", "AppJson"));

    [Fact]
    public Task AddManyToBatch_missing_json_context_BOLT006() => VerifyAsync(Usings + """
        [Job("a.job")] public sealed record A(int X);

        public static class S
        {
            public static async Task Bad(IJobClient c, BatchId batchId) =>
                await c.AddManyToBatchAsync(batchId, new[] { new A(1) });
        }
        """,
        Diagnostic(Diagnostics.MissingJsonContext));

    [Fact]
    public Task Multiple_json_contexts_BOLT013() => VerifyAsync(Usings + """
        [assembly: {|#0:PgBoltJsonContext(typeof(AppJson))|}]
        [assembly: {|#1:PgBoltJsonContext(typeof(OtherJson))|}]
        [Job("a.job")] public sealed record A(int X);
        public abstract partial class OtherJson : JsonSerializerContext { protected OtherJson() : base(null) { } }
        """ + Context,
        Diagnostic(Diagnostics.MultipleJsonContexts).WithLocation(0),
        Diagnostic(Diagnostics.MultipleJsonContexts).WithLocation(1));

    [Fact]
    public Task Single_json_context_has_no_BOLT013() => VerifyAsync(Usings + """
        [assembly: PgBoltJsonContext(typeof(AppJson))]
        [Job("a.job")] public sealed record A(int X);
        """ + Context);

    [Fact]
    public Task Invalid_job_attribute_arguments_BOLT014() => VerifyAsync(Usings + """
        [{|#0:Job("a.job", MaxAttempts = 0)|}] public sealed record ZeroAttempts(int X);
        [{|#1:Job("b.job", MaxAttempts = -2)|}] public sealed record NegAttempts(int X);
        [{|#2:Job("c.job", Queue = "")|}] public sealed record EmptyQueue(int X);
        [{|#3:Job("d.job", Queue = "   ")|}] public sealed record SpaceQueue(int X);
        [{|#4:Job("e.job", RetryDelaysSeconds = new[] { 5, -1, 10 })|}] public sealed record NegDelay(int X);
        [Job("f.job", MaxAttempts = 1, Queue = "q1", RetryDelaysSeconds = new[] { 0, 10 })] public sealed record ValidJob(int X);
        """,
        Diagnostic(Diagnostics.InvalidJobAttribute).WithLocation(0).WithArguments("MaxAttempts", "must be > 0, but is 0"),
        Diagnostic(Diagnostics.InvalidJobAttribute).WithLocation(1).WithArguments("MaxAttempts", "must be > 0, but is -2"),
        Diagnostic(Diagnostics.InvalidJobAttribute).WithLocation(2).WithArguments("Queue", "must not be null, empty, or whitespace"),
        Diagnostic(Diagnostics.InvalidJobAttribute).WithLocation(3).WithArguments("Queue", "must not be null, empty, or whitespace"),
        Diagnostic(Diagnostics.InvalidJobAttribute).WithLocation(4).WithArguments("RetryDelaysSeconds", "elements must be >= 0, but found -1"));

    [Fact]
    public Task Struct_and_generic_executors_BOLT015() => VerifyAsync(Usings + """
        [assembly: PgBoltJsonContext(typeof(AppJson))]
        [Job("a.job")] public sealed record A(int X);

        public readonly record struct {|#0:StructJob|} : IJob<A>
        {
            public Task ExecuteAsync(A a, JobContext c, CancellationToken t) => Task.CompletedTask;
        }

        public struct {|#1:PlainStructJob|} : IJob<A>
        {
            public Task ExecuteAsync(A a, JobContext c, CancellationToken t) => Task.CompletedTask;
        }

        public sealed class {|#2:GenericJob|}<T> : IJob<A>
        {
            public Task ExecuteAsync(A a, JobContext c, CancellationToken t) => Task.CompletedTask;
        }

        public sealed class Outer<T>
        {
            public sealed class {|#3:InnerJob|} : IJob<A>
            {
                public Task ExecuteAsync(A a, JobContext c, CancellationToken t) => Task.CompletedTask;
            }
        }

        public abstract class AbstractJob : IJob<A>
        {
            public abstract Task ExecuteAsync(A a, JobContext c, CancellationToken t);
        }

        public interface ICustomJob : IJob<A> { }
        """ + Context,
        Diagnostic(Diagnostics.UnsupportedExecutor).WithLocation(0).WithArguments("StructJob", "A"),
        Diagnostic(Diagnostics.UnsupportedExecutor).WithLocation(1).WithArguments("PlainStructJob", "A"),
        Diagnostic(Diagnostics.UnsupportedExecutor).WithLocation(2).WithArguments("GenericJob", "A"),
        Diagnostic(Diagnostics.UnsupportedExecutor).WithLocation(3).WithArguments("InnerJob", "A"));

    [Fact]
    public Task AddPgBoltServer_without_AddJobs_and_with_executor_BOLT017() => VerifyAsync(Usings + """
        using Microsoft.Extensions.DependencyInjection;

        [assembly: PgBoltJsonContext(typeof(AppJson))]
        [Job("a.job")] public sealed record A(int X);
        public sealed class AJob : IJob<A> { public Task ExecuteAsync(A a, JobContext c, CancellationToken t) => Task.CompletedTask; }

        public static class Host
        {
            public static void Configure(IServiceCollection services) =>
                {|#0:services.AddPgBoltServer("main", s => s.Queue("default"))|};
        }
        """ + Context,
        Diagnostic(Diagnostics.MissingAddJobs).WithLocation(0));

    [Fact]
    public Task AddPgBoltServer_with_AddJobs_has_no_BOLT017() => VerifyAsync(Usings + """
        using Microsoft.Extensions.DependencyInjection;

        [assembly: PgBoltJsonContext(typeof(AppJson))]
        [Job("a.job")] public sealed record A(int X);
        public sealed class AJob : IJob<A> { public Task ExecuteAsync(A a, JobContext c, CancellationToken t) => Task.CompletedTask; }

        public static class Host
        {
            public static void Configure(IServiceCollection services, PgBolt.Postgres.PgBoltOptions options)
            {
                options.AddJobs(_ => { });
                services.AddPgBoltServer("main", s => s.Queue("default"));
            }
        }
        """ + Context);

    [Fact]
    public async Task AddPgBoltServer_with_AddJobs_in_second_file_has_no_BOLT017()
    {
        var test = new CSharpAnalyzerTest<PgBoltAnalyzer, DefaultVerifier>
        {
            ReferenceAssemblies = Net10,
            CompilerDiagnostics = CompilerDiagnostics.None,
        };
        test.TestState.Sources.Add(Usings + """
            using Microsoft.Extensions.DependencyInjection;

            [assembly: PgBoltJsonContext(typeof(AppJson))]
            [Job("a.job")] public sealed record A(int X);
            public sealed class AJob : IJob<A> { public Task ExecuteAsync(A a, JobContext c, CancellationToken t) => Task.CompletedTask; }

            public static class Host
            {
                public static void Configure(IServiceCollection services) =>
                    services.AddPgBoltServer("main", s => s.Queue("default"));
            }
            """ + Context);
        test.TestState.Sources.Add("""
            public static class JobsRegistration
            {
                public static void Register(PgBolt.Postgres.PgBoltOptions options) => options.AddJobs(_ => { });
            }
            """);
        AddPgBoltReferences(test.TestState);
        await test.RunAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public Task AddPgBoltServer_without_executors_has_no_BOLT017() => VerifyAsync(Usings + """
        using Microsoft.Extensions.DependencyInjection;

        public static class Host
        {
            public static void Configure(IServiceCollection services) =>
                services.AddPgBoltServer("main", s => s.Queue("default"));
        }
        """);

    [Fact]
    public Task JobAlias_invalid_name_BOLT005_and_collisions_BOLT002() => VerifyAsync(Usings + """
        [Job("a.job")]
        [{|#0:JobAlias("Bad Alias")|}]
        [{|#1:JobAlias("a.job")|}]
        [JobAlias("shared.alias")]
        public sealed record {|#2:A|}(int X);

        [Job("b.job")]
        [JobAlias("shared.alias")]
        public sealed record {|#3:B|}(int X);

        [Job("c.job")]
        [JobAlias("old.c")]
        public sealed record C(int X);
        """ + AliasStub,
        Diagnostic(Diagnostics.InvalidName).WithLocation(0).WithArguments("Bad Alias"),
        Diagnostic(Diagnostics.DuplicateName).WithLocation(1).WithArguments("a.job"),
        Diagnostic(Diagnostics.DuplicateName).WithLocation(2).WithArguments("shared.alias"),
        Diagnostic(Diagnostics.DuplicateName).WithLocation(3).WithArguments("shared.alias"));

    [Fact]
    public Task JobAlias_colliding_with_other_job_name_BOLT002() => VerifyAsync(Usings + """
        [Job("a.job")]
        [JobAlias("b.job")]
        public sealed record {|#0:A|}(int X);

        [Job("b.job")]
        public sealed record {|#1:B|}(int X);
        """ + AliasStub,
        Diagnostic(Diagnostics.DuplicateName).WithLocation(0).WithArguments("b.job"),
        Diagnostic(Diagnostics.DuplicateName).WithLocation(1).WithArguments("b.job"));
}
