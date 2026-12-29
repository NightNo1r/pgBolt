using static VerifyXunit.Verifier;

namespace PgBolt.Generators.Tests;

public sealed class RegistryGenerationTests
{
    private const string Source = """
        using System.Threading;
        using System.Threading.Tasks;
        using PgBolt;

        [assembly: PgBoltJsonContext(typeof(Test.Jobs.AppJson))]

        namespace Test.Jobs;

        [Job("a.job")] public sealed record AArgs(int X);
        [Job("b.job", Queue = "b")] public sealed record BArgs(int X);

        public sealed class AJob : IJob<AArgs>
        {
            public Task ExecuteAsync(AArgs args, JobContext context, CancellationToken ct) => Task.CompletedTask;
        }

        public sealed record BJob : IJob<BArgs> // record class — тоже исполнитель (RecordDeclarationSyntax)
        {
            public Task ExecuteAsync(BArgs args, JobContext context, CancellationToken ct) => Task.CompletedTask;
        }

        public abstract class AbstractJob : IJob<AArgs>
        {
            public abstract Task ExecuteAsync(AArgs args, JobContext context, CancellationToken ct);
        }

        [System.Text.Json.Serialization.JsonSerializable(typeof(AArgs))]
        [System.Text.Json.Serialization.JsonSerializable(typeof(BArgs))]
        public sealed class AppJson : System.Text.Json.Serialization.JsonSerializerContext
        {
            public AppJson() : base(null) { }
            public static AppJson Default { get; } = new();
            protected override System.Text.Json.JsonSerializerOptions? GeneratedSerializerOptions => null;
            public override System.Text.Json.Serialization.Metadata.JsonTypeInfo? GetTypeInfo(System.Type type) => null;
        }
        """;

    [Fact]
    public Task Registry_is_generated_in_root_namespace_and_compiles()
    {
        var (driver, output) = GeneratorHarness.Run(Source, rootNamespace: "Test.Jobs");

        var code = GeneratorHarness.Generated(driver, "PgBolt.JobRegistry.g.cs");
        Assert.Contains("namespace Test.Jobs", code);
        Assert.Contains("public static class PgBoltJobRegistry", code);
        Assert.Contains("builder.AddExecutor<global::Test.Jobs.AArgs, global::Test.Jobs.AJob>(", code);
        Assert.Contains("builder.AddExecutor<global::Test.Jobs.BArgs, global::Test.Jobs.BJob>(", code);
        Assert.DoesNotContain("AbstractJob", code);
        GeneratorHarness.AssertClean(output);
        return Verify(driver);
    }

    [Fact]
    public void Missing_root_namespace_falls_back_to_assembly_name()
    {
        var (driver, _) = GeneratorHarness.Run(Source, rootNamespace: null);
        Assert.Contains("namespace Test.Jobs", GeneratorHarness.Generated(driver, "PgBolt.JobRegistry.g.cs"));
    }

    [Fact]
    public void No_executors_no_registry()
    {
        var (driver, _) = GeneratorHarness.Run("""
            [PgBolt.Job("only.contract")] public sealed record OnlyArgs(int X);
            """);
        Assert.DoesNotContain("PgBolt.JobRegistry.g.cs", GeneratorHarness.HintNames(driver));
    }

    [Fact]
    public void Registry_descriptor_carries_timeout()
    {
        var (driver, output) = GeneratorHarness.Run($$"""
            using System.Threading;
            using System.Threading.Tasks;
            using PgBolt;

            [assembly: PgBoltJsonContext(typeof(AppJson))]

            [Job("slow.job", TimeoutSeconds = 45)]
            public sealed record SlowArgs(int X);

            public sealed class SlowJob : IJob<SlowArgs>
            {
                public Task ExecuteAsync(SlowArgs args, JobContext context, CancellationToken ct) => Task.CompletedTask;
            }

            [System.Text.Json.Serialization.JsonSerializable(typeof(SlowArgs))]
            {{MetadataGenerationTests.HandWrittenContext}}
            """);

        var registry = GeneratorHarness.Generated(driver, "PgBolt.JobRegistry.g.cs");
        Assert.Contains("""builder.AddExecutor<global::SlowArgs, global::SlowJob>(new global::PgBolt.JobDescriptor("slow.job", "default", 10, (short)0, null) { TimeoutSeconds = 45 }, """, registry);
        GeneratorHarness.AssertClean(output);
    }

    [Fact]
    public void Multi_interface_executor_registers_all_job_interfaces()
    {
        var (driver, output) = GeneratorHarness.Run($$"""
            using System.Threading;
            using System.Threading.Tasks;
            using PgBolt;

            [assembly: PgBoltJsonContext(typeof(AppJson))]

            [Job("first.job")] public sealed record FirstArgs(int X);
            [Job("second.job", Queue = "q2")] public sealed record SecondArgs(string Y);

            public sealed class MultiJob : IJob<FirstArgs>, IJob<SecondArgs>
            {
                public Task ExecuteAsync(FirstArgs args, JobContext context, CancellationToken ct) => Task.CompletedTask;
                public Task ExecuteAsync(SecondArgs args, JobContext context, CancellationToken ct) => Task.CompletedTask;
            }

            [System.Text.Json.Serialization.JsonSerializable(typeof(FirstArgs))]
            [System.Text.Json.Serialization.JsonSerializable(typeof(SecondArgs))]
            {{MetadataGenerationTests.HandWrittenContext}}
            """);

        var registry = GeneratorHarness.Generated(driver, "PgBolt.JobRegistry.g.cs");
        Assert.Contains("builder.AddExecutor<global::FirstArgs, global::MultiJob>(", registry);
        Assert.Contains("builder.AddExecutor<global::SecondArgs, global::MultiJob>(", registry);
        GeneratorHarness.AssertClean(output);
    }

    [Fact]
    public void Nested_in_generic_executor_is_ignored()
    {
        var (driver, output) = GeneratorHarness.Run($$"""
            using System.Threading;
            using System.Threading.Tasks;
            using PgBolt;

            [assembly: PgBoltJsonContext(typeof(AppJson))]

            [Job("valid.job")] public sealed record ValidArgs(int X);

            public sealed class ValidJob : IJob<ValidArgs>
            {
                public Task ExecuteAsync(ValidArgs args, JobContext context, CancellationToken ct) => Task.CompletedTask;
            }

            public sealed class Outer<T>
            {
                public sealed class InnerJob : IJob<ValidArgs>
                {
                    public Task ExecuteAsync(ValidArgs args, JobContext context, CancellationToken ct) => Task.CompletedTask;
                }
            }

            [System.Text.Json.Serialization.JsonSerializable(typeof(ValidArgs))]
            {{MetadataGenerationTests.HandWrittenContext}}
            """);

        var registry = GeneratorHarness.Generated(driver, "PgBolt.JobRegistry.g.cs");
        Assert.Contains("ValidJob", registry);
        Assert.DoesNotContain("InnerJob", registry);
        GeneratorHarness.AssertClean(output);
    }

    [Fact]
    public void Registry_and_metadata_emit_aliases_when_present()
    {
        var (driver, output) = GeneratorHarness.Run($$"""
            using System.Threading;
            using System.Threading.Tasks;
            using PgBolt;

            [assembly: PgBoltJsonContext(typeof(AppJson))]

            [Job("mail.send", TimeoutSeconds = 30)]
            [JobAlias("email.legacy")]
            [JobAlias("email.v1")]
            public sealed record MailArgs(string To);

            [Job("plain.job")]
            public sealed record PlainArgs(int X);

            public sealed class MailJob : IJob<MailArgs>
            {
                public Task ExecuteAsync(MailArgs args, JobContext context, CancellationToken ct) => Task.CompletedTask;
            }

            [System.Text.Json.Serialization.JsonSerializable(typeof(MailArgs))]
            [System.Text.Json.Serialization.JsonSerializable(typeof(PlainArgs))]
            {{MetadataGenerationTests.HandWrittenContext}}
            """);

        var registry = GeneratorHarness.Generated(driver, "PgBolt.JobRegistry.g.cs");
        var metadata = GeneratorHarness.Generated(driver, "PgBolt.Metadata.g.cs");

        Assert.Contains(
            """new global::PgBolt.JobDescriptor("mail.send", "default", 10, (short)0, null) { TimeoutSeconds = 30, Aliases = new string[] { "email.legacy", "email.v1" } }""",
            registry);
        Assert.Contains(
            """new global::PgBolt.JobDescriptor("mail.send", "default", 10, (short)0, null) { TimeoutSeconds = 30, Aliases = new string[] { "email.legacy", "email.v1" } }""",
            metadata);
        Assert.Contains(
            """new global::PgBolt.JobDescriptor("plain.job", "default", 10, (short)0, null),""",
            metadata);
        GeneratorHarness.AssertClean(output);
    }
}
