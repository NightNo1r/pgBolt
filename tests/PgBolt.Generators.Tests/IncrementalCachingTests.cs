using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;

namespace PgBolt.Generators.Tests;

public sealed class IncrementalCachingTests
{
    private static readonly ImmutableArray<MetadataReference> References =
        ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator)
            .Select(p => (MetadataReference)MetadataReference.CreateFromFile(p))
            .ToImmutableArray();

    private static readonly CSharpParseOptions Parse = new(LanguageVersion.Latest);

    private const string JobsSource = """
        using System.Threading;
        using System.Threading.Tasks;
        using PgBolt;

        [assembly: PgBoltJsonContext(typeof(Test.Jobs.AppJson))]

        namespace Test.Jobs;

        [Job("a.job")] public sealed record AArgs(int X);

        public sealed class AJob : IJob<AArgs>
        {
            public Task ExecuteAsync(AArgs args, JobContext context, CancellationToken ct) => Task.CompletedTask;
        }

        [System.Text.Json.Serialization.JsonSerializable(typeof(AArgs))]
        public sealed class AppJson : System.Text.Json.Serialization.JsonSerializerContext
        {
            public AppJson() : base(null) { }
            public static AppJson Default { get; } = new();
            protected override System.Text.Json.JsonSerializerOptions? GeneratedSerializerOptions => null;
            public override System.Text.Json.Serialization.Metadata.JsonTypeInfo? GetTypeInfo(System.Type type) => null;
        }
        """;

    [Fact]
    public void Editing_unrelated_file_keeps_all_outputs_cached()
    {
        var jobsTree = ParseTree(JobsSource, "Jobs.cs");
        var unrelatedTree = ParseTree("public static class Helper { public static int Value => 1; }", "Helper.cs");

        var compilation = CSharpCompilation.Create("Test.Jobs", [jobsTree, unrelatedTree], References,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        GeneratorDriver driver = CreateTrackedDriver();
        driver = driver.RunGenerators(compilation, TestContext.Current.CancellationToken);

        var updatedTree = ParseTree("public static class Helper { public static int Value => 2; }", "Helper.cs");
        var updatedCompilation = compilation.ReplaceSyntaxTree(unrelatedTree, updatedTree);

        driver = driver.RunGenerators(updatedCompilation, TestContext.Current.CancellationToken);
        var result = driver.GetRunResult().Results.Single();

        Assert.Equal(2, result.GeneratedSources.Length);
        var outputReasons = result.TrackedOutputSteps.Values
            .SelectMany(steps => steps)
            .SelectMany(step => step.Outputs)
            .Select(output => output.Reason)
            .ToList();

        Assert.Equal(2, outputReasons.Count);
        Assert.All(outputReasons, reason => Assert.Equal(IncrementalStepRunReason.Cached, reason));
    }

    [Fact]
    public void Adding_duplicate_call_site_keeps_metadata_and_registry_cached()
    {
        var jobsTree = ParseTree(JobsSource, "Jobs.cs");
        var callerV1 = ParseTree("""
            using System.Threading.Tasks;
            using PgBolt;
            using Test.Jobs;

            public static class Caller
            {
                public static Task SendAsync(IJobClient client) => client.EnqueueAsync(new AArgs(1));
            }
            """, "Caller.cs");

        var compilation = CSharpCompilation.Create("Test.Jobs", [jobsTree, callerV1], References,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        GeneratorDriver driver = CreateTrackedDriver();
        driver = driver.RunGenerators(compilation, TestContext.Current.CancellationToken);

        var callerV2 = ParseTree("""
            using System.Threading.Tasks;
            using PgBolt;
            using Test.Jobs;

            public static class Caller
            {
                public static async Task SendAsync(IJobClient client)
                {
                    await client.EnqueueAsync(new AArgs(2));
                    await client.EnqueueAsync(new AArgs(1));
                }
            }
            """, "Caller.cs");

        driver = driver.RunGenerators(compilation.ReplaceSyntaxTree(callerV1, callerV2), TestContext.Current.CancellationToken);
        var result = driver.GetRunResult().Results.Single();

        var outputReasons = result.TrackedOutputSteps.Values
            .SelectMany(steps => steps)
            .SelectMany(step => step.Outputs)
            .Select(output => output.Reason)
            .ToList();

        Assert.Equal(2, outputReasons.Count);
        Assert.All(outputReasons, reason => Assert.Equal(IncrementalStepRunReason.Cached, reason));
    }

    [Fact]
    public void Adding_contract_only_job_does_not_rerun_registry_output()
    {
        var jobsTree = ParseTree(JobsSource, "Jobs.cs");
        var extraV1 = ParseTree("// empty", "Extra.cs");

        var compilation = CSharpCompilation.Create("Test.Jobs", [jobsTree, extraV1], References,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        GeneratorDriver driver = CreateTrackedDriver();
        driver = driver.RunGenerators(compilation, TestContext.Current.CancellationToken);

        var extraV2 = ParseTree("""
            namespace Test.Jobs;
            [PgBolt.Job("extra.job")] public sealed record ExtraArgs(int X);
            """, "Extra.cs");

        driver = driver.RunGenerators(compilation.ReplaceSyntaxTree(extraV1, extraV2), TestContext.Current.CancellationToken);
        var result = driver.GetRunResult().Results.Single();

        Assert.Contains("Register<global::Test.Jobs.ExtraArgs>",
            result.GeneratedSources.Single(s => s.HintName == "PgBolt.Metadata.g.cs").SourceText.ToString());

        // One output step (registry) must remain Cached/Unchanged while metadata regenerates.
        var stepReasons = result.TrackedOutputSteps.Values
            .SelectMany(steps => steps)
            .Select(step => step.Outputs.Select(o => o.Reason).ToList())
            .ToList();

        Assert.Equal(2, stepReasons.Count);
        Assert.Contains(stepReasons, reasons =>
            reasons.Count > 0 && reasons.All(r => r == IncrementalStepRunReason.Cached));
        Assert.Contains(stepReasons, reasons =>
            reasons.Contains(IncrementalStepRunReason.Modified));
    }

    [Fact]
    public void Malformed_retry_delays_do_not_crash_generator()
    {
        var (driver, _) = GeneratorHarness.Run("""
            namespace Broken;

            [PgBolt.Job("bad.scalar", RetryDelaysSeconds = 42)]
            public sealed record ScalarDelayArgs(int X);

            [PgBolt.Job("bad.elements", RetryDelaysSeconds = new object[] { 10, "oops", 30 })]
            public sealed record ObjectArrayDelayArgs(int X);

            [PgBolt.Job("bad.typed", RetryDelaysSeconds = new int[] { 10, "oops", 30 })]
            public sealed record MixedDelayArgs(int X);

            [PgBolt.Job("bad.incomplete", RetryDelaysSeconds = new[] { 5, })]
            public sealed record TrailingCommaArgs(int X);

            [PgBolt.Job("bad.expr", RetryDelaysSeconds = new[] { 7, MissingConst })]
            public sealed record UnknownConstArgs(int X);

            [PgBolt.Job("bad.typed.expr", RetryDelaysSeconds = new int[] { 7, MissingConst })]
            public sealed record TypedUnknownConstArgs(int X);
            """);

        var result = driver.GetRunResult().Results.Single();
        Assert.Null(result.Exception);

        var code = GeneratorHarness.Generated(driver, "PgBolt.Metadata.g.cs");
        Assert.Contains("""Register<global::Broken.ScalarDelayArgs>(new global::PgBolt.JobDescriptor("bad.scalar", "default", 10, (short)0, null), null);""", code);
        Assert.Contains("""Register<global::Broken.ObjectArrayDelayArgs>(new global::PgBolt.JobDescriptor("bad.elements", "default", 10, (short)0, null), null);""", code);
        Assert.Contains("""Register<global::Broken.MixedDelayArgs>(new global::PgBolt.JobDescriptor("bad.typed", "default", 10, (short)0, new int[] { 10, 30 }), null);""", code);
        Assert.Contains("""Register<global::Broken.TrailingCommaArgs>(new global::PgBolt.JobDescriptor("bad.incomplete", "default", 10, (short)0, new int[] { 5 }), null);""", code);
        Assert.Contains("""Register<global::Broken.UnknownConstArgs>(new global::PgBolt.JobDescriptor("bad.expr", "default", 10, (short)0, null), null);""", code);
        Assert.Contains("""Register<global::Broken.TypedUnknownConstArgs>(new global::PgBolt.JobDescriptor("bad.typed.expr", "default", 10, (short)0, new int[] { 7 }), null);""", code);
    }

    [Fact]
    public void Record_struct_and_generic_executors_are_ignored()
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

            public readonly record struct StructJob : IJob<ValidArgs>
            {
                public Task ExecuteAsync(ValidArgs args, JobContext context, CancellationToken ct) => Task.CompletedTask;
            }

            public sealed class GenericJob<T> : IJob<ValidArgs>
            {
                public Task ExecuteAsync(ValidArgs args, JobContext context, CancellationToken ct) => Task.CompletedTask;
            }

            [System.Text.Json.Serialization.JsonSerializable(typeof(ValidArgs))]
            {{MetadataGenerationTests.HandWrittenContext}}
            """);

        var registry = GeneratorHarness.Generated(driver, "PgBolt.JobRegistry.g.cs");
        Assert.Contains("ValidJob", registry);
        Assert.DoesNotContain("StructJob", registry);
        Assert.DoesNotContain("GenericJob", registry);
        GeneratorHarness.AssertClean(output);
    }

    private static SyntaxTree ParseTree(string source, string path) =>
        CSharpSyntaxTree.ParseText(source, Parse, path: path, cancellationToken: TestContext.Current.CancellationToken);

    private static GeneratorDriver CreateTrackedDriver() =>
        CSharpGeneratorDriver.Create(
            [new JobGenerator().AsSourceGenerator()],
            parseOptions: Parse,
            optionsProvider: new TestOptionsProvider("Test.Jobs"),
            driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true));

    private sealed class TestOptionsProvider(string rootNamespace) : AnalyzerConfigOptionsProvider
    {
        public override AnalyzerConfigOptions GlobalOptions { get; } = new TestOptions(new Dictionary<string, string>
        {
            ["build_property.RootNamespace"] = rootNamespace,
        });

        public override AnalyzerConfigOptions GetOptions(SyntaxTree tree) => TestOptions.Empty;
        public override AnalyzerConfigOptions GetOptions(AdditionalText textFile) => TestOptions.Empty;
    }

    private sealed class TestOptions(Dictionary<string, string> values) : AnalyzerConfigOptions
    {
        public static readonly TestOptions Empty = new([]);

        public override bool TryGetValue(string key, [NotNullWhen(true)] out string? value) =>
            values.TryGetValue(key, out value);
    }
}
