using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CodeActions;
using Microsoft.CodeAnalysis.CodeFixes;
using Microsoft.CodeAnalysis.CSharp.Testing;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Testing;
using Microsoft.CodeAnalysis.Text;
using PgBolt.Generators.Analysis;
using PgBolt.Generators.CodeFixes;
using System.Collections.Immutable;
using static PgBolt.Generators.Tests.AnalyzerVerifier;

namespace PgBolt.Generators.Tests;

public sealed class JsonCoverageTests
{
    private const string Head = """
        using System.Threading;
        using System.Threading.Tasks;
        using System.Text.Json.Serialization;
        using PgBolt;

        [assembly: PgBoltJsonContext(typeof(AppJson))]
        [Job("a.job")] public sealed record A(int X);
        [Job("b.job")] public sealed record B(int X);

        """;

    [Fact]
    public Task Executor_args_missing_in_context_BOLT001() => VerifyAsync(Head + """
        public sealed class {|#0:BJob|} : IJob<B> { public Task ExecuteAsync(B b, JobContext c, CancellationToken t) => Task.CompletedTask; }

        [JsonSerializable(typeof(A))]
        public abstract partial class AppJson : JsonSerializerContext { protected AppJson() : base(null) { } }
        """,
        Diagnostic(Diagnostics.MissingJsonType).WithLocation(0).WithArguments("B", "AppJson"));

    [Fact]
    public Task Enqueue_args_missing_in_context_BOLT001() => VerifyAsync(Head + """
        public static class S { public static async Task Go(IJobClient c) => await {|#0:c.EnqueueAsync(new B(1))|}; }

        [JsonSerializable(typeof(A))]
        public abstract partial class AppJson : JsonSerializerContext { protected AppJson() : base(null) { } }
        """,
        Diagnostic(Diagnostics.MissingJsonType).WithLocation(0).WithArguments("B", "AppJson"));

    [Fact]
    public Task AddToBatch_BOLT001() => VerifyAsync(Head + """
        public static class S
        {
            public static async Task Go(IJobClient c, BatchId batchId)
            {
                await {|#0:c.AddToBatchAsync(batchId, new B(1))|};
                await c.AddToBatchAsync(batchId, new A(1));
            }
        }

        [JsonSerializable(typeof(A))]
        public abstract partial class AppJson : JsonSerializerContext { protected AppJson() : base(null) { } }
        """,
        Diagnostic(Diagnostics.MissingJsonType).WithLocation(0).WithArguments("B", "AppJson"));

    [Fact]
    public Task Recurring_args_missing_in_context_BOLT001() => VerifyAsync(Head + """
        public static class S
        {
            public static async Task Go(IRecurringJobManager m) => await {|#0:m.AddOrUpdateAsync("b", "* * * * *", new B(1))|};
            public static async Task Ok(IRecurringJobManager m) => await m.AddOrUpdateAsync("a", "* * * * *", new A(1));
        }

        [JsonSerializable(typeof(A))]
        public abstract partial class AppJson : JsonSerializerContext { protected AppJson() : base(null) { } }
        """,
        Diagnostic(Diagnostics.MissingJsonType).WithLocation(0).WithArguments("B", "AppJson"));

    [Fact]
    public async Task Code_fix_adds_json_serializable_attribute()
    {
        var test = new CSharpCodeFixTest<PgBoltAnalyzer, AddJsonSerializableCodeFix, DefaultVerifier>
        {
            TestCode = Head + """
                public sealed class {|#0:BJob|} : IJob<B> { public Task ExecuteAsync(B b, JobContext c, CancellationToken t) => Task.CompletedTask; }

                [JsonSerializable(typeof(A))]
                public abstract partial class AppJson : JsonSerializerContext { protected AppJson() : base(null) { } }
                """,
            FixedCode = Head + """
                public sealed class BJob : IJob<B> { public Task ExecuteAsync(B b, JobContext c, CancellationToken t) => Task.CompletedTask; }

                [JsonSerializable(typeof(A))]
                [JsonSerializable(typeof(B))]
                public abstract partial class AppJson : JsonSerializerContext { protected AppJson() : base(null) { } }
                """,
            ReferenceAssemblies = Net10,
            CompilerDiagnostics = CompilerDiagnostics.None,
        };
        AddPgBoltReferences(test.TestState);
        AddPgBoltReferences(test.FixedState);
        test.ExpectedDiagnostics.Add(Diagnostic(Diagnostics.MissingJsonType).WithLocation(0).WithArguments("B", "AppJson"));
        await test.RunAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public Task Workflow_step_args_missing_in_context_BOLT001() => VerifyAsync(Head + """
        public static class S
        {
            public static async Task Go(IJobClient c) =>
                await {|#0:c.Workflow().Enqueue(new A(1)).ContinueWith(new B(1))|}.SubmitAsync();

            public static async Task Many(IJobClient c) =>
                await c.Workflow().StartBatch(b => {|#1:b.EnqueueMany(new[] { new B(2) })|}).SubmitAsync();
        }

        [JsonSerializable(typeof(A))]
        public abstract partial class AppJson : JsonSerializerContext { protected AppJson() : base(null) { } }
        """,
        Diagnostic(Diagnostics.MissingJsonType).WithLocation(0).WithArguments("B", "AppJson"),
        Diagnostic(Diagnostics.MissingJsonType).WithLocation(1).WithArguments("B", "AppJson"));

    [Fact]
    public async Task Code_fix_fix_all_deduplicates_and_preserves_lf()
    {
        var ct = TestContext.Current.CancellationToken;
        var source = (Head + """
            [Job("c.job")] public sealed record C(int X);
            public sealed class BJob : IJob<B> { public Task ExecuteAsync(B b, JobContext c, CancellationToken t) => Task.CompletedTask; }
            public static class S
            {
                public static async Task Go(IJobClient c)
                {
                    await c.EnqueueAsync(new B(1));
                    await c.EnqueueAsync(new C(2));
                }
            }

            public abstract partial class AppJson : JsonSerializerContext { protected AppJson() : base(null) { } }
            """).Replace("\r\n", "\n");

        using var workspace = new AdhocWorkspace();
        var projectId = ProjectId.CreateNewId();
        var documentId = DocumentId.CreateNewId(projectId);
        var refs = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator)
            .Select(p => (MetadataReference)MetadataReference.CreateFromFile(p))
            .Concat([
                MetadataReference.CreateFromFile(typeof(PgBolt.JobAttribute).Assembly.Location),
                MetadataReference.CreateFromFile(typeof(Microsoft.Extensions.Logging.ILogger).Assembly.Location),
                MetadataReference.CreateFromFile(typeof(PgBolt.Server.PgBoltServerOptions).Assembly.Location),
                MetadataReference.CreateFromFile(typeof(PgBolt.Postgres.PgBoltOptions).Assembly.Location),
            ]);

        var projectInfo = ProjectInfo.Create(
            projectId, VersionStamp.Create(), "TestProj", "TestProj", LanguageNames.CSharp,
            compilationOptions: new Microsoft.CodeAnalysis.CSharp.CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary),
            metadataReferences: refs);
        var solution = workspace.CurrentSolution
            .AddProject(projectInfo)
            .AddDocument(documentId, "Test.cs", SourceText.From(source));
        var document = solution.GetDocument(documentId)!;

        var compilation = await document.Project.GetCompilationAsync(ct);
        var analyzer = new PgBoltAnalyzer();
#pragma warning disable xUnit1051 // WithAnalyzers CancellationToken overload is obsolete (CS0618).
        var diagnostics = (await compilation!.WithAnalyzers(ImmutableArray.Create<DiagnosticAnalyzer>(analyzer))
            .GetAnalyzerDiagnosticsAsync(ct))
#pragma warning restore xUnit1051
            .Where(d => d.Id == "BOLT001")
            .ToImmutableArray();
        Assert.Equal(3, diagnostics.Length);

        var provider = new AddJsonSerializableCodeFix();
        var fixAll = provider.GetFixAllProvider();
        Assert.NotNull(fixAll);

        var fixAllContext = new FixAllContext(
            document,
            provider,
            FixAllScope.Document,
            codeActionEquivalenceKey: "BOLT001",
            diagnosticIds: ["BOLT001"],
            fixAllDiagnosticProvider: new StaticDiagnosticProvider(diagnostics),
            cancellationToken: ct);
        var action = await fixAll!.GetFixAsync(fixAllContext);
        Assert.NotNull(action);

        var operations = await action!.GetOperationsAsync(ct);
        var apply = Assert.Single(operations.OfType<ApplyChangesOperation>());
        var updatedText = (await apply.ChangedSolution.GetDocument(documentId)!.GetTextAsync(ct)).ToString();

        Assert.DoesNotContain("\r", updatedText);
        Assert.Equal(1, CountOccurrences(updatedText, "[JsonSerializable(typeof(B))]"));
        Assert.Equal(1, CountOccurrences(updatedText, "[JsonSerializable(typeof(C))]"));
    }

    [Fact]
    public async Task Code_fix_fix_all_project_aggregates_across_documents_and_skips_existing()
    {
        var ct = TestContext.Current.CancellationToken;
        const string contextDoc = """
            using System.Text.Json.Serialization;
            using PgBolt;

            [assembly: PgBoltJsonContext(typeof(AppJson))]
            [Job("a.job")] public sealed record A(int X);
            [Job("b.job")] public sealed record B(int X);
            [Job("c.job")] public sealed record C(int X);

            [JsonSerializable(typeof(A))]
            public abstract partial class AppJson : JsonSerializerContext { protected AppJson() : base(null) { } }
            """;
        const string doc1 = """
            using System.Threading;
            using System.Threading.Tasks;
            using PgBolt;

            public sealed class BJob : IJob<B> { public Task ExecuteAsync(B b, JobContext c, CancellationToken t) => Task.CompletedTask; }
            """;
        const string doc2 = """
            using System.Threading.Tasks;
            using PgBolt;

            public static class S
            {
                public static async Task Go(IJobClient c)
                {
                    await c.EnqueueAsync(new B(1));
                    await c.EnqueueAsync(new C(2));
                }
            }
            """;

        using var workspace = new AdhocWorkspace();
        var projectId = ProjectId.CreateNewId();
        var contextDocId = DocumentId.CreateNewId(projectId);
        var doc1Id = DocumentId.CreateNewId(projectId);
        var doc2Id = DocumentId.CreateNewId(projectId);
        var solution = workspace.CurrentSolution
            .AddProject(CreateProjectInfo(projectId))
            .AddDocument(contextDocId, "AppJson.cs", SourceText.From(contextDoc.Replace("\r\n", "\n")))
            .AddDocument(doc1Id, "BJob.cs", SourceText.From(doc1.Replace("\r\n", "\n")))
            .AddDocument(doc2Id, "Sender.cs", SourceText.From(doc2.Replace("\r\n", "\n")));

        var project = solution.GetProject(projectId)!;
        var compilation = await project.GetCompilationAsync(ct);
        var analyzer = new PgBoltAnalyzer();
#pragma warning disable xUnit1051 // WithAnalyzers CancellationToken overload is obsolete (CS0618).
        var diagnostics = (await compilation!.WithAnalyzers(ImmutableArray.Create<DiagnosticAnalyzer>(analyzer))
            .GetAnalyzerDiagnosticsAsync(ct))
#pragma warning restore xUnit1051
            .Where(d => d.Id == "BOLT001")
            .ToImmutableArray();
        Assert.Equal(3, diagnostics.Length);

        var provider = new AddJsonSerializableCodeFix();
        var fixAll = provider.GetFixAllProvider()!;
        var triggerDoc = solution.GetDocument(doc1Id)!;
        var fixAllContext = new FixAllContext(
            triggerDoc,
            provider,
            FixAllScope.Project,
            codeActionEquivalenceKey: "BOLT001",
            diagnosticIds: ["BOLT001"],
            fixAllDiagnosticProvider: new StaticDiagnosticProvider(diagnostics),
            cancellationToken: ct);
        var action = await fixAll.GetFixAsync(fixAllContext);
        var operations = await action!.GetOperationsAsync(ct);
        var apply = Assert.Single(operations.OfType<ApplyChangesOperation>());
        var updatedContext = (await apply.ChangedSolution.GetDocument(contextDocId)!.GetTextAsync(ct)).ToString();

        Assert.DoesNotContain("\r", updatedContext);
        Assert.Equal(1, CountOccurrences(updatedContext, "[JsonSerializable(typeof(A))]"));
        Assert.Equal(1, CountOccurrences(updatedContext, "[JsonSerializable(typeof(B))]"));
        Assert.Equal(1, CountOccurrences(updatedContext, "[JsonSerializable(typeof(C))]"));
    }

    [Fact]
    public async Task Code_fix_does_not_duplicate_preexisting_attribute()
    {
        var ct = TestContext.Current.CancellationToken;
        var source = (Head + """
            [JsonSerializable(typeof(A))]
            [JsonSerializable(typeof(B))]
            public abstract partial class AppJson : JsonSerializerContext { protected AppJson() : base(null) { } }
            """).Replace("\r\n", "\n");

        using var workspace = new AdhocWorkspace();
        var projectId = ProjectId.CreateNewId();
        var documentId = DocumentId.CreateNewId(projectId);
        var solution = workspace.CurrentSolution
            .AddProject(CreateProjectInfo(projectId))
            .AddDocument(documentId, "Test.cs", SourceText.From(source));
        var document = solution.GetDocument(documentId)!;

        var fakeDiagnostic = Microsoft.CodeAnalysis.Diagnostic.Create(
            Diagnostics.MissingJsonType,
            Location.None,
            ImmutableDictionary<string, string?>.Empty
                .Add("ArgsType", "global::B")
                .Add("ContextType", "AppJson"),
            "B",
            "AppJson");

        var provider = new AddJsonSerializableCodeFix();
        var fixAll = provider.GetFixAllProvider()!;
        var fixAllContext = new FixAllContext(
            document,
            provider,
            FixAllScope.Document,
            codeActionEquivalenceKey: "BOLT001",
            diagnosticIds: ["BOLT001"],
            fixAllDiagnosticProvider: new StaticDiagnosticProvider([fakeDiagnostic]),
            cancellationToken: ct);
        var action = await fixAll.GetFixAsync(fixAllContext);
        var operations = await action!.GetOperationsAsync(ct);
        var apply = Assert.Single(operations.OfType<ApplyChangesOperation>());
        var updatedText = (await apply.ChangedSolution.GetDocument(documentId)!.GetTextAsync(ct)).ToString();

        Assert.Equal(source, updatedText);
        Assert.Equal(1, CountOccurrences(updatedText, "[JsonSerializable(typeof(B))]"));
    }

    [Fact]
    public async Task Code_fix_preserves_crlf_line_endings()
    {
        var ct = TestContext.Current.CancellationToken;
        var source = (Head + """
            public sealed class BJob : IJob<B> { public Task ExecuteAsync(B b, JobContext c, CancellationToken t) => Task.CompletedTask; }

            [JsonSerializable(typeof(A))]
            public abstract partial class AppJson : JsonSerializerContext { protected AppJson() : base(null) { } }
            """).Replace("\r\n", "\n").Replace("\n", "\r\n");

        using var workspace = new AdhocWorkspace();
        var projectId = ProjectId.CreateNewId();
        var documentId = DocumentId.CreateNewId(projectId);
        var solution = workspace.CurrentSolution
            .AddProject(CreateProjectInfo(projectId))
            .AddDocument(documentId, "Test.cs", SourceText.From(source));
        var document = solution.GetDocument(documentId)!;

        var compilation = await document.Project.GetCompilationAsync(ct);
        var analyzer = new PgBoltAnalyzer();
#pragma warning disable xUnit1051 // WithAnalyzers CancellationToken overload is obsolete (CS0618).
        var diagnostics = (await compilation!.WithAnalyzers(ImmutableArray.Create<DiagnosticAnalyzer>(analyzer))
            .GetAnalyzerDiagnosticsAsync(ct))
#pragma warning restore xUnit1051
            .Where(d => d.Id == "BOLT001")
            .ToImmutableArray();
        Assert.Single(diagnostics);

        var provider = new AddJsonSerializableCodeFix();
        var fixAll = provider.GetFixAllProvider()!;
        var fixAllContext = new FixAllContext(
            document,
            provider,
            FixAllScope.Document,
            codeActionEquivalenceKey: "BOLT001",
            diagnosticIds: ["BOLT001"],
            fixAllDiagnosticProvider: new StaticDiagnosticProvider(diagnostics),
            cancellationToken: ct);
        var action = await fixAll.GetFixAsync(fixAllContext);
        var operations = await action!.GetOperationsAsync(ct);
        var apply = Assert.Single(operations.OfType<ApplyChangesOperation>());
        var updatedText = (await apply.ChangedSolution.GetDocument(documentId)!.GetTextAsync(ct)).ToString();

        Assert.Contains("[JsonSerializable(typeof(B))]\r\n", updatedText);
        Assert.DoesNotContain("\n", updatedText.Replace("\r\n", ""));
    }

    private static ProjectInfo CreateProjectInfo(ProjectId projectId)
    {
        var refs = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator)
            .Select(p => (MetadataReference)MetadataReference.CreateFromFile(p))
            .Concat([
                MetadataReference.CreateFromFile(typeof(PgBolt.JobAttribute).Assembly.Location),
                MetadataReference.CreateFromFile(typeof(Microsoft.Extensions.Logging.ILogger).Assembly.Location),
                MetadataReference.CreateFromFile(typeof(PgBolt.Server.PgBoltServerOptions).Assembly.Location),
                MetadataReference.CreateFromFile(typeof(PgBolt.Postgres.PgBoltOptions).Assembly.Location),
            ]);
        return ProjectInfo.Create(
            projectId, VersionStamp.Create(), "TestProj", "TestProj", LanguageNames.CSharp,
            compilationOptions: new Microsoft.CodeAnalysis.CSharp.CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary),
            metadataReferences: refs);
    }

    private static int CountOccurrences(string text, string value)
    {
        var count = 0;
        var index = 0;
        while ((index = text.IndexOf(value, index, StringComparison.Ordinal)) >= 0)
        {
            count++;
            index += value.Length;
        }
        return count;
    }

    private sealed class StaticDiagnosticProvider(ImmutableArray<Diagnostic> diagnostics) : FixAllContext.DiagnosticProvider
    {
        public override Task<IEnumerable<Diagnostic>> GetDocumentDiagnosticsAsync(Document document, CancellationToken cancellationToken) =>
            Task.FromResult<IEnumerable<Diagnostic>>(diagnostics);

        public override Task<IEnumerable<Diagnostic>> GetAllDiagnosticsAsync(Project project, CancellationToken cancellationToken) =>
            Task.FromResult<IEnumerable<Diagnostic>>(diagnostics);

        public override Task<IEnumerable<Diagnostic>> GetProjectDiagnosticsAsync(Project project, CancellationToken cancellationToken) =>
            Task.FromResult<IEnumerable<Diagnostic>>(diagnostics);
    }
}
