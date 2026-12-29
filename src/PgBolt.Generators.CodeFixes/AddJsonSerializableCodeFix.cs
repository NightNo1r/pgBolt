using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Composition;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CodeActions;
using Microsoft.CodeAnalysis.CodeFixes;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Formatting;
using Microsoft.CodeAnalysis.Simplification;

namespace PgBolt.Generators.CodeFixes
{
    /// <summary>Code fix provider that adds missing <c>[JsonSerializable]</c> attributes for BOLT001 diagnostics.</summary>
    [ExportCodeFixProvider(LanguageNames.CSharp, Name = nameof(AddJsonSerializableCodeFix)), Shared]
    public sealed class AddJsonSerializableCodeFix : CodeFixProvider
    {
        private const string DiagnosticId = "BOLT001";
        private static readonly ImmutableArray<string> FixableIds = ImmutableArray.Create(DiagnosticId);

        /// <inheritdoc />
        public override ImmutableArray<string> FixableDiagnosticIds => FixableIds;

        /// <inheritdoc />
        public override FixAllProvider GetFixAllProvider() => DeduplicatingFixAllProvider.Instance;

        /// <inheritdoc />
        public override Task RegisterCodeFixesAsync(CodeFixContext context)
        {
            var diagnostic = context.Diagnostics[0];
            if (!TryReadProperties(diagnostic, out var argsType, out var contextType))
            {
                return Task.CompletedTask;
            }

            var project = context.Document.Project;
            context.RegisterCodeFix(
                CodeAction.Create(
                    $"Add [JsonSerializable(typeof({argsType.Replace("global::", "")}))] to the PgBolt JSON context",
                    ct => AddAttributesAsync(project.Solution, project.Id, contextType, new[] { argsType }, ct),
                    equivalenceKey: DiagnosticId),
                diagnostic);
            return Task.CompletedTask;
        }

        private static bool TryReadProperties(Diagnostic diagnostic, out string argsType, out string contextType)
        {
            if (diagnostic.Id == DiagnosticId
                && diagnostic.Properties.TryGetValue("ArgsType", out var args) && args is not null
                && diagnostic.Properties.TryGetValue("ContextType", out var ctx) && ctx is not null)
            {
                argsType = args;
                contextType = ctx;
                return true;
            }
            argsType = string.Empty;
            contextType = string.Empty;
            return false;
        }

        private static async Task<Solution> AddAttributesAsync(
            Solution solution,
            ProjectId projectId,
            string contextMetadataName,
            IReadOnlyList<string> argsTypes,
            CancellationToken ct)
        {
            if (argsTypes.Count == 0)
            {
                return solution;
            }
            var project = solution.GetProject(projectId);
            if (project is null)
            {
                return solution;
            }
            var compilation = await project.GetCompilationAsync(ct).ConfigureAwait(false);
            var contextSymbol = compilation?.GetTypeByMetadataName(contextMetadataName);
            if (contextSymbol is null)
            {
                return solution;
            }

            // Skip generated partials (e.g. *.g.cs) and pick the first editable document declaration.
            SyntaxReference? syntaxRef = null;
            Document? document = null;
            foreach (var candidate in contextSymbol.DeclaringSyntaxReferences)
            {
                if (solution.GetDocument(candidate.SyntaxTree) is { } doc)
                {
                    syntaxRef = candidate;
                    document = doc;
                    break;
                }
            }
            if (syntaxRef is null || document is null)
            {
                return solution;
            }

            var seen = new HashSet<string>(StringComparer.Ordinal);
            var serializableAttr = compilation!.GetTypeByMetadataName(KnownNames.JsonSerializableAttribute);
            if (serializableAttr is not null)
            {
                foreach (var attr in contextSymbol.GetAttributes())
                {
                    if (!SymbolEqualityComparer.Default.Equals(attr.AttributeClass, serializableAttr)
                        || attr.ConstructorArguments.Length == 0)
                    {
                        continue;
                    }
                    var arg = attr.ConstructorArguments[0];
                    if (arg.Kind == TypedConstantKind.Type && arg.Value is ITypeSymbol existingType)
                    {
                        seen.Add(existingType.ToDisplayString(KnownNames.Fq));
                    }
                }
            }

            var toAdd = new List<string>(argsTypes.Count);
            for (var i = 0; i < argsTypes.Count; i++)
            {
                if (seen.Add(argsTypes[i]))
                {
                    toAdd.Add(argsTypes[i]);
                }
            }
            if (toAdd.Count == 0)
            {
                return solution;
            }

            var root = await document.GetSyntaxRootAsync(ct).ConfigureAwait(false);
            if (root is null || await syntaxRef.GetSyntaxAsync(ct).ConfigureAwait(false) is not ClassDeclarationSyntax declaration)
            {
                return solution;
            }

            var endOfLine = DetectEndOfLine(root, declaration);
            var newLists = new AttributeListSyntax[toAdd.Count];
            var hadNoAttributes = declaration.AttributeLists.Count == 0;
            var leading = hadNoAttributes ? declaration.GetLeadingTrivia() : default;

            for (var i = 0; i < toAdd.Count; i++)
            {
                var attributeList = SyntaxFactory.AttributeList(SyntaxFactory.SingletonSeparatedList(
                        SyntaxFactory.Attribute(
                            SyntaxFactory.ParseName("global::System.Text.Json.Serialization.JsonSerializable"),
                            SyntaxFactory.ParseAttributeArgumentList($"(typeof({toAdd[i]}))"))))
                    .WithAdditionalAnnotations(Simplifier.Annotation, Formatter.Annotation)
                    .WithTrailingTrivia(endOfLine);
                if (hadNoAttributes && i == 0)
                {
                    attributeList = attributeList.WithLeadingTrivia(leading);
                }
                newLists[i] = attributeList;
            }

            var updated = hadNoAttributes
                ? declaration.WithoutLeadingTrivia().AddAttributeLists(newLists)
                : declaration.AddAttributeLists(newLists);

            return solution.WithDocumentSyntaxRoot(document.Id, root.ReplaceNode(declaration, updated));
        }

        private static SyntaxTrivia DetectEndOfLine(SyntaxNode root, ClassDeclarationSyntax declaration)
        {
            var lastAttrEol = declaration.AttributeLists.LastOrDefault()?.GetTrailingTrivia()
                .FirstOrDefault(t => t.IsKind(SyntaxKind.EndOfLineTrivia));
            if (lastAttrEol is { } eol && eol.IsKind(SyntaxKind.EndOfLineTrivia))
            {
                return eol;
            }
            var treeEol = root.DescendantTrivia().FirstOrDefault(t => t.IsKind(SyntaxKind.EndOfLineTrivia));
            if (treeEol.IsKind(SyntaxKind.EndOfLineTrivia))
            {
                return treeEol;
            }
            return SyntaxFactory.LineFeed;
        }

        private sealed class DeduplicatingFixAllProvider : FixAllProvider
        {
            public static readonly DeduplicatingFixAllProvider Instance = new();

            private static readonly ImmutableArray<FixAllScope> Scopes = ImmutableArray.Create(
                FixAllScope.Document, FixAllScope.Project, FixAllScope.Solution);

            public override IEnumerable<FixAllScope> GetSupportedFixAllScopes() => Scopes;

            public override IEnumerable<string> GetSupportedFixAllDiagnosticIds(CodeFixProvider originalCodeFixProvider) => FixableIds;

            public override Task<CodeAction?> GetFixAsync(FixAllContext fixAllContext)
            {
                var action = CodeAction.Create(
                    "Add missing [JsonSerializable(typeof(...))] attributes to the PgBolt JSON context",
                    ct => FixAllAsync(fixAllContext, ct),
                    equivalenceKey: DiagnosticId);
                return Task.FromResult<CodeAction?>(action);
            }

            private static async Task<Solution> FixAllAsync(FixAllContext fixAllContext, CancellationToken ct)
            {
                var groups = new Dictionary<(ProjectId ProjectId, string ContextType), SortedSet<string>>();

                switch (fixAllContext.Scope)
                {
                    case FixAllScope.Document when fixAllContext.Document is { } document:
                        Collect(groups, document.Project.Id,
                            await fixAllContext.GetDocumentDiagnosticsAsync(document).ConfigureAwait(false));
                        break;
                    case FixAllScope.Project:
                        Collect(groups, fixAllContext.Project.Id,
                            await fixAllContext.GetAllDiagnosticsAsync(fixAllContext.Project).ConfigureAwait(false));
                        break;
                    case FixAllScope.Solution:
                        foreach (var project in fixAllContext.Solution.Projects)
                        {
                            Collect(groups, project.Id,
                                await fixAllContext.GetAllDiagnosticsAsync(project).ConfigureAwait(false));
                        }
                        break;
                    default:
                        return fixAllContext.Solution;
                }

                var solution = fixAllContext.Solution;
                foreach (var pair in groups)
                {
                    var ordered = new string[pair.Value.Count];
                    pair.Value.CopyTo(ordered);
                    solution = await AddAttributesAsync(solution, pair.Key.ProjectId, pair.Key.ContextType, ordered, ct)
                        .ConfigureAwait(false);
                }
                return solution;
            }

            private static void Collect(
                Dictionary<(ProjectId ProjectId, string ContextType), SortedSet<string>> groups,
                ProjectId projectId,
                ImmutableArray<Diagnostic> diagnostics)
            {
                for (var i = 0; i < diagnostics.Length; i++)
                {
                    if (!TryReadProperties(diagnostics[i], out var argsType, out var contextType))
                    {
                        continue;
                    }
                    var key = (projectId, contextType);
                    if (!groups.TryGetValue(key, out var set))
                    {
                        set = new SortedSet<string>(StringComparer.Ordinal);
                        groups.Add(key, set);
                    }
                    set.Add(argsType);
                }
            }
        }
    }
}
