using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Threading;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace PgBolt.Generators
{
    /// <summary>Incremental source generator emitting PgBolt job metadata and executor registrations without reflection.</summary>
    [Generator(LanguageNames.CSharp)]
    public sealed class JobGenerator : IIncrementalGenerator
    {
        /// <inheritdoc />
        public void Initialize(IncrementalGeneratorInitializationContext context)
        {
            var declared = context.SyntaxProvider.ForAttributeWithMetadataName(KnownNames.JobAttribute,
                    static (node, _) => node is TypeDeclarationSyntax,
                    static (ctx, _) =>
                    {
                        var target = (ITypeSymbol)ctx.TargetSymbol;
                        var jobAliasAttribute = ctx.SemanticModel.Compilation.GetTypeByMetadataName(KnownNames.JobAliasAttribute);
                        var attrs = ctx.Attributes;
                        for (var i = 0; i < attrs.Length; i++)
                        {
                            if (JobTypeModel.FromAttribute(target, attrs[i], jobAliasAttribute) is { } model)
                            {
                                return model;
                            }
                        }
                        return null;
                    })
                .Where(static m => m is not null)
                .Select(static (m, _) => m!)
                .Collect()
                .Select(static (items, _) => NormalizeJobTypes(items));

            var executors = context.SyntaxProvider.CreateSyntaxProvider(
                    IsExecutorCandidate,
                    static (ctx, ct) => ExecutorModel.From(ctx, ct))
                .Where(static items => items.Count > 0)
                .SelectMany(static (items, _) => items)
                .Collect()
                .Select(static (items, _) => NormalizeExecutors(items));

            var calls = context.SyntaxProvider.CreateSyntaxProvider(
                    static (node, _) => node is InvocationExpressionSyntax
                    {
                        Expression: MemberAccessExpressionSyntax { Name.Identifier.ValueText: "EnqueueAsync" or "EnqueueManyAsync" or "AddToBatchAsync" or "AddManyToBatchAsync" or "AddOrUpdateAsync" or "AddRecurring" or "Enqueue" or "ContinueWith" or "EnqueueMany" }
                            or MemberBindingExpressionSyntax { Name.Identifier.ValueText: "EnqueueAsync" or "EnqueueManyAsync" or "AddToBatchAsync" or "AddManyToBatchAsync" or "AddOrUpdateAsync" or "AddRecurring" or "Enqueue" or "ContinueWith" or "EnqueueMany" },
                    },
                    static (ctx, ct) => EnqueueCallModel.From(ctx, ct))
                .Where(static m => m is not null)
                .Select(static (m, _) => m!)
                .Collect()
                .Select(static (items, _) => NormalizeJobTypes(items));

            var json = context.CompilationProvider.Select(static (c, _) => JsonContextModel.From(c));

            var assemblyName = context.CompilationProvider.Select(static (c, _) => c.AssemblyName);
            var rootNamespace = context.AnalyzerConfigOptionsProvider.Combine(assemblyName)
                .Select(static (pair, _) =>
                    pair.Left.GlobalOptions.TryGetValue("build_property.RootNamespace", out var ns) && !string.IsNullOrWhiteSpace(ns)
                        ? ns!
                        : pair.Right ?? "PgBoltGenerated");

            var registryInputs = executors.Combine(json).Combine(rootNamespace);
            context.RegisterSourceOutput(registryInputs, static (spc, data) =>
            {
                var ((executorModels, jsonContext), ns) = data;
                Emitter.EmitRegistry(spc, executorModels, jsonContext, ns);
            });

            var metadataInputs = declared.Combine(executors).Combine(calls).Combine(json);
            context.RegisterSourceOutput(metadataInputs, static (spc, data) =>
            {
                var (((declaredTypes, executorModels), callTypes), jsonContext) = data;
                Emitter.EmitMetadata(spc, declaredTypes, executorModels, callTypes, jsonContext);
            });
        }

        private static bool IsExecutorCandidate(SyntaxNode node, CancellationToken _)
        {
            if (node is ClassDeclarationSyntax cls)
            {
                return cls.BaseList is not null && cls.TypeParameterList is null && !IsAbstract(cls.Modifiers);
            }
            if (node is RecordDeclarationSyntax rec)
            {
                return rec.BaseList is not null
                    && rec.TypeParameterList is null
                    && !rec.ClassOrStructKeyword.IsKind(SyntaxKind.StructKeyword)
                    && !IsAbstract(rec.Modifiers);
            }
            return false;
        }

        private static bool IsAbstract(SyntaxTokenList modifiers)
        {
            for (var i = 0; i < modifiers.Count; i++)
            {
                if (modifiers[i].IsKind(SyntaxKind.AbstractKeyword))
                {
                    return true;
                }
            }
            return false;
        }

        // Deduplicate and ordinal-sort before combining so duplicate or reordered sites keep downstream steps cached.
        private static EquatableArray<JobTypeModel> NormalizeJobTypes(ImmutableArray<JobTypeModel> items)
        {
            if (items.IsDefaultOrEmpty)
            {
                return new EquatableArray<JobTypeModel>(Array.Empty<JobTypeModel>());
            }
            if (items.Length == 1)
            {
                return new EquatableArray<JobTypeModel>(new[] { items[0] });
            }

            var byType = new Dictionary<string, JobTypeModel>(items.Length, StringComparer.Ordinal);
            for (var i = 0; i < items.Length; i++)
            {
                var item = items[i];
                if (!byType.ContainsKey(item.TypeFqn))
                {
                    byType.Add(item.TypeFqn, item);
                }
            }

            var result = new JobTypeModel[byType.Count];
            byType.Values.CopyTo(result, 0);
            Array.Sort(result, static (a, b) => StringComparer.Ordinal.Compare(a.TypeFqn, b.TypeFqn));
            return new EquatableArray<JobTypeModel>(result);
        }

        private static EquatableArray<ExecutorModel> NormalizeExecutors(ImmutableArray<ExecutorModel> items)
        {
            if (items.IsDefaultOrEmpty)
            {
                return new EquatableArray<ExecutorModel>(Array.Empty<ExecutorModel>());
            }
            if (items.Length == 1)
            {
                return new EquatableArray<ExecutorModel>(new[] { items[0] });
            }

            var byPair = new Dictionary<(string JobFqn, string ArgsTypeFqn), ExecutorModel>(items.Length);
            for (var i = 0; i < items.Length; i++)
            {
                var item = items[i];
                var key = (item.JobFqn, item.Args.TypeFqn);
                if (!byPair.ContainsKey(key))
                {
                    byPair.Add(key, item);
                }
            }

            var result = new ExecutorModel[byPair.Count];
            byPair.Values.CopyTo(result, 0);
            Array.Sort(result, static (a, b) =>
            {
                var jobCmp = StringComparer.Ordinal.Compare(a.JobFqn, b.JobFqn);
                return jobCmp != 0 ? jobCmp : StringComparer.Ordinal.Compare(a.Args.TypeFqn, b.Args.TypeFqn);
            });
            return new EquatableArray<ExecutorModel>(result);
        }
    }
}
