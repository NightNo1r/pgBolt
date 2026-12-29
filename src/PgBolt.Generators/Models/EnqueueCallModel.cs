using System.Threading;
using Microsoft.CodeAnalysis;

namespace PgBolt.Generators
{
    /// <summary>Call sites requiring TArgs metadata: EnqueueAsync, EnqueueManyAsync, AddToBatchAsync, AddManyToBatchAsync, typed recurring calls (part 4) and typed workflow steps (part 5).</summary>
    internal static class EnqueueCallModel
    {
        public static JobTypeModel? From(GeneratorSyntaxContext ctx, CancellationToken ct)
        {
            if (ctx.SemanticModel.GetSymbolInfo(ctx.Node, ct).Symbol is not IMethodSymbol method)
            {
                return null;
            }
            // Reject non-generic and multi-arg methods before any metadata lookups.
            if (!method.IsGenericMethod || method.TypeArguments.Length != 1)
            {
                return null;
            }
            if (method.TypeArguments[0] is not INamedTypeSymbol args)
            {
                return null;
            }

            var compilation = ctx.SemanticModel.Compilation;
            var callSite = method.Name switch
            {
                "EnqueueAsync" or "EnqueueManyAsync" or "AddToBatchAsync" or "AddManyToBatchAsync" =>
                    KnownNames.Implements(method.ContainingType, compilation.GetTypeByMetadataName(KnownNames.JobClientMetadata)),
                "AddOrUpdateAsync" =>
                    KnownNames.Implements(method.ContainingType, compilation.GetTypeByMetadataName(KnownNames.RecurringManagerMetadata)),
                "AddRecurring" =>
                    compilation.GetTypeByMetadataName(KnownNames.OptionsMetadata) is { } options
                    && SymbolEqualityComparer.Default.Equals(method.ContainingType, options),
                "Enqueue" =>
                    KnownNames.Implements(method.ContainingType, compilation.GetTypeByMetadataName(KnownNames.WorkflowScopeMetadata)),
                "ContinueWith" =>
                    KnownNames.Implements(method.ContainingType, compilation.GetTypeByMetadataName(KnownNames.NodeStepMetadata)),
                "EnqueueMany" =>
                    KnownNames.Implements(method.ContainingType, compilation.GetTypeByMetadataName(KnownNames.BatchBuilderMetadata)),
                _ => false,
            };
            if (!callSite)
            {
                return null;
            }
            return JobTypeModel.FromType(
                args,
                compilation.GetTypeByMetadataName(KnownNames.JobAttribute),
                compilation.GetTypeByMetadataName(KnownNames.JobAliasAttribute));
        }
    }
}
