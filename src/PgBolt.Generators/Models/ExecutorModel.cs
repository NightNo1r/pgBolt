using System;
using System.Collections.Generic;
using System.Threading;
using Microsoft.CodeAnalysis;

namespace PgBolt.Generators
{
    internal sealed record ExecutorModel(string JobFqn, JobTypeModel Args)
    {
        private static readonly EquatableArray<ExecutorModel> Empty = new(Array.Empty<ExecutorModel>());

        public static EquatableArray<ExecutorModel> From(GeneratorSyntaxContext ctx, CancellationToken ct)
        {
            if (ctx.SemanticModel.GetDeclaredSymbol(ctx.Node, ct) is not INamedTypeSymbol { TypeKind: TypeKind.Class, IsAbstract: false } type
                || KnownNames.IsGenericOrNestedInGeneric(type))
            {
                return Empty;
            }
            var compilation = ctx.SemanticModel.Compilation;
            var jobInterface = compilation.GetTypeByMetadataName(KnownNames.JobInterfaceMetadata);
            if (jobInterface is null)
            {
                return Empty;
            }
            var jobAttribute = compilation.GetTypeByMetadataName(KnownNames.JobAttribute);
            var jobAliasAttribute = compilation.GetTypeByMetadataName(KnownNames.JobAliasAttribute);
            var jobFqn = type.ToDisplayString(KnownNames.Fq);

            List<ExecutorModel>? results = null;
            foreach (var i in type.AllInterfaces)
            {
                if (SymbolEqualityComparer.Default.Equals(i.OriginalDefinition, jobInterface)
                    && JobTypeModel.FromType(i.TypeArguments[0], jobAttribute, jobAliasAttribute) is { } args)
                {
                    results ??= new List<ExecutorModel>();
                    results.Add(new ExecutorModel(jobFqn, args));
                }
            }
            if (results is null)
            {
                return Empty;
            }
            if (results.Count > 1)
            {
                results.Sort(static (a, b) => StringComparer.Ordinal.Compare(a.Args.TypeFqn, b.Args.TypeFqn));
            }
            return new EquatableArray<ExecutorModel>(results.ToArray());
        }
    }
}
