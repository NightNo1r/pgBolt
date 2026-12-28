using System;
using System.Collections.Generic;
using Microsoft.CodeAnalysis;

namespace PgBolt.Generators
{
    internal sealed record JobTypeModel(
        string TypeFqn,
        string JobName,
        string Queue,
        int MaxAttempts,
        short Priority,
        EquatableArray<int>? RetryDelays,
        int TimeoutSeconds,
        EquatableArray<string> Aliases)
    {
        public static JobTypeModel? FromType(
            ITypeSymbol type,
            INamedTypeSymbol? jobAttribute = null,
            INamedTypeSymbol? jobAliasAttribute = null)
        {
            var attrs = type.GetAttributes();
            for (var i = 0; i < attrs.Length; i++)
            {
                var attr = attrs[i];
                var matches = jobAttribute is not null
                    ? SymbolEqualityComparer.Default.Equals(attr.AttributeClass, jobAttribute)
                    : attr.AttributeClass?.ToDisplayString() == KnownNames.JobAttribute;
                if (!matches)
                {
                    continue;
                }
                return FromAttribute(type, attr, jobAliasAttribute);
            }
            return null;
        }

        public static JobTypeModel? FromAttribute(
            ITypeSymbol type,
            AttributeData attr,
            INamedTypeSymbol? jobAliasAttribute = null)
        {
            if (attr.ConstructorArguments.Length != 1
                || attr.ConstructorArguments[0].Kind != TypedConstantKind.Primitive
                || attr.ConstructorArguments[0].Value is not string name)
            {
                return null;
            }

            var queue = "default";
            var maxAttempts = 10;
            short priority = 0;
            EquatableArray<int>? delays = null;
            var timeoutSeconds = 0;
            var namedArgs = attr.NamedArguments;
            for (var i = 0; i < namedArgs.Length; i++)
            {
                var arg = namedArgs[i];
                switch (arg.Key)
                {
                    case "Queue" when arg.Value.Kind == TypedConstantKind.Primitive && arg.Value.Value is string q:
                        queue = q;
                        break;
                    case "MaxAttempts" when arg.Value.Kind == TypedConstantKind.Primitive && arg.Value.Value is int m:
                        maxAttempts = m;
                        break;
                    case "Priority" when arg.Value.Kind == TypedConstantKind.Primitive && arg.Value.Value is short p:
                        priority = p;
                        break;
                    case "RetryDelaysSeconds" when arg.Value.Kind == TypedConstantKind.Array && !arg.Value.IsNull:
                        delays = ReadDelays(arg.Value);
                        break;
                    case "TimeoutSeconds" when arg.Value.Kind == TypedConstantKind.Primitive && arg.Value.Value is int t:
                        timeoutSeconds = t;
                        break;
                }
            }
            var aliases = ReadAliases(type, jobAliasAttribute);
            return new JobTypeModel(type.ToDisplayString(KnownNames.Fq), name, queue, maxAttempts, priority, delays, timeoutSeconds, aliases);
        }

        private static EquatableArray<string> ReadAliases(ITypeSymbol type, INamedTypeSymbol? jobAliasAttribute)
        {
            var attrs = type.GetAttributes();
            List<string>? aliases = null;
            for (var i = 0; i < attrs.Length; i++)
            {
                var attr = attrs[i];
                var matches = jobAliasAttribute is not null
                    ? SymbolEqualityComparer.Default.Equals(attr.AttributeClass, jobAliasAttribute)
                    : attr.AttributeClass?.ToDisplayString() == KnownNames.JobAliasAttribute;
                if (!matches
                    || attr.ConstructorArguments.Length != 1
                    || attr.ConstructorArguments[0].Kind != TypedConstantKind.Primitive
                    || attr.ConstructorArguments[0].Value is not string alias)
                {
                    continue;
                }
                aliases ??= new List<string>();
                if (!aliases.Contains(alias))
                {
                    aliases.Add(alias);
                }
            }
            if (aliases is null || aliases.Count == 0)
            {
                return new EquatableArray<string>(Array.Empty<string>());
            }
            aliases.Sort(StringComparer.Ordinal);
            return new EquatableArray<string>(aliases.ToArray());
        }

        // Skip non-int elements so incomplete user syntax in an IDE does not crash generation.
        private static EquatableArray<int> ReadDelays(TypedConstant constant)
        {
            var raw = constant.Values;
            if (raw.IsDefaultOrEmpty)
            {
                return new EquatableArray<int>(Array.Empty<int>());
            }
            var values = new int[raw.Length];
            var count = 0;
            for (var i = 0; i < raw.Length; i++)
            {
                if (raw[i].Kind == TypedConstantKind.Primitive && raw[i].Value is int seconds)
                {
                    values[count++] = seconds;
                }
            }
            if (count != values.Length)
            {
                Array.Resize(ref values, count);
            }
            return new EquatableArray<int>(values);
        }
    }
}
