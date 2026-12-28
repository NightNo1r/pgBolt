using System;
using System.Collections.Generic;
using Microsoft.CodeAnalysis;

namespace PgBolt.Generators
{
    internal sealed record JsonContextModel(string? ContextFqn, EquatableArray<string> Types)
    {
        public bool Contains(string typeFqn) => Types.BinarySearch(typeFqn, StringComparer.Ordinal) >= 0;

        public static JsonContextModel From(Compilation compilation)
        {
            var jsonContextAttr = compilation.GetTypeByMetadataName(KnownNames.JsonContextAttribute);
            if (jsonContextAttr is null)
            {
                return new JsonContextModel(null, new EquatableArray<string>(Array.Empty<string>()));
            }

            var attrs = compilation.Assembly.GetAttributes();
            for (var i = 0; i < attrs.Length; i++)
            {
                var attr = attrs[i];
                if (!SymbolEqualityComparer.Default.Equals(attr.AttributeClass, jsonContextAttr)
                    || attr.ConstructorArguments.Length != 1
                    || attr.ConstructorArguments[0].Value is not INamedTypeSymbol context)
                {
                    continue;
                }

                var serializableAttr = compilation.GetTypeByMetadataName(KnownNames.JsonSerializableAttribute);
                string[] types;
                if (serializableAttr is null)
                {
                    types = Array.Empty<string>();
                }
                else
                {
                    var contextAttrs = context.GetAttributes();
                    var list = new List<string>(contextAttrs.Length);
                    for (var j = 0; j < contextAttrs.Length; j++)
                    {
                        var a = contextAttrs[j];
                        if (SymbolEqualityComparer.Default.Equals(a.AttributeClass, serializableAttr)
                            && a.ConstructorArguments.Length > 0
                            && a.ConstructorArguments[0].Value is ITypeSymbol t)
                        {
                            list.Add(t.ToDisplayString(KnownNames.Fq));
                        }
                    }
                    list.Sort(StringComparer.Ordinal);
                    types = list.Count > 0 ? list.ToArray() : Array.Empty<string>();
                }
                return new JsonContextModel(context.ToDisplayString(KnownNames.Fq), new EquatableArray<string>(types));
            }
            return new JsonContextModel(null, new EquatableArray<string>(Array.Empty<string>()));
        }
    }
}
