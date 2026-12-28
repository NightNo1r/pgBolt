using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Globalization;
using System.Threading;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace PgBolt.Generators.Analysis
{
    internal sealed class AnalysisState
    {
        private readonly INamedTypeSymbol _jobAttribute;
        private readonly INamedTypeSymbol? _jobAliasAttribute;
        private readonly INamedTypeSymbol _jobInterface;
        private readonly INamedTypeSymbol _jobClient;
        private readonly INamedTypeSymbol? _recurringManager;
        private readonly INamedTypeSymbol? _options;
        private readonly INamedTypeSymbol? _serverExtensions;
        private readonly INamedTypeSymbol? _context;
        private readonly INamedTypeSymbol? _workflowScope, _nodeStep, _batchBuilder;
        private readonly HashSet<ITypeSymbol> _contextTypes;
        private readonly List<Location> _jsonContextLocations;
        private readonly ConcurrentDictionary<string, ConcurrentBag<INamedTypeSymbol>> _names = new();
        private readonly ConcurrentBag<(Location Location, string Name)> _selfDuplicateNames = new();
        private readonly ConcurrentDictionary<ITypeSymbol, ConcurrentBag<INamedTypeSymbol>> _executors = new(SymbolEqualityComparer.Default);
        private readonly ConcurrentBag<Location> _addServerLocations = new();
        private int _usages;
        private int _hasAddPgBoltServer;
        private int _hasAddJobs;

        private AnalysisState(
            INamedTypeSymbol jobAttribute,
            INamedTypeSymbol? jobAliasAttribute,
            INamedTypeSymbol jobInterface,
            INamedTypeSymbol jobClient,
            INamedTypeSymbol? context,
            HashSet<ITypeSymbol> contextTypes,
            List<Location> jsonContextLocations,
            INamedTypeSymbol? recurringManager,
            INamedTypeSymbol? options,
            INamedTypeSymbol? serverExtensions,
            INamedTypeSymbol? workflowScope,
            INamedTypeSymbol? nodeStep,
            INamedTypeSymbol? batchBuilder)
        {
            _jobAttribute = jobAttribute;
            _jobAliasAttribute = jobAliasAttribute;
            _jobInterface = jobInterface;
            _jobClient = jobClient;
            _context = context;
            _contextTypes = contextTypes;
            _jsonContextLocations = jsonContextLocations;
            _recurringManager = recurringManager;
            _options = options;
            _serverExtensions = serverExtensions;
            _workflowScope = workflowScope;
            _nodeStep = nodeStep;
            _batchBuilder = batchBuilder;
        }

        public static AnalysisState? TryCreate(Compilation compilation)
        {
            var jobAttribute = compilation.GetTypeByMetadataName(KnownNames.JobAttribute);
            var jobInterface = compilation.GetTypeByMetadataName(KnownNames.JobInterfaceMetadata);
            var jobClient = compilation.GetTypeByMetadataName(KnownNames.JobClientMetadata);
            if (jobAttribute is null || jobInterface is null || jobClient is null)
            {
                return null;
            }

            INamedTypeSymbol? context = null;
            var types = new HashSet<ITypeSymbol>(SymbolEqualityComparer.Default);
            var jsonContextLocations = new List<Location>();
            var jsonContextAttr = compilation.GetTypeByMetadataName(KnownNames.JsonContextAttribute);
            if (jsonContextAttr is not null)
            {
                var serializableAttr = compilation.GetTypeByMetadataName(KnownNames.JsonSerializableAttribute);
                var attrs = compilation.Assembly.GetAttributes();
                for (var i = 0; i < attrs.Length; i++)
                {
                    var attr = attrs[i];
                    if (!SymbolEqualityComparer.Default.Equals(attr.AttributeClass, jsonContextAttr))
                    {
                        continue;
                    }
                    jsonContextLocations.Add(attr.ApplicationSyntaxReference?.GetSyntax().GetLocation() ?? Location.None);

                    // Match JsonContextModel.From by reading types from the first valid context attribute.
                    if (context is not null
                        || attr.ConstructorArguments.Length != 1
                        || attr.ConstructorArguments[0].Value is not INamedTypeSymbol ctx)
                    {
                        continue;
                    }
                    context = ctx;
                    if (serializableAttr is null)
                    {
                        continue;
                    }
                    var ctxAttrs = ctx.GetAttributes();
                    for (var j = 0; j < ctxAttrs.Length; j++)
                    {
                        var a = ctxAttrs[j];
                        if (SymbolEqualityComparer.Default.Equals(a.AttributeClass, serializableAttr)
                            && a.ConstructorArguments.Length > 0
                            && a.ConstructorArguments[0].Value is ITypeSymbol t)
                        {
                            types.Add(t);
                        }
                    }
                }
            }
            return new AnalysisState(
                jobAttribute,
                compilation.GetTypeByMetadataName(KnownNames.JobAliasAttribute),
                jobInterface,
                jobClient,
                context,
                types,
                jsonContextLocations,
                compilation.GetTypeByMetadataName(KnownNames.RecurringManagerMetadata),
                compilation.GetTypeByMetadataName(KnownNames.OptionsMetadata),
                compilation.GetTypeByMetadataName(KnownNames.ServerExtensionsMetadata),
                compilation.GetTypeByMetadataName(KnownNames.WorkflowScopeMetadata),
                compilation.GetTypeByMetadataName(KnownNames.NodeStepMetadata),
                compilation.GetTypeByMetadataName(KnownNames.BatchBuilderMetadata));
        }

        public void AnalyzeNamedType(SymbolAnalysisContext ctx)
        {
            var type = (INamedTypeSymbol)ctx.Symbol;
            HashSet<string>? ownNames = null;

            var attr = FindJobAttribute(type);
            if (attr is not null)
            {
                // Compute location eagerly instead of inside a local function so captured attr stays non-null (CS8602).
                var location = attr.ApplicationSyntaxReference?.GetSyntax(ctx.CancellationToken).GetLocation() ?? type.Locations[0];

                if (attr.ConstructorArguments.Length == 1
                    && attr.ConstructorArguments[0].Kind == TypedConstantKind.Primitive
                    && attr.ConstructorArguments[0].Value is string name)
                {
                    if (!JobNames.IsValid(name))
                    {
                        ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.InvalidName, location, name));
                    }
                    ownNames ??= new HashSet<string>(StringComparer.Ordinal);
                    ownNames.Add(name);
                    _names.GetOrAdd(name, _ => new ConcurrentBag<INamedTypeSymbol>()).Add(type);
                }

                AnalyzeJobNamedArguments(ctx, attr, location);
            }

            if (_jobAliasAttribute is not null)
            {
                AnalyzeJobAliases(ctx, type, ownNames);
            }

            if (type.TypeKind == TypeKind.Interface || (type.TypeKind == TypeKind.Class && type.IsAbstract))
            {
                return;
            }
            var isUnsupported = type.TypeKind == TypeKind.Struct || KnownNames.IsGenericOrNestedInGeneric(type);
            foreach (var i in type.AllInterfaces)
            {
                if (!SymbolEqualityComparer.Default.Equals(i.OriginalDefinition, _jobInterface))
                {
                    continue;
                }
                var args = i.TypeArguments[0];
                if (isUnsupported)
                {
                    ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.UnsupportedExecutor, type.Locations[0],
                        type.Name, args.ToDisplayString()));
                    continue;
                }
                if (type.TypeKind != TypeKind.Class)
                {
                    continue;
                }
                Interlocked.Increment(ref _usages);
                if (!HasJobAttribute(args))
                {
                    ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.ArgsNotJob, type.Locations[0], type.Name, args.ToDisplayString()));
                    continue;
                }
                _executors.GetOrAdd(args, _ => new ConcurrentBag<INamedTypeSymbol>()).Add(type);
                CheckCoverage(args, type.Locations[0], ctx.ReportDiagnostic);
            }
        }

        private static void AnalyzeJobNamedArguments(SymbolAnalysisContext ctx, AttributeData attr, Location location)
        {
            foreach (var arg in attr.NamedArguments)
            {
                if (arg.Value.Kind == TypedConstantKind.Error)
                {
                    continue;
                }
                switch (arg.Key)
                {
                    case "TimeoutSeconds" when arg.Value.Kind == TypedConstantKind.Primitive && arg.Value.Value is int timeout:
                        if (timeout < 0)
                        {
                            ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.InvalidTimeout, location,
                                timeout.ToString(CultureInfo.InvariantCulture)));
                        }
                        else if (timeout > Diagnostics.MaxTimeoutSeconds)
                        {
                            ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.TimeoutAboveLimit, location,
                                timeout.ToString(CultureInfo.InvariantCulture)));
                        }
                        break;
                    case "MaxAttempts" when arg.Value.Kind == TypedConstantKind.Primitive && arg.Value.Value is int maxAttempts && maxAttempts <= 0:
                        ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.InvalidJobAttribute, location,
                            "MaxAttempts", $"must be > 0, but is {maxAttempts.ToString(CultureInfo.InvariantCulture)}"));
                        break;
                    case "Queue" when (arg.Value.Kind != TypedConstantKind.Array && arg.Value.IsNull)
                        || (arg.Value.Kind == TypedConstantKind.Primitive && arg.Value.Value is string queue && string.IsNullOrWhiteSpace(queue)):
                        ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.InvalidJobAttribute, location,
                            "Queue", "must not be null, empty, or whitespace"));
                        break;
                    case "RetryDelaysSeconds" when arg.Value.Kind == TypedConstantKind.Array && !arg.Value.IsNull:
                        var values = arg.Value.Values;
                        for (var i = 0; i < values.Length; i++)
                        {
                            if (values[i].Kind == TypedConstantKind.Primitive && values[i].Value is int seconds && seconds < 0)
                            {
                                ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.InvalidJobAttribute, location,
                                    "RetryDelaysSeconds", $"elements must be >= 0, but found {seconds.ToString(CultureInfo.InvariantCulture)}"));
                            }
                        }
                        break;
                }
            }
        }

        private void AnalyzeJobAliases(SymbolAnalysisContext ctx, INamedTypeSymbol type, HashSet<string>? ownNames)
        {
            var attrs = type.GetAttributes();
            for (var i = 0; i < attrs.Length; i++)
            {
                var aliasAttr = attrs[i];
                if (!SymbolEqualityComparer.Default.Equals(aliasAttr.AttributeClass, _jobAliasAttribute))
                {
                    continue;
                }
                if (aliasAttr.ConstructorArguments.Length != 1
                    || aliasAttr.ConstructorArguments[0].Kind != TypedConstantKind.Primitive
                    || aliasAttr.ConstructorArguments[0].Value is not string alias)
                {
                    continue;
                }
                var location = aliasAttr.ApplicationSyntaxReference?.GetSyntax(ctx.CancellationToken).GetLocation() ?? type.Locations[0];
                if (!JobNames.IsValid(alias))
                {
                    ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.InvalidName, location, alias));
                }
                ownNames ??= new HashSet<string>(StringComparer.Ordinal);
                if (!ownNames.Add(alias))
                {
                    // Defer CompilationEnd-tagged BOLT002 reporting to OnCompilationEnd.
                    _selfDuplicateNames.Add((location, alias));
                }
                _names.GetOrAdd(alias, _ => new ConcurrentBag<INamedTypeSymbol>()).Add(type);
            }
        }

        public void AnalyzeInvocation(OperationAnalysisContext ctx)
        {
            var method = ((IInvocationOperation)ctx.Operation).TargetMethod;
            if (_serverExtensions is not null
                && method.Name == "AddPgBoltServer"
                && SymbolEqualityComparer.Default.Equals(method.ContainingType, _serverExtensions))
            {
                Volatile.Write(ref _hasAddPgBoltServer, 1);
                _addServerLocations.Add(ctx.Operation.Syntax.GetLocation());
                return;
            }
            if (_options is not null
                && method.Name == "AddJobs"
                && SymbolEqualityComparer.Default.Equals(method.ContainingType, _options))
            {
                Volatile.Write(ref _hasAddJobs, 1);
                return;
            }

            if (!KnownNames.IsClientMethod(method, _jobClient)
                && !KnownNames.IsRecurringMethod(method, _recurringManager, _options)
                && !KnownNames.IsWorkflowMethod(method, _workflowScope, _nodeStep, _batchBuilder))
            {
                return;
            }
            if (method.TypeArguments.Length != 1)
            {
                return;
            }
            var args = method.TypeArguments[0];
            if (args is ITypeParameterSymbol || args.TypeKind == TypeKind.Error)
            {
                return;
            }
            if (!HasJobAttribute(args))
            {
                ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.CallArgsNotJob, ctx.Operation.Syntax.GetLocation(),
                    args.ToDisplayString(), method.Name));
                return;
            }
            Interlocked.Increment(ref _usages);
            CheckCoverage(args, ctx.Operation.Syntax.GetLocation(), ctx.ReportDiagnostic);
        }

        public void OnCompilationEnd(CompilationAnalysisContext ctx)
        {
            if (!_selfDuplicateNames.IsEmpty)
            {
                var selfDuplicates = new List<(Location Location, string Name)>(_selfDuplicateNames);
                selfDuplicates.Sort(static (a, b) =>
                {
                    var locCmp = CompareLocations(a.Location, b.Location);
                    return locCmp != 0 ? locCmp : StringComparer.Ordinal.Compare(a.Name, b.Name);
                });
                for (var i = 0; i < selfDuplicates.Count; i++)
                {
                    ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.DuplicateName,
                        selfDuplicates[i].Location, selfDuplicates[i].Name));
                }
            }
            foreach (var pair in _names)
            {
                var types = GetDistinctSorted(pair.Value);
                if (types is not null)
                {
                    for (var i = 0; i < types.Count; i++)
                    {
                        ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.DuplicateName, types[i].Locations[0], pair.Key));
                    }
                }
            }
            foreach (var pair in _executors)
            {
                var executors = GetDistinctSorted(pair.Value);
                if (executors is not null)
                {
                    for (var i = 0; i < executors.Count; i++)
                    {
                        ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.MultipleExecutors, executors[i].Locations[0], pair.Key.ToDisplayString()));
                    }
                }
            }
            if (_jsonContextLocations.Count > 1)
            {
                _jsonContextLocations.Sort(CompareLocations);
                for (var i = 0; i < _jsonContextLocations.Count; i++)
                {
                    ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.MultipleJsonContexts, _jsonContextLocations[i]));
                }
            }
            if (_context is null && Volatile.Read(ref _usages) > 0)
            {
                ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.MissingJsonContext, Location.None));
            }
            if (Volatile.Read(ref _hasAddPgBoltServer) != 0
                && Volatile.Read(ref _hasAddJobs) == 0
                && !_executors.IsEmpty)
            {
                ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.MissingAddJobs, GetFirstSortedLocation(_addServerLocations)));
            }
        }

        private static Location GetFirstSortedLocation(ConcurrentBag<Location> locations)
        {
            Location? best = null;
            foreach (var loc in locations)
            {
                if (best is null || CompareLocations(loc, best) < 0)
                {
                    best = loc;
                }
            }
            return best ?? Location.None;
        }

        private static int CompareLocations(Location a, Location b)
        {
            var pathCmp = StringComparer.Ordinal.Compare(a.SourceTree?.FilePath, b.SourceTree?.FilePath);
            return pathCmp != 0 ? pathCmp : a.SourceSpan.Start.CompareTo(b.SourceSpan.Start);
        }

        private static List<INamedTypeSymbol>? GetDistinctSorted(ConcurrentBag<INamedTypeSymbol> bag)
        {
            if (bag.Count <= 1)
            {
                return null;
            }
            var unique = new HashSet<INamedTypeSymbol>(SymbolEqualityComparer.Default);
            foreach (var item in bag)
            {
                unique.Add(item);
            }
            if (unique.Count <= 1)
            {
                return null;
            }
            var list = new List<INamedTypeSymbol>(unique);
            list.Sort(static (a, b) =>
            {
                var locA = a.Locations[0];
                var locB = b.Locations[0];
                var pathCmp = StringComparer.Ordinal.Compare(locA.SourceTree?.FilePath, locB.SourceTree?.FilePath);
                return pathCmp != 0 ? pathCmp : locA.SourceSpan.Start.CompareTo(locB.SourceSpan.Start);
            });
            return list;
        }

        private AttributeData? FindJobAttribute(ITypeSymbol type)
        {
            var attrs = type.GetAttributes();
            for (var i = 0; i < attrs.Length; i++)
            {
                if (SymbolEqualityComparer.Default.Equals(attrs[i].AttributeClass, _jobAttribute))
                {
                    return attrs[i];
                }
            }
            return null;
        }

        private bool HasJobAttribute(ITypeSymbol type) => FindJobAttribute(type) is not null;

        private void CheckCoverage(ITypeSymbol args, Location location, System.Action<Diagnostic> report)
        {
            if (_context is null || _contextTypes.Contains(args))
                return;
            var properties = ImmutableDictionary<string, string?>.Empty
                .Add("ArgsType", args.ToDisplayString(KnownNames.Fq))
                .Add("ContextType", KnownNames.MetadataName(_context));
            report(Diagnostic.Create(Diagnostics.MissingJsonType, location, properties, args.ToDisplayString(), _context.Name));
        }
    }
}
