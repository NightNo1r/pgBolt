using System.Collections.Generic;
using System.Linq;
using System.Threading;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace PgBolt.Generators.Analysis
{
    /// <summary>
    /// BOLT009 (§5.4, part 5) detects an IJobClient.Workflow() chain or local whose values never reach SubmitAsync in the
    /// same method. Tracks derived steps, inline batch lambda parameters, EnqueueMany lists and items, locals, conditional
    /// and coalescing expressions, switch arms, assignments, conditional access and is/switch pattern locals. Batch bodies
    /// supplied as method groups are outside the analysis (see BatchBodyCall). To avoid false positives, unrecognized uses
    /// count as escapes, including returns, arguments, fields, tuples, collections, delegates and deconstruction.
    /// Recognized uses include call receivers, conditional access, property reads, local assignments, expression branches,
    /// type tests, non-positional patterns and discarded expression statements. The heuristic ignores statement order and
    /// control-flow branches.
    /// </summary>
    internal sealed class WorkflowSubmitAnalysis
    {
        private readonly INamedTypeSymbol _client;
        private readonly INamedTypeSymbol _workflow;
        private readonly INamedTypeSymbol _node;

        private WorkflowSubmitAnalysis(INamedTypeSymbol client, INamedTypeSymbol workflow, INamedTypeSymbol node)
        {
            _client = client;
            _workflow = workflow;
            _node = node;
        }

        public static WorkflowSubmitAnalysis? TryCreate(Compilation compilation)
        {
            var client = compilation.GetTypeByMetadataName(KnownNames.JobClientMetadata);
            var workflow = compilation.GetTypeByMetadataName(KnownNames.WorkflowMetadata);
            var node = compilation.GetTypeByMetadataName(KnownNames.NodeStepMetadata);
            return client is null || workflow is null || node is null ? null : new WorkflowSubmitAnalysis(client, workflow, node);
        }

        /// <summary>
        /// Runs AnalyzeBlock only when a block calls IJobClient.Workflow, avoiding traversal of method bodies without
        /// workflows.
        /// </summary>
        public void OnBlockStart(OperationBlockStartAnalysisContext start)
        {
            var hasWorkflow = false;
            start.RegisterOperationAction(ctx =>
            {
                if (IsWorkflowCall((IInvocationOperation)ctx.Operation))
                    Volatile.Write(ref hasWorkflow, true);
            }, OperationKind.Invocation);
            start.RegisterOperationBlockEndAction(ctx =>
            {
                if (Volatile.Read(ref hasWorkflow))
                    AnalyzeBlock(ctx);
            });
        }

        public void AnalyzeBlock(OperationBlockAnalysisContext ctx)
        {
            foreach (var block in ctx.OperationBlocks)
            {
                var all = block.Descendants().ToList();
                var roots = all.OfType<IInvocationOperation>().Where(IsWorkflowCall).ToList();
                if (roots.Count == 0)
                    continue;
                var candidates = all.Where(CanJoin).ToList();   // once per block, not per Workflow()
                foreach (var root in roots)
                {
                    if ((HasStoredLocal(root) || IsReceiver(root)) && !Escapes(root, candidates))
                    {
                        ctx.ReportDiagnostic(Diagnostic.Create(Diagnostics.WorkflowNotSubmitted, root.Syntax.GetLocation()));
                    }
                }
            }
        }

        /// <summary>Operation kinds that can participate in the tracked flow (switch cases in Escapes).</summary>
        private static bool CanJoin(IOperation op) =>
            op is IInvocationOperation or ILocalReferenceOperation or IParameterReferenceOperation or IPropertyReferenceOperation
                or IConditionalOperation or ICoalesceOperation or ISwitchExpressionOperation or IConditionalAccessOperation
                or IConditionalAccessInstanceOperation or ISimpleAssignmentOperation;

        /// <summary>Matches IJobClient.Workflow and its implementations. Overloads returning a type other than IWorkflow are excluded as roots.</summary>
        private bool IsWorkflowCall(IInvocationOperation invocation) =>
            invocation.TargetMethod.Name == "Workflow"
            && SymbolEqualityComparer.Default.Equals(invocation.TargetMethod.ReturnType, _workflow)
            && KnownNames.Implements(invocation.TargetMethod.ContainingType, _client);

        private bool IsFlowType(ITypeSymbol? type) =>
            type is INamedTypeSymbol named
            && (SymbolEqualityComparer.Default.Equals(named, _workflow) || KnownNames.Implements(named, _node));

        /// <summary>Generic type whose sole argument is a flow type, such as IReadOnlyList&lt;IJobStep&gt; from EnqueueMany.</summary>
        private bool IsFlowList(ITypeSymbol? type) =>
            type is INamedTypeSymbol { IsGenericType: true, TypeArguments.Length: 1 } named && IsFlowType(named.TypeArguments[0]);

        /// <summary>Follows values derived from root. Returns true if any is submitted or escapes analysis.</summary>
        private bool Escapes(IInvocationOperation root, List<IOperation> candidates)
        {
            var flow = new HashSet<IOperation> { root };
            var locals = new HashSet<ILocalSymbol>(SymbolEqualityComparer.Default);
            AddStoredLocals(root, locals);
            bool InFlow(IOperation? op) => op is not null && flow.Contains(Unwrap(op));

            for (var changed = true; changed;)
            {
                changed = false;
                for (var i = 0; i < candidates.Count; i++)
                {
                    var op = candidates[i];
                    if (flow.Contains(op))
                    {
                        continue;
                    }
                    var joins = op switch
                    {
                        IInvocationOperation call => InFlow(call.Instance)
                            && (IsFlowType(call.TargetMethod.ReturnType) || IsFlowList(call.TargetMethod.ReturnType)),
                        ILocalReferenceOperation local => locals.Contains(local.Local),
                        IParameterReferenceOperation parameter => InFlow(BatchBodyCall(parameter)),
                        IPropertyReferenceOperation property => InFlow(property.Instance) && IsFlowType(property.Type),
                        IConditionalOperation conditional => InFlow(conditional.WhenTrue) || InFlow(conditional.WhenFalse),
                        ICoalesceOperation coalesce => InFlow(coalesce.Value) || InFlow(coalesce.WhenNull),
                        ISwitchExpressionOperation switchExpression => AnyArmInFlow(switchExpression, flow),
                        IConditionalAccessOperation access => InFlow(access.WhenNotNull),
                        IConditionalAccessInstanceOperation => ConditionalAccessOf(op) is { } access && InFlow(access.Operation),
                        ISimpleAssignmentOperation assignment => InFlow(assignment.Value),
                        _ => false,
                    };
                    if (joins && flow.Add(op))
                    {
                        changed = true;
                        AddStoredLocals(op, locals);
                    }
                }
            }

            foreach (var op in flow)
            {
                if (Leaves(op))
                {
                    return true;
                }
            }
            return false;
        }

        private static bool AnyArmInFlow(ISwitchExpressionOperation switchExpression, HashSet<IOperation> flow)
        {
            var arms = switchExpression.Arms;
            for (var i = 0; i < arms.Length; i++)
            {
                if (flow.Contains(Unwrap(arms[i].Value)))
                {
                    return true;
                }
            }
            return false;
        }

        /// <summary>
        /// Returns true if the value is a SubmitAsync receiver or escapes into an unrecognized operation. Escapes suppress
        /// BOLT009.
        /// </summary>
        private static bool Leaves(IOperation op)
        {
            switch (Parent(op))
            {
                case IIsPatternOperation isPattern when Is(isPattern.Value, op):
                    return IsPositional(isPattern.Pattern);  // positional subpattern calls Deconstruct on the value
                case ISwitchOperation statement when Is(statement.Value, op):
                    for (var i = 0; i < statement.Cases.Length; i++)
                    {
                        var clauses = statement.Cases[i].Clauses;
                        for (var j = 0; j < clauses.Length; j++)
                        {
                            if (clauses[j] is IPatternCaseClauseOperation clause && IsPositional(clause.Pattern))
                            {
                                return true;
                            }
                        }
                    }
                    return false;
                case ISwitchExpressionOperation expression when Is(expression.Value, op):
                    for (var i = 0; i < expression.Arms.Length; i++)
                    {
                        if (IsPositional(expression.Arms[i].Pattern))
                        {
                            return true;
                        }
                    }
                    return false;
                case IInvocationOperation call when Is(call.Instance, op):
                    return call.TargetMethod.Name == "SubmitAsync";
                case IPropertyReferenceOperation property when Is(property.Instance, op):
                    return false;  // reading Id, etc.
                case IConditionalAccessOperation:
                    return false;  // receiver of ?. (usage tracked via IConditionalAccessInstance) or branch
                case IIsTypeOperation:
                    return false;
                case ISimpleAssignmentOperation assignment:
                    return !Is(assignment.Target, op) && !IsPlainLocal(assignment.Target);
                case IVariableInitializerOperation { Parent: IVariableDeclaratorOperation declarator }:
                    return declarator.Symbol.RefKind != RefKind.None;
                case IConditionalOperation:
                case ICoalesceOperation:
                    return false;  // branch: expression itself is in the flow
                case ISwitchExpressionArmOperation arm:
                    return !Is(arm.Value, op);
                case IExpressionStatementOperation:
                    return false;
                default:
                    return true;
            }
        }

        /// <summary>
        /// Finds the call receiving the lambda that owns this parameter (b in wf.StartBatch(b => …)), or null. The batch
        /// parameter joins the flow at StartBatch or ContinueWithBatch. A method-group body that stores steps in captured
        /// locals and submits them later can trigger a false BOLT009. Use an inline lambda for that case.
        /// </summary>
        private static IInvocationOperation? BatchBodyCall(IParameterReferenceOperation reference)
        {
            for (var ancestor = reference.Parent; ancestor is not null; ancestor = ancestor.Parent)
            {
                if (ancestor is IAnonymousFunctionOperation lambda
                    && SymbolEqualityComparer.Default.Equals(lambda.Symbol, reference.Parameter.ContainingSymbol))
                {
                    return lambda.Parent is IDelegateCreationOperation creation
                        && Parent(creation) is IArgumentOperation { Parent: IInvocationOperation call } ? call : null;
                }
            }
            return null;
        }

        private static bool Is(IOperation? candidate, IOperation op) => candidate is not null && Unwrap(candidate) == op;

        private static bool IsPlainLocal(IOperation target) => target is ILocalReferenceOperation { Local.RefKind: RefKind.None };

        private static bool IsReceiver(IOperation op) => Parent(op) switch
        {
            IInvocationOperation call => Is(call.Instance, op),
            IConditionalAccessOperation access => Is(access.Operation, op),
            _ => false,
        };

        /// <summary>
        /// Finds locals holding the value through a declaration initializer, assignment or top-level declaration in an is,
        /// case or switch-arm pattern. Nested subpatterns read properties instead.
        /// </summary>
        private static void AddStoredLocals(IOperation op, HashSet<ILocalSymbol> locals)
        {
            switch (Parent(op))
            {
                case IVariableInitializerOperation { Parent: IVariableDeclaratorOperation declarator }:
                    locals.Add(declarator.Symbol);
                    break;
                case ISimpleAssignmentOperation { Target: ILocalReferenceOperation local } assignment when Is(assignment.Value, op):
                    locals.Add(local.Local);
                    break;
                case IIsPatternOperation isPattern when Is(isPattern.Value, op):
                    AddDeclaredLocals(isPattern.Pattern, locals);
                    break;
                case ISwitchOperation statement when Is(statement.Value, op):
                    for (var i = 0; i < statement.Cases.Length; i++)
                    {
                        var clauses = statement.Cases[i].Clauses;
                        for (var j = 0; j < clauses.Length; j++)
                        {
                            if (clauses[j] is IPatternCaseClauseOperation clause)
                            {
                                AddDeclaredLocals(clause.Pattern, locals);
                            }
                        }
                    }
                    break;
                case ISwitchExpressionOperation expression when Is(expression.Value, op):
                    for (var i = 0; i < expression.Arms.Length; i++)
                    {
                        AddDeclaredLocals(expression.Arms[i].Pattern, locals);
                    }
                    break;
            }
        }

        private static bool HasStoredLocal(IOperation op)
        {
            switch (Parent(op))
            {
                case IVariableInitializerOperation { Parent: IVariableDeclaratorOperation }:
                case ISimpleAssignmentOperation { Target: ILocalReferenceOperation } assignment when Is(assignment.Value, op):
                    return true;
                case IIsPatternOperation isPattern when Is(isPattern.Value, op):
                    return HasDeclaredLocal(isPattern.Pattern);
                case ISwitchOperation statement when Is(statement.Value, op):
                    for (var i = 0; i < statement.Cases.Length; i++)
                    {
                        var clauses = statement.Cases[i].Clauses;
                        for (var j = 0; j < clauses.Length; j++)
                        {
                            if (clauses[j] is IPatternCaseClauseOperation clause && HasDeclaredLocal(clause.Pattern))
                            {
                                return true;
                            }
                        }
                    }
                    return false;
                case ISwitchExpressionOperation expression when Is(expression.Value, op):
                    for (var i = 0; i < expression.Arms.Length; i++)
                    {
                        if (HasDeclaredLocal(expression.Arms[i].Pattern))
                        {
                            return true;
                        }
                    }
                    return false;
                default:
                    return false;
            }
        }

        /// <summary>Locals bound to the value itself by a declaration pattern or either side of an and pattern.</summary>
        private static void AddDeclaredLocals(IPatternOperation pattern, HashSet<ILocalSymbol> locals)
        {
            switch (pattern)
            {
                case IDeclarationPatternOperation { DeclaredSymbol: ILocalSymbol local }:
                    locals.Add(local);
                    break;
                case IRecursivePatternOperation { DeclaredSymbol: ILocalSymbol local }:
                    locals.Add(local);
                    break;
                case IBinaryPatternOperation binary:
                    AddDeclaredLocals(binary.LeftPattern, locals);
                    AddDeclaredLocals(binary.RightPattern, locals);
                    break;
            }
        }

        private static bool HasDeclaredLocal(IPatternOperation pattern) => pattern switch
        {
            IDeclarationPatternOperation { DeclaredSymbol: ILocalSymbol } => true,
            IRecursivePatternOperation { DeclaredSymbol: ILocalSymbol } => true,
            IBinaryPatternOperation binary => HasDeclaredLocal(binary.LeftPattern) || HasDeclaredLocal(binary.RightPattern),
            _ => false,
        };

        private static bool IsPositional(IPatternOperation pattern) =>
            pattern.DescendantsAndSelf().OfType<IRecursivePatternOperation>().Any(recursive => !recursive.DeconstructionSubpatterns.IsEmpty);

        /// <summary>Finds the conditional access owning x in x?.M() by locating the nearest ancestor reached through its WhenNotNull branch.</summary>
        private static IConditionalAccessOperation? ConditionalAccessOf(IOperation instance)
        {
            for (var (child, parent) = (instance, instance.Parent); parent is not null; (child, parent) = (parent, parent.Parent))
            {
                if (parent is IConditionalAccessOperation access && access.WhenNotNull == child)
                    return access;
            }
            return null;
        }

        private static IOperation Unwrap(IOperation op)
        {
            while (op is IConversionOperation { OperatorMethod: null } conversion)  // user-defined conversion counts as an escape
                op = conversion.Operand;
            return op;
        }

        private static IOperation? Parent(IOperation op)
        {
            var parent = op.Parent;
            while (parent is IConversionOperation { OperatorMethod: null })
                parent = parent.Parent;
            return parent;
        }
    }
}
