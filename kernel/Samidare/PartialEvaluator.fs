namespace Kaminari.Samidare

open System
open System.Collections.Generic
open System.Linq.Expressions
open System.Reflection
open System.Linq

/// Represents an extracted query parameter with its name, declared type, and runtime value.
[<NoEquality; NoComparison>]
type internal ExtractedParameter =
    { Name: string; Type: Type; Value: obj }

/// Represents the result of partial evaluation and parameter extraction.
[<NoEquality; NoComparison>]
type internal ExtractionResult =
    {
        /// The normalized expression tree where dynamic parameters have been replaced with parameter placeholders (@p0, @p1, ...).
        NormalizedExpression: Expression
        /// The dictionary of extracted parameter values keyed by parameter name.
        Parameters: Dictionary<string, ExtractedParameter>
    }

/// Performs client-side partial evaluation to fold closure references
/// and local computations into ConstantExpressions or extracted query parameters before AST translation.
module internal PartialEvaluator =

    /// Whether a type is one of windows or of functions over them (Kaminari.Linq.Windows), which say what a query is to compute and are never called.
    let isOfWindows (t: Type) : bool = not (isNull t) && String.Equals(t.Namespace, "Kaminari.Linq.Windows", StringComparison.Ordinal)

    /// Checks if a type is a compiler-generated closure or anonymous class.
    let private isCompilerGenerated (t: Type) : bool =
        if isNull t then
            false
        else
            t.IsDefined(typeof<System.Runtime.CompilerServices.CompilerGeneratedAttribute>, false)

    /// Evaluates a member access, constant, array init, or simple conversion through reflection fast path without compiling a dynamic method.
    let rec internal tryFastEvaluate (expr: Expression) : obj option =
        match expr with
        | null -> Some null
        | :? ConstantExpression as ce -> Some ce.Value
        | :? UnaryExpression as ue when ue.NodeType = ExpressionType.Quote ->
            tryFastEvaluate ue.Operand
        | :? UnaryExpression as ue when
            (ue.NodeType = ExpressionType.Convert || ue.NodeType = ExpressionType.ConvertChecked)
            && isNull ue.Method ->
            match tryFastEvaluate ue.Operand with
            | Some v when isNull v -> Some null
            | Some v when ue.Type.IsInstanceOfType v -> Some v
            | Some v ->
                let targetType =
                    match Nullable.GetUnderlyingType ue.Type with
                    | null -> ue.Type
                    | u -> u

                try
                    if targetType.IsEnum then
                        Some(Enum.ToObject(targetType, v))
                    // A number to another as C# converts it (truncated, wrapped or checked), not as Convert rounds:
                    // (long)1.5 is 1.
                    elif ue.Operand.Type.IsPrimitive && targetType.IsPrimitive then
                        let converted = Expression.MakeUnary(ue.NodeType, Expression.Constant(v, ue.Operand.Type), targetType)
                        Some(Expression.Lambda<Func<obj>>(Expression.Convert(converted, typeof<obj>)).Compile(true).Invoke())
                    else
                        Some(Convert.ChangeType(v, targetType))
                with
                | :? InvalidCastException
                | :? InvalidOperationException
                | :? FormatException
                | :? OverflowException
                | :? ArgumentException -> None
            | None -> None
        | :? MemberExpression as me ->
            if isNull me.Expression then
                // Static member access (e.g. DateTime.Now or static config field)
                match me.Member with
                | :? FieldInfo as fi -> Some(fi.GetValue(null))
                | :? PropertyInfo as pi when pi.CanRead && pi.GetIndexParameters().Length = 0 -> Some(pi.GetValue(null))
                | _ -> None
            else
                match tryFastEvaluate me.Expression with
                | Some targetVal when not (isNull targetVal) ->
                    match me.Member with
                    | :? FieldInfo as fi -> Some(fi.GetValue(targetVal))
                    | :? PropertyInfo as pi when pi.CanRead && pi.GetIndexParameters().Length = 0 ->
                        Some(pi.GetValue(targetVal))
                    | _ -> None
                | _ -> None
        | :? NewArrayExpression as nae when nae.NodeType = ExpressionType.NewArrayInit ->
            let elemType = nae.Type.GetElementType()
            let arr = Array.CreateInstance(elemType, nae.Expressions.Count)

            let rec fill i =
                if i >= nae.Expressions.Count then
                    Some(box arr)
                else
                    match tryFastEvaluate nae.Expressions.[i] with
                    | Some v ->
                        arr.SetValue(v, i)
                        fill (i + 1)
                    | None -> None

            fill 0
        | _ -> None

    /// Evaluates a closed expression subtree to its boxed value.
    /// Uses reflection fast-path for compiler-generated closures to avoid Expression.Compile overhead.
    let internal evaluateSubtree (expr: Expression) : obj =
        match tryFastEvaluate expr with
        | Some value -> value
        | None ->
            // Interpreted: it is run once, and code made for it would cost some hundred times what running it does, at every run of the query.
            let boxed = Expression.Convert(expr, typeof<obj>)
            Expression.Lambda<Func<obj>>(boxed).Compile(preferInterpretation = true).Invoke()

    /// Evaluates expressions that resolve to values (e.g. closures, captured variables, local props, parameterless methods)
    let rec internal tryEvaluate (expr: Expression) : obj option =
        if isNull expr then
            None
        else
            match tryFastEvaluate expr with
            | Some v -> Some v
            | None ->
                match expr with
                // A number the fast path did not convert (a checked conversion that overflows) is no value: its operand
                // is another number.
                | :? UnaryExpression as ue when
                    (ue.NodeType = ExpressionType.Convert || ue.NodeType = ExpressionType.ConvertChecked)
                    && ue.Operand.Type.IsPrimitive
                    && (Nullable.GetUnderlyingType ue.Type |> Option.ofObj |> Option.defaultValue ue.Type).IsPrimitive ->
                    None
                | :? UnaryExpression as ue when
                    ue.NodeType = ExpressionType.Convert
                    || ue.NodeType = ExpressionType.ConvertChecked
                    || ue.NodeType = ExpressionType.Quote ->
                    tryEvaluate ue.Operand
                | :? MethodCallExpression as mc when mc.Arguments.Count = 0 ->
                    try
                        let targetObj =
                            if isNull mc.Object then null
                            else match tryEvaluate mc.Object with Some o -> o | None -> null
                        Some(mc.Method.Invoke(targetObj, null))
                    with _ ->
                        None
                | :? NewArrayExpression as na when na.NodeType = ExpressionType.NewArrayInit ->
                    try Some(evaluateSubtree na) with _ -> None
                | :? NewExpression | :? ListInitExpression ->
                    try Some(evaluateSubtree expr) with _ -> None
                | _ -> None

    /// Recursively checks if an expression tree references closure variables, external fields/properties,
    /// or method calls (i.e. dynamic parameters rather than pure inlined literal constants).
    let rec private containsDynamicReference (expr: Expression) : bool =
        match expr with
        | null -> false
        | :? ConstantExpression as ce ->
            if isNull ce.Value then
                false
            else
                isCompilerGenerated (ce.Value.GetType())
        | :? MemberExpression -> true
        | :? MethodCallExpression -> true
        | :? NewExpression as ne -> ne.Arguments |> Seq.exists containsDynamicReference
        | :? MemberInitExpression as mie ->
            containsDynamicReference mie.NewExpression
            || mie.Bindings
               |> Seq.exists (function
                   | :? MemberAssignment as ma -> containsDynamicReference ma.Expression
                   | _ -> false)
        | :? UnaryExpression as ue -> containsDynamicReference ue.Operand
        | :? BinaryExpression as be -> containsDynamicReference be.Left || containsDynamicReference be.Right
        | :? ConditionalExpression as ce ->
            containsDynamicReference ce.Test
            || containsDynamicReference ce.IfTrue
            || containsDynamicReference ce.IfFalse
        | _ -> false

    /// Phase 1: Traverses the AST to nominate all subtrees independent of query parameters.
    /// A node in several places (an Expression instance an expression builder reuses) is looked at once.
    type private Nominator(canBeEvaluated: Expression -> bool) =
        inherit ExpressionVisitor()
        let candidates = HashSet<Expression>()
        // For each node met: whether it cannot be evaluated for a reason of its own (a query source), and the parameters
        // it reads that no lambda inside it declares. A lambda's own parameters do not keep the call it is given to from
        // being evaluated (`new[] { "a", "b" }.Count(w => w == null)` reads no row); a row's do.
        let verdicts = Dictionary<Expression, struct (bool * ParameterExpression list)>(HashIdentity.Reference)
        let mutable cannotBeEvaluated = false
        let mutable free: ParameterExpression list = []
        let union (a: ParameterExpression list) (b: ParameterExpression list) = a @ (b |> List.filter (fun p -> not (List.exists (fun q -> obj.ReferenceEquals(p, q)) a)))

        member _.Nominate(expr: Expression) : HashSet<Expression> =
            candidates.Clear()
            verdicts.Clear()
            cannotBeEvaluated <- false
            free <- []
            ignore (base.Visit expr)
            candidates

        override this.Visit(node: Expression) =
            if isNull node then
                null
            else
                match verdicts.TryGetValue node with
                | true, struct (cannot, reads) ->
                    cannotBeEvaluated <- cannotBeEvaluated || cannot
                    free <- union free reads
                | _ ->
                    let saveCannotBeEvaluated, saveFree = cannotBeEvaluated, free
                    cannotBeEvaluated <- false
                    free <- []
                    ignore (base.Visit node)

                    match node with
                    | :? ParameterExpression as p -> free <- union free [ p ]
                    | :? LambdaExpression as l -> free <- free |> List.filter (fun p -> not (Seq.exists (fun q -> obj.ReferenceEquals(p, q)) l.Parameters))
                    | _ -> ()

                    // A lambda (quoted for a query operator or not) is no value of its own, nor does it keep the call it is
                    // given to from being one.
                    if not cannotBeEvaluated && List.isEmpty free && node.NodeType <> ExpressionType.Lambda && node.NodeType <> ExpressionType.Quote then
                        if canBeEvaluated node then
                            candidates.Add node |> ignore
                        else
                            cannotBeEvaluated <- true

                    verdicts.[node] <- struct (cannotBeEvaluated, free)
                    cannotBeEvaluated <- cannotBeEvaluated || saveCannotBeEvaluated
                    free <- union free saveFree
                node

        /// Overrides MemberInit visiting: prevents the underlying NewExpression node from being
        /// nominated as an independent candidate when the parent MemberInit depends on query parameters.
        override this.VisitMemberInit(node: MemberInitExpression) =
            // 1. Visit arguments of NewExpression directly so nested closures inside constructor arguments
            // are nominated, without nominating the NewExpression container itself.
            for arg in node.NewExpression.Arguments do
                ignore (this.Visit arg)

            // 2. Visit member bindings
            for binding in node.Bindings do
                match binding with
                | :? MemberAssignment as ma -> ignore (this.Visit ma.Expression)
                | :? MemberMemberBinding as mmb ->
                    for b in mmb.Bindings do
                        match b with
                        | :? MemberAssignment as a -> ignore (this.Visit a.Expression)
                        | _ -> ()
                | :? MemberListBinding as mlb ->
                    for init in mlb.Initializers do
                        for arg in init.Arguments do
                            ignore (this.Visit arg)
                | _ -> ()

            node :> Expression

        /// The same for a list initializer (`new List<int> { x.A, 1 }`): its constructor without arguments reads no row
        /// but stays the NewExpression the initializer needs; its items are nominated.
        override this.VisitListInit(node: ListInitExpression) =
            for arg in node.NewExpression.Arguments do
                ignore (this.Visit arg)
            for init in node.Initializers do
                for arg in init.Arguments do
                    ignore (this.Visit arg)
            node :> Expression

    /// A rewriting whose result for a node depends on the node alone: a node in several places (an Expression instance an
    /// expression builder reuses) is rewritten once, into one node, not into a copy per path to it. Subclasses override
    /// VisitOnce, not Visit.
    [<AbstractClass>]
    type private OnceVisitor() =
        inherit ExpressionVisitor()
        let rewritten = Dictionary<Expression, Expression>(HashIdentity.Reference)

        /// The rewriting of a node met for the first time.
        abstract VisitOnce: Expression -> Expression
        default this.VisitOnce(node: Expression) = base.Visit node

        override this.Visit(node: Expression) =
            if isNull node then
                null
            else
                match rewritten.TryGetValue node with
                | true, result -> result
                | _ ->
                    let result = this.VisitOnce node
                    rewritten.[node] <- result
                    result

    /// A rewriting that puts constants in: a condition that becomes one leaves only what .NET would evaluate, the branch
    /// taken (`?:`) or the operand that decides (`&&`, `||`). The other part may have no value (a member of a null,
    /// another case's field of a union), which no engine could translate.
    [<AbstractClass>]
    type private ConditionFolder() =
        inherit OnceVisitor()

        let (|Known|_|) (e: Expression) =
            match e with
            | :? ConstantExpression as c ->
                match c.Value with
                | :? bool as value when c.Type = typeof<bool> -> Some value
                | _ -> None
            | _ -> None

        override this.VisitConditional(node: ConditionalExpression) =
            match this.Visit node.Test with
            | Known true when node.IfTrue.Type = node.Type -> this.Visit node.IfTrue
            | Known false when node.IfFalse.Type = node.Type -> this.Visit node.IfFalse
            | test -> node.Update(test, this.Visit node.IfTrue, this.Visit node.IfFalse) :> Expression

        override this.VisitBinary(node: BinaryExpression) =
            match node.NodeType with
            | (ExpressionType.AndAlso | ExpressionType.OrElse) as op when node.Type = typeof<bool> && isNull node.Method ->
                match this.Visit node.Left with
                | Known value as left -> if value = (op = ExpressionType.AndAlso) then this.Visit node.Right else left
                | left -> node.Update(left, node.Conversion, this.Visit node.Right) :> Expression
            | _ -> base.VisitBinary node

    /// Phase 2: Rewrites maximal nominated subtrees into constant literals (for legacy eval).
    type private SubtreeReplacer(candidates: HashSet<Expression>) =
        inherit ConditionFolder()

        override this.VisitOnce(node: Expression) =
            if candidates.Contains node then
                try
                    let value = evaluateSubtree node
                    Expression.Constant(value, node.Type) :> Expression
                with _ ->
                    // Fall back to original AST if evaluation throws (e.g. null dereference)
                    base.VisitOnce node
            else
                base.VisitOnce node

    /// Phase 2 (Parameterized): Rewrites dynamic nominated subtrees into ParameterExpressions,
    /// and static constant subtrees into ConstantExpressions.
    type private ParameterExtractingReplacer(candidates: HashSet<Expression>) =
        inherit OnceVisitor()
        let parameters = Dictionary<string, ExtractedParameter>()
        let mutable counter = 0

        member _.Parameters = parameters

        override this.VisitOnce(node: Expression) =
            if candidates.Contains node then
                try
                    let value = evaluateSubtree node

                    if containsDynamicReference node then
                        let paramName = $"@p{counter}"
                        counter <- counter + 1

                        parameters.[paramName] <-
                            {
                                Name = paramName
                                Type = node.Type
                                Value = value
                            }

                        Expression.Parameter(node.Type, paramName) :> Expression
                    else
                        Expression.Constant(value, node.Type) :> Expression
                with _ ->
                    base.VisitOnce node
            else
                base.VisitOnce node

    let private defaultCanBeEvaluated (node: Expression) : bool =
        node.NodeType <> ExpressionType.Parameter
        && node.NodeType <> ExpressionType.Lambda
        && not (typeof<IQueryable>.IsAssignableFrom node.Type)
        // A window or a function over one, which reads other rows whatever its arguments are (`Window.RowNumber()`), and is never called.
        && not (match node with
                | :? MethodCallExpression as call -> isOfWindows call.Method.DeclaringType
                | _ -> false)

    /// Evaluates all closure variables and local computations within the expression tree,
    /// replacing them with ConstantExpression literals.
    let eval (expr: Expression) : Expression =
        if isNull expr then
            null
        else
            let nominator = Nominator defaultCanBeEvaluated
            let candidates = nominator.Nominate expr
            let replacer = SubtreeReplacer candidates
            replacer.Visit expr

    /// Extracts all dynamic closure variables and local computations as parameterized placeholders (@p0, @p1, ...),
    /// leaving pure static constants intact, and returning both the normalized AST and parameter mapping.
    let extract (expr: Expression) : ExtractionResult =
        if isNull expr then
            {
                NormalizedExpression = null
                Parameters = Dictionary<string, ExtractedParameter>()
            }
        else
            let nominator = Nominator defaultCanBeEvaluated
            let candidates = nominator.Nominate expr
            let replacer = ParameterExtractingReplacer candidates
            let normalized = replacer.Visit expr

            {
                NormalizedExpression = normalized
                Parameters = replacer.Parameters
            }

    /// Substitutes extracted query parameters using an ExtractedParameter dictionary. Conditions are folded here (also
    /// without parameters: a condition may be a constant already), not in the normalized expression, which is the cache's
    /// key for every value of them.
    let substituteExtracted
        (expr: Expression)
        (paramMap: IReadOnlyDictionary<string, ExtractedParameter>)
        : Expression =
        if isNull expr || isNull paramMap then
            expr
        else
            let visitor =
                { new ConditionFolder() with
                    override _.VisitParameter(p: ParameterExpression) =
                        match paramMap.TryGetValue p.Name with
                        | true, param -> Expression.Constant(param.Value, param.Type) :> Expression
                        | false, _ -> p :> Expression
                }

            visitor.Visit expr

    /// Whether an expression reads no parameter (of its own lambdas' or around it): its value is the same for every row.
    let internal isClosed (expr: Expression) : bool =
        let mutable reads = false
        let finder =
            { new ExpressionVisitor() with
                override _.VisitParameter(p: ParameterExpression) =
                    reads <- true
                    p :> Expression }
        finder.Visit expr |> ignore
        not reads

    /// Whether an expression reads no parameters but `bound` and those of its own lambdas and blocks: it can be compiled over `bound`.
    let internal readsNothingBut (bound: ParameterExpression list) (expr: Expression) : bool =
        let known = System.Collections.Generic.HashSet<ParameterExpression>(bound)
        let mutable reads = false
        let finder =
            { new ExpressionVisitor() with
                override _.VisitLambda(l: Expression<'T>) =
                    known.UnionWith l.Parameters
                    base.VisitLambda l
                override _.VisitBlock(b: BlockExpression) =
                    known.UnionWith b.Variables
                    base.VisitBlock b
                override _.VisitParameter(p: ParameterExpression) =
                    if not (known.Contains p) then reads <- true
                    p :> Expression }
        finder.Visit expr |> ignore
        not reads

    /// Every part of an expression that reads no row (`0.125m * 1.5m`, `Enum.Parse<Level>("Mid")`) evaluated by .NET into a
    /// constant, as a query's own parts are before they reach the engine; a part that throws is left as it is. For a lone
    /// expression outside a query (a key selector, a merge condition), which no plan of the query folds.
    let foldClosed (expr: Expression) : Expression =
        if isNull expr then
            null
        else
            let folder =
                { new ExpressionVisitor() with
                    override this.Visit(node: Expression) =
                        if isNull node then
                            node
                        elif node.NodeType <> ExpressionType.Constant && node.NodeType <> ExpressionType.Lambda
                             && node.NodeType <> ExpressionType.Quote && not (typeof<IQueryable>.IsAssignableFrom node.Type)
                             && node.Type <> typeof<Void> && isClosed node then
                            try Expression.Constant(evaluateSubtree node, node.Type) :> Expression
                            with _ -> base.Visit node
                        else
                            base.Visit node
                    // A list initializer keeps its constructor (`new List<int>()` reads no row but must stay a
                    // NewExpression); its items fold.
                    override this.VisitListInit(node: ListInitExpression) =
                        node.Update(node.NewExpression, [ for i in node.Initializers -> i.Update [ for a in i.Arguments -> this.Visit a ] ]) :> Expression }
            folder.Visit expr

/// The argument of `Take(range)`.
[<AutoOpen>]
module internal RangeValue =

    /// A constant or captured range.
    let (|RangeValue|_|) (e: Expression) : Range option =
        if e.Type <> typeof<Range> then
            None
        else
            match PartialEvaluator.tryEvaluate e with
            | Some(:? Range as range) -> Some range
            | _ -> None

    /// The rows to skip and how many to take then (None: all), for a range that counts from the start alone.
    let tryFromStart (range: Range) : (int * int option) option =
        match range.Start.IsFromEnd, range.End.IsFromEnd with
        | false, false -> Some(range.Start.Value, Some(max 0 (range.End.Value - range.Start.Value)))
        | false, true when range.End.Value = 0 -> Some(range.Start.Value, None)
        | _ -> None
