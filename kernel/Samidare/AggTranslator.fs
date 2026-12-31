namespace Kaminari.Samidare

open System
open System.Reflection
open System.Linq.Expressions
open Kaminari.Samidare
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Data.Udf
open Kaminari.Sazanami.Marshalling
open Kaminari.Samidare.Config

module AggTranslator =
    open ExprTranslator

    // =========================================================================
    // 1. Data Type & Casting Helpers
    // =========================================================================

    let private castCountExpr (isLong: bool) (expr: ScalarExpr) : ScalarExpr =
        let t = if isLong then typeof<int64> else typeof<int>
        tryTranslateCast t expr |> Option.defaultValue expr

    // =========================================================================
    // 2. Group Context Resolution
    // =========================================================================

    /// Resolves the appropriate TranslationContext for inner group lambdas based on parameter type
    let private getParamContext
        (scalarColOpt: string option)
        (rowShape: RowShape)
        (p: ParameterExpression)
        : TranslationContext =
        if ClrTypeHelper.IsScalarType p.Type then
            match scalarColOpt with
            | Some col when not (String.IsNullOrEmpty col) -> TranslationContext.Scalar(p.Name, col)
            | _ -> TranslationContext.Entity p.Name
        elif not rowShape.IsEmpty then
            TranslationContext.ScopedEntity([ p.Name ], rowShape, [])
        else
            TranslationContext.Entity p.Name

    /// Translates a single-parameter lambda expression over the group element.
    let private resolveLambda
        (scalarColOpt: string option)
        (rowShape: RowShape)
        (lambda: LambdaExpression)
        : ScalarExpr option =
        if lambda.Parameters.Count <> 1 then
            None
        else
            let p = lambda.Parameters.[0]
            let ctx = getParamContext scalarColOpt rowShape p

            match tryResolveColumnNameWithContext ctx lambda.Body with
            | Some cName -> Some(ScalarExpr.Column cName)
            | None -> tryTranslateToScalar ctx lambda.Body

    // =========================================================================
    // 3. Composable Sequence Pipeline over Group Source
    // =========================================================================

    type private GroupSeq =
        | Root
        | Select of source: GroupSeq * selector: LambdaExpression
        | Where of source: GroupSeq * predicate: LambdaExpression
        | Distinct of source: GroupSeq
        | DistinctBy of source: GroupSeq * keySelector: LambdaExpression
        | OrderBy of source: GroupSeq * keySelector: LambdaExpression * isDescending: bool
        | ThenBy of source: GroupSeq * keySelector: LambdaExpression * isDescending: bool
        | OrderBySelf of source: GroupSeq * isDescending: bool * elementType: Type
        | Take of source: GroupSeq * countExpr: Expression
        | Skip of source: GroupSeq * countExpr: Expression
        | TakeLast of source: GroupSeq * countExpr: Expression
        | Reversed of source: GroupSeq
        /// The elements of a collection each element holds, in order: `g.SelectMany(x => x.Tags)`.
        | SelectMany of source: GroupSeq * collectionSelector: LambdaExpression

    /// Whether a method lists a sequence: LINQ's, or F#'s List.ofSeq, Array.ofSeq, Seq.toList, ...
    let private isListing (m: MethodInfo) =
        m.Name = "ToList" || m.Name = "ToArray" || ((m.Name = "OfSeq" || m.Name = "OfArray" || m.Name = "OfList") && (m.DeclaringType.Name = "ListModule" || m.DeclaringType.Name = "ArrayModule"))

    let private isNotSeqModule (m: MethodInfo) = m.DeclaringType.Name <> "SeqModule"

    /// Active pattern extracting intermediate transformation chains on the group source `g`.
    let rec private (|GroupSeqChain|_|) (groupParamName: string) (expr: Expression) : GroupSeq option =
        match unwrap expr with
        | null -> None
        | :? ParameterExpression as p when p.Name = groupParamName -> Some Root
        | MethodCall(m, _, _) when OperatorAndUdfTranslator.isUsersMethod m -> None
        | MethodCall(m, null, [ GroupSeqChain groupParamName s; ElementLambda selector ]) when m.Name = "Select" ->
            Some(Select(s, selector))
        | MethodCall(m, null, [ GroupSeqChain groupParamName s; ElementLambda predicate ]) when m.Name = "Where" ->
            Some(Where(s, predicate))
        | MethodCall(m, null, GroupSeqChain groupParamName s :: CleanLambda keySelector :: _) when m.Name = "OrderBy" ->
            Some(OrderBy(s, keySelector, false))
        | MethodCall(m, null, GroupSeqChain groupParamName s :: CleanLambda keySelector :: _) when m.Name = "OrderByDescending" ->
            Some(OrderBy(s, keySelector, true))
        | MethodCall(m, null, GroupSeqChain groupParamName s :: CleanLambda keySelector :: _) when m.Name = "ThenBy" ->
            Some(ThenBy(s, keySelector, false))
        | MethodCall(m, null, GroupSeqChain groupParamName s :: CleanLambda keySelector :: _) when m.Name = "ThenByDescending" ->
            Some(ThenBy(s, keySelector, true))
        | MethodCall(m, null, [ GroupSeqChain groupParamName s ]) when m.Name = "Order" ->
            Some(OrderBySelf(s, false, m.GetGenericArguments().[0]))
        | MethodCall(m, null, [ GroupSeqChain groupParamName s ]) when m.Name = "OrderDescending" ->
            Some(OrderBySelf(s, true, m.GetGenericArguments().[0]))
        | MethodCall(m, null, [ GroupSeqChain groupParamName s; RangeValue range ]) when m.Name = "Take" ->
            match RangeValue.tryFromStart range with
            | Some(first, count) ->
                let fromFirst = Skip(s, Expression.Constant first)
                Some(match count with Some count -> Take(fromFirst, Expression.Constant count) | None -> fromFirst)
            | None -> None
        | MethodCall(m, null, [ GroupSeqChain groupParamName s; countExpr ]) when m.Name = "Take" && countExpr.Type = typeof<int> ->
            Some(Take(s, countExpr))
        | MethodCall(m, null, [ GroupSeqChain groupParamName s; countExpr ]) when m.Name = "Skip" ->
            Some(Skip(s, countExpr))
        | MethodCall(m, null, [ GroupSeqChain groupParamName s; countExpr ]) when m.Name = "TakeLast" -> Some(TakeLast(s, countExpr))
        | MethodCall(m, null, [ GroupSeqChain groupParamName s; countExpr ]) when m.Name = "SkipLast" -> Some(Reversed(Skip(Reversed s, countExpr)))
        | MethodCall(m, null, [ GroupSeqChain groupParamName s ]) when m.Name = "Reverse" && isNotSeqModule m -> Some(Reversed s)
        // Not F#'s Seq.distinct, which is rewritten to LINQ's where the two agree (FSharpAst.tryAsLinqMethod).
        | MethodCall(m, null, [ GroupSeqChain groupParamName s ]) when m.Name = "Distinct" && isNotSeqModule m ->
            Some(Distinct s)
        | MethodCall(m, null, [ GroupSeqChain groupParamName s; CleanLambda keySelector ]) when m.Name = "DistinctBy" ->
            Some(DistinctBy(s, keySelector))
        | MethodCall(m, null, [ GroupSeqChain groupParamName s ]) when m.Name = "AsEnumerable" -> Some s
        // A collection of single values each element holds (not a string's characters; a byte[]'s bytes). One that does
        // not translate to a list is computed of the elements, as before.
        | MethodCall(m, null, [ GroupSeqChain groupParamName s; ElementLambda selector ]) when
            m.Name = "SelectMany" && m.DeclaringType = typeof<System.Linq.Enumerable>
            && (let element = ClrTypeHelper.TryGetEnumerableElementType selector.Body.Type
                selector.Body.Type <> typeof<string>
                && not (isNull element) && ClrTypeHelper.IsScalarType element)
            ->
            Some(SelectMany(s, selector))
        | MethodCall(m, null, [ GroupSeqChain groupParamName s ]) when isListing m -> Some s
        | _ -> None

    /// Whether a sequence holds an element at least for every element of the group: a group has one at least, so it is never empty.
    let rec private keepsAnElement (s: GroupSeq) : bool =
        match s with
        | Root -> true
        | Select(s, _) | Distinct s | DistinctBy(s, _) | OrderBy(s, _, _) | ThenBy(s, _, _) | OrderBySelf(s, _, _) | Reversed s -> keepsAnElement s
        | Where _ | Take _ | Skip _ | TakeLast _ | SelectMany _ -> false

    /// The orderings of one LINQ sort key of CLR type `keyType`: nulls first ascending and last descending, NaN before the
    /// numbers (NaNSemantics.sortOrders).
    let private linqSortOrders (keyType: Type) (keyExpr: ScalarExpr) (isDesc: bool) =
        NaNSemantics.sortOrders keyType { SortOrder.Expr = keyExpr; Descending = isDesc; NullsLast = isDesc }

    /// A step over the rows of a group. Its expressions are over the source's rows, as they are before any step.
    type private RowStep =
        | Keep of predicate: ScalarExpr
        /// The keys of an OrderBy and its ThenBys, and those of the orderings before it, which break its ties.
        | Order of keys: SortOrder list * earlier: SortOrder list
        /// `count` rows from `offset`; all of them without a count.
        | Rows of offset: int64 * count: int64 option
        /// The first row of each value of the key.
        | KeepFirst of key: ScalarExpr
        | Backwards

    /// What the translation of a group's elements reads: the column of elements that are one value, the elements as one value
    /// (a struct, or a computed value), and the shape of their rows.
    type private GroupElements =
        {
            Scalar: string option
            Whole: ScalarExpr option
            RowShape: RowShape
            /// The group's parameter, and the value over the whole group of an expression over it (`g.Average(x => x.V)`).
            Group: string
            OfGroup: Expression -> ScalarExpr option
            /// Whether the elements are the group's rows, not the elements of collections the rows hold.
            AreRows: bool
        }

    type private ResolvedGroupSeq =
        {
            /// What the selections so far make of an element of the group; None for the element itself.
            Selection: LambdaExpression option
            /// The steps, the last one first.
            Steps: RowStep list
            /// The elements the selections and steps are over.
            Elements: GroupElements
        }

    [<Literal>]
    let private ElementColumn = "<>element"

    /// `lambda` with the values over the whole group it reads (`x => x.V > g.Average(z => z.V)`, not of the element) as
    /// columns named apart, and these values: within the aggregation of a group, a value of the group is one for each row.
    let private withGroupValues (elements: GroupElements) (lambda: LambdaExpression) : LambdaExpression * (string * ScalarExpr) list =
        let values = Collections.Generic.List<string * ScalarExpr>()
        let isOfGroup (e: Expression) =
            ClrTypeHelper.IsScalarType e.Type
            && OperatorAndUdfTranslator.exprDependsOnParam elements.Group e
            && not (OperatorAndUdfTranslator.exprDependsOnParam lambda.Parameters.[0].Name e)
            && (match e with MemberAccess(target, m) -> not (m.Name = "Key" && (match unwrap target with :? ParameterExpression as p -> p.Name = elements.Group | _ -> false)) | _ -> true)
        let body =
            { new ExpressionVisitor() with
                override this.Visit node =
                    match node with
                    | :? MethodCallExpression when isOfGroup node ->
                        match elements.OfGroup node with
                        | Some value ->
                            let name = $"<>group_value_{values.Count}"
                            values.Add((name, value))
                            Expression.Parameter(node.Type, "__key_col_" + name) :> Expression
                        | None -> base.Visit node
                    | _ -> base.Visit node }.Visit lambda.Body
        Expression.Lambda(body, lambda.Parameters), List.ofSeq values

    /// A lambda over the group's own elements.
    let private translateOverElement (elements: GroupElements) (asColumn: bool) (lambda: LambdaExpression) : ScalarExpr option =
        let lambda, groupValues = withGroupValues elements lambda
        let translate (scalar: string option) =
            if asColumn then
                resolveLambda scalar elements.RowShape lambda
            else
                tryTranslateToScalar (getParamContext scalar elements.RowShape lambda.Parameters.[0]) lambda.Body
        let ofGroup = ScalarExprOps.substitute (fun c -> groupValues |> List.tryPick (fun (name, value) -> if name = c then Some value else None))
        match elements.Scalar, elements.Whole with
        | None, Some value when ClrTypeHelper.IsScalarType lambda.Parameters.[0].Type ->
            // The element is computed (`GroupBy(x => x.Key, x => x.V * 2)`).
            translate (Some ElementColumn) |> Option.map (ScalarExprOps.substitute (fun c -> if c = ElementColumn then Some value else None) >> ofGroup)
        | scalar, _ -> translate (scalar |> Option.filter (String.IsNullOrEmpty >> not)) |> Option.map ofGroup

    /// The whole of the group's own element.
    let private wholeElement (elements: GroupElements) : ScalarExpr option =
        match elements.Scalar with
        | Some column when not (String.IsNullOrEmpty column) -> Some(ScalarExpr.Column column)
        | _ -> elements.Whole

    /// A lambda over what the selections made of the element, over the element itself.
    let private overElement (resolved: ResolvedGroupSeq) (lambda: LambdaExpression) : LambdaExpression =
        match resolved.Selection with
        | None -> lambda
        | Some selection -> Expression.Lambda(inlineRows [ selection.Body ] lambda, selection.Parameters)

    /// The value of a lambda over the elements of a resolved sequence, before its steps.
    let rec private valueOf (elements: GroupElements) (selection: LambdaExpression) : ScalarExpr option =
        let body = unwrap selection.Body
        if obj.ReferenceEquals(body, selection.Parameters.[0]) then
            wholeElement elements
        else
            match tryExtractMemberBindings body with
            | Some((_ :: _) as members) ->
                let fields =
                    members
                    |> List.map (fun (name, value) ->
                        valueOf elements (Expression.Lambda(value, selection.Parameters)) |> Option.map (fun s -> ScalarExpr.Alias(s, name)))
                if fields |> List.forall Option.isSome then
                    Some(ScalarExpr.Function(ScalarFunction.AsStruct, fields |> List.map Option.get, LogicalType.Unknown))
                else
                    None
            | _ -> translateOverElement elements true selection

    let private select (resolved: ResolvedGroupSeq) (selector: LambdaExpression) : ResolvedGroupSeq =
        { resolved with Selection = Some(overElement resolved selector) }

    /// The elements of a resolved sequence, before its steps.
    let private targetOf (resolved: ResolvedGroupSeq) : ScalarExpr option =
        match resolved.Selection with
        | None -> wholeElement resolved.Elements
        | Some selection -> valueOf resolved.Elements selection

    let private addStep (step: RowStep) (resolved: ResolvedGroupSeq) : ResolvedGroupSeq =
        // Sorts are stable: a condition after one chooses the same rows before it.
        let rec add step steps =
            match step, steps with
            | Keep q, Keep p :: rest -> Keep(ScalarExpr.Binary(BinaryOp.And, p, q)) :: rest
            | Keep _, (Order _ as order) :: rest -> order :: add step rest
            | Order(keys, _), Order(before, earlier) :: rest -> Order(keys, before @ earlier) :: rest
            | Rows(0L, Some n), Rows(offset, count) :: rest when offset >= 0L -> Rows(offset, Some(match count with Some c -> min c n | None -> n)) :: rest
            | Rows(n, None), Rows(offset, count) :: rest when offset >= 0L -> Rows(offset + n, count |> Option.map (fun c -> max 0L (c - n))) :: rest
            | Backwards, Backwards :: rest -> rest
            | _ -> step :: steps
        { resolved with Steps = add step resolved.Steps }

    /// A value of each row of the group, after the steps: the same rows are left of every value, in the same order.
    let rec private through (steps: RowStep list) (value: ScalarExpr) : ScalarExpr =
        match steps with
        | [] -> value
        | step :: before ->
            let after = through before
            let keep (predicate: ScalarExpr) = ScalarExpr.Function(ScalarFunction.Filter, [ after value; predicate ], LogicalType.Unknown)
            match step with
            | Keep predicate -> keep (after predicate)
            | KeepFirst key -> keep (ScalarExpr.Function(ScalarFunction.IsFirstDistinct, [ after key ], LogicalTypes.Boolean))
            | Backwards -> ScalarExpr.Function(ScalarFunction.ReverseRows, [ after value ], LogicalType.Unknown)
            | Order(keys, earlier) -> ScalarExpr.SortBy(after value, keys @ earlier |> List.map (fun key -> { key with Expr = after key.Expr }))
            | Rows(offset, count) -> ScalarExpr.Slice(after value, offset, (match count with Some n -> uint32 (min n (int64 UInt32.MaxValue)) | None -> UInt32.MaxValue))

    /// The sequence's steps in the order LINQ runs them.
    let rec private evalGroupSeq (elements: GroupElements) (seq: GroupSeq) : ResolvedGroupSeq option =
        let eval = evalGroupSeq elements
        let count (expr: Expression) = PartialEvaluator.tryEvaluate expr |> Option.map (fun c -> max 0L (Convert.ToInt64 c))
        let ordered (source: GroupSeq) (keySelector: LambdaExpression) (isDesc: bool) add =
            eval source
            |> Option.bind (fun prev ->
                valueOf prev.Elements (overElement prev keySelector)
                |> Option.map (fun key -> add prev (linqSortOrders keySelector.Body.Type key isDesc)))
        let orderBy prev keys = addStep (Order(keys, [])) prev
        match seq with
        | Root -> Some { Selection = None; Steps = []; Elements = elements }
        | Select(source, selector) -> eval source |> Option.map (fun prev -> select prev selector)
        | Where(source, predicate) ->
            eval source
            |> Option.bind (fun prev -> translateOverElement prev.Elements false (overElement prev predicate) |> Option.map (fun p -> addStep (Keep p) prev))
        | Distinct source -> eval source |> Option.bind (fun prev -> targetOf prev |> Option.map (fun value -> addStep (KeepFirst value) prev))
        | DistinctBy(source, keySelector) ->
            eval source |> Option.bind (fun prev -> valueOf prev.Elements (overElement prev keySelector) |> Option.map (fun key -> addStep (KeepFirst key) prev))
        | OrderBy(source, keySelector, isDesc) -> ordered source keySelector isDesc orderBy
        | ThenBy(source, keySelector, isDesc) ->
            ordered source keySelector isDesc (fun prev keys ->
                match prev.Steps with
                | Order(run, earlier) :: rest -> { prev with Steps = Order(run @ keys, earlier) :: rest }
                | _ -> orderBy prev keys)
        | OrderBySelf(source, isDesc, elementType) ->
            eval source |> Option.bind (fun prev -> targetOf prev |> Option.map (fun value -> orderBy prev (linqSortOrders elementType value isDesc)))
        | Take(source, countExpr) -> Option.map2 (fun prev n -> addStep (Rows(0L, Some n)) prev) (eval source) (count countExpr)
        | Skip(source, countExpr) -> Option.map2 (fun prev n -> addStep (Rows(n, None)) prev) (eval source) (count countExpr)
        | TakeLast(source, countExpr) -> Option.map2 (fun prev n -> addStep (Rows(-n, Some n)) prev) (eval source) (count countExpr)
        | Reversed source -> eval source |> Option.map (addStep Backwards)
        // The elements of the collections, each row's after the other's, are the elements of what follows.
        | SelectMany(source, collectionSelector) ->
            eval source
            |> Option.bind (fun prev ->
                let collections = select prev collectionSelector
                targetOf collections
                |> Option.map (fun lists ->
                    let lists = ListTranslator.asElements collectionSelector.Body.Type lists
                    // Typed where every element is a number of a .NET type that cannot be null (int, double, ..): a backend
                    // may then reduce each row's list first, which an engine does fast only over lists without nulls.
                    let elementType =
                        match ClrTypeHelper.TryGetEnumerableElementType collectionSelector.Body.Type with
                        | t when t = typeof<sbyte> -> LogicalTypes.Int8
                        | t when t = typeof<byte> -> LogicalTypes.UInt8
                        | t when t = typeof<int16> -> LogicalTypes.Int16
                        | t when t = typeof<uint16> -> LogicalTypes.UInt16
                        | t when t = typeof<int> -> LogicalTypes.Int32
                        | t when t = typeof<uint32> -> LogicalTypes.UInt32
                        | t when t = typeof<int64> -> LogicalTypes.Int64
                        | t when t = typeof<uint64> -> LogicalTypes.UInt64
                        | t when t = typeof<float32> -> LogicalTypes.Float32
                        | t when t = typeof<float> -> LogicalTypes.Float64
                        | _ -> LogicalType.Unknown
                    let flat = ScalarExpr.Function(ScalarFunction.ListElements, [ through collections.Steps lists ], elementType)
                    { Selection = None; Steps = []; Elements = { prev.Elements with Scalar = None; Whole = Some flat; AreRows = false } }))

    /// The elements of a resolved sequence, after its steps.
    let private elementsOf (resolved: ResolvedGroupSeq) : ScalarExpr option = targetOf resolved |> Option.map (through resolved.Steps)

    /// The elements of a resolved sequence for a reduction: in their order where it reads one (First, Last). Else the values
    /// left by a last Distinct are the engine's unique ones, in any order, which is several times faster.
    let private reducedElements (resolved: ResolvedGroupSeq) (m: MethodInfo) : ScalarExpr option =
        match targetOf resolved, resolved.Steps with
        | Some value, KeepFirst key :: before when key = value && not (m.Name.StartsWith "First" || m.Name.StartsWith "Last") ->
            Some(ScalarExpr.Function(ScalarFunction.Unique, [ through before value ], LogicalType.Unknown))
        | _ -> elementsOf resolved

    /// The member of each element of a resolved sequence, after its steps, or None where it does not translate.
    let private membersOf (resolved: ResolvedGroupSeq) (element: Type) (memberInfo: MemberInfo) : ScalarExpr option =
        let e = Expression.Parameter(element, "element")
        valueOf resolved.Elements (overElement resolved (Expression.Lambda(Expression.MakeMemberAccess(e, memberInfo), e))) |> Option.map (through resolved.Steps)

    /// How many rows the steps leave. None when they need a value of the element that does not translate.
    let private countRows (resolved: ResolvedGroupSeq) : ScalarExpr option =
        // The order of the rows decides nothing where all are counted.
        let isOrderRead = resolved.Steps |> List.exists (function Rows _ -> true | _ -> false)
        let steps = if isOrderRead then resolved.Steps else resolved.Steps |> List.filter (function Order _ | Backwards -> false | _ -> true)
        let isSet (value: ScalarExpr) = ScalarExpr.Unary(UnaryOp.IsNotNull, value)
        match steps with
        | [] when resolved.Elements.AreRows -> Some(ScalarExpr.Aggregation(AggKind.Len, None, false))
        // Counting the non-null values of an expression is the engine's own count.
        | [ Keep(ScalarExpr.Unary(UnaryOp.IsNotNull, counted)) ] -> Some(ScalarExpr.Aggregation(AggKind.Count, Some counted, false))
        | [ Keep predicate ] -> Some(ScalarExpr.Aggregation(AggKind.Sum, Some(castCountExpr true predicate), false))
        | KeepFirst key :: before -> Some(ScalarExpr.Function(ScalarFunction.NUnique, [ through before key ], LogicalTypes.UInt32))
        // Whether the element is null: a value that is not, in every row.
        | Keep predicate :: _ -> Some(ScalarExpr.Aggregation(AggKind.Count, Some(through steps (isSet predicate)), false))
        | _ -> targetOf resolved |> Option.map (fun value -> ScalarExpr.Aggregation(AggKind.Count, Some(through steps (isSet value)), false))

    let private isExtremumBy (m: MethodInfo) (key: LambdaExpression) = (m.Name = "MinBy" || m.Name = "MaxBy") && key.Parameters.Count = 1

    /// MinBy / MaxBy of `values`, those of a resolved sequence after its steps.
    let private extremumBy (resolved: ResolvedGroupSeq) (m: MethodInfo) (key: LambdaExpression) (values: ScalarExpr) : ScalarExpr option =
        valueOf resolved.Elements (overElement resolved key)
        |> Option.map (fun by ->
            // An enum key compares by its underlying values; NaN is the least of numbers, and Guids have an order of their own.
            let by =
                match ScalarExprOps.tryEnumMapping key.Body.Type with
                | Some mapping -> ScalarExpr.EnumConvert(EnumConversion.Ordered, by, mapping)
                | None -> (NaNSemantics.sortOrders key.Body.Type { Expr = by; Descending = false; NullsLast = false }).Head.Expr
            let by = through resolved.Steps by
            let extremum = ScalarExpr.Function((if m.Name = "MinBy" then ScalarFunction.MinBy else ScalarFunction.MaxBy), [ values; by ], LogicalType.Unknown)
            if ClrTypeHelper.AcceptsNull key.Body.Type then
                // Null keys are passed over, unless there are no others: the first element then.
                let keys = ScalarExpr.Aggregation(AggKind.Count, Some by, false)
                ScalarExpr.Conditional(
                    ScalarExpr.Binary(BinaryOp.Eq, keys, ScalarExpr.Literal(LiteralValue.Int32 0)),
                    ScalarExpr.Aggregation(AggKind.First, Some values, false),
                    extremum)
            else
                extremum)

    let private tryExtractSep (sepExpr: Expression) : string option =
        match PartialEvaluator.tryEvaluate sepExpr with
        | Some(:? string as sep) -> Some sep
        | Some(:? char as sep) -> Some(string sep)
        | _ -> None

    let private translateQuantileCall (targetS: ScalarExpr) (qExpr: Expression) (methodExprOpt: Expression option) : ScalarExpr option =
        let qOpt =
            match PartialEvaluator.tryEvaluate qExpr with
            | Some(:? IConvertible as qVal) ->
                try
                    Some(Convert.ToDouble qVal)
                with
                | :? FormatException
                | :? InvalidCastException
                | :? OverflowException -> None
            | _ -> None

        // An explicit method that cannot be evaluated is untranslatable, never replaced by the default.
        let methodOpt =
            match methodExprOpt with
            | None -> Some QuantileMethod.Nearest
            | Some methodExpr -> PartialEvaluator.tryEvaluate methodExpr |> Option.map quantileMethodOf

        match qOpt, methodOpt with
        | Some q, Some method ->
            Some(
                ScalarExpr.Function(
                    ScalarFunction.Quantile method,
                    [ targetS; ScalarExpr.Literal(LiteralValue.Float64 q) ],
                    LogicalTypes.Float64
                )
            )
        | _ -> None

    // =========================================================================
    // 4. Core Recursive Aggregation Translator
    // =========================================================================

    let private isIntermediateSequenceMethod (m: MethodInfo) =
        if isNull m then false
        elif OperatorAndUdfTranslator.isInternalOrLinqMethod m then true
        elif m.DeclaringType = typeof<System.Linq.Enumerable> then
            match m.Name with
            | "Select" | "Where" | "OrderBy" | "OrderByDescending"
            | "ThenBy" | "ThenByDescending" | "Order" | "OrderDescending"
            | "Take" | "Skip" | "TakeLast" | "SkipLast" | "Reverse" | "Distinct" | "DistinctBy" | "AsEnumerable"
            | "GroupBy" | "GroupJoin" | "Join" -> true
            | _ -> false
        else false

    let private isNativeReductionMethod (name: string) =
        match name with
        | "Sum" | "Mean" | "Average" | "Min" | "Max" | "Median"
        | "First" | "FirstOrDefault" | "Last" | "LastOrDefault"
        | "Std" | "StdDev" | "Var" | "Variance" -> true
        | _ -> false

    let private isScalarLikeResultType (t: Type) =
        ClrTypeHelper.IsScalarType t
        || (t.IsValueType && not (typeof<System.Collections.IEnumerable>.IsAssignableFrom t))

    /// An element taken of a group's sequence: the operator, the sequence, the index of ElementAt, and the member read of it.
    let private (|ElementOf|_|) (groupParamName: string) (expr: Expression) : (MethodInfo * GroupSeq * Expression option * (Type * MemberInfo) option) option =
        let element (e: Expression) =
            match e with
            | MethodCall(m, null, [ GroupSeqChain groupParamName seq ]) ->
                match m.Name with
                | "First" | "FirstOrDefault" | "Last" | "LastOrDefault" | "Single" | "SingleOrDefault" when isNotSeqModule m -> Some(m, seq, None)
                | _ -> None
            | MethodCall(m, null, [ GroupSeqChain groupParamName seq; index ]) when (m.Name = "ElementAt" || m.Name = "ElementAtOrDefault") && index.Type = typeof<int> -> Some(m, seq, Some index)
            | _ -> None
        match expr with
        | MemberAccess(target, memberInfo) when not (isNull target) ->
            element target |> Option.map (fun (m, seq, index) -> m, seq, index, Some(target.Type, memberInfo))
        | _ -> element expr |> Option.map (fun (m, seq, index) -> m, seq, index, None)

    let rec private tryTranslateAggCore
        (groupParamName: string)
        (scalarColOpt: string option)
        (wholeRowStructOpt: ScalarExpr option)
        (rowShape: RowShape)
        (expr: Expression)
        : ScalarExpr option =

        let (StripQuotes cleanExpr) = expr
        let elements =
            { Scalar = scalarColOpt; Whole = wholeRowStructOpt; RowShape = rowShape; Group = groupParamName
              OfGroup = tryTranslateAggCore groupParamName scalarColOpt wholeRowStructOpt rowShape
              AreRows = true }

        match cleanExpr with
        | MethodCall(m, _, _) when OperatorAndUdfTranslator.isUsersMethod m -> tryTranslateGroupUdf groupParamName scalarColOpt wholeRowStructOpt rowShape cleanExpr
        // ---------------------------------------------------------------------
        // string.Join(sep, seq)
        // ---------------------------------------------------------------------
        | MethodCall(m, null, [ sepExpr; GroupSeqChain groupParamName seq ]) when
            m.DeclaringType = typeof<string> && m.Name = "Join"
            ->
            evalGroupSeq elements seq
            |> Option.bind elementsOf
            |> Option.bind (fun colS ->
                tryExtractSep sepExpr
                |> Option.map (fun sep ->
                    let listExpr = ScalarExpr.Function(ScalarFunction.Implode, [ colS; ScalarExpr.Literal(LiteralValue.Bool true) ], LogicalTypes.ListOfUnknown)
                    ScalarExpr.Function(ScalarFunction.ListJoin false, [ listExpr; ScalarExpr.Literal(LiteralValue.String sep) ], LogicalTypes.String)))

        // ---------------------------------------------------------------------
        // Count / LongCount over Sequence Chain (e.g. g.Count(), g.Distinct().Count(), g.Count(predicate))
        // ---------------------------------------------------------------------
        | MethodCall(m, null, args) when m.Name = "Count" || m.Name = "LongCount" ->
            let seqOpt =
                match args with
                | [ GroupSeqChain groupParamName seq ] -> Some seq
                | [ GroupSeqChain groupParamName seq; CleanLambda predicate ] -> Some(Where(seq, predicate))
                | _ -> None

            seqOpt
            |> Option.bind (evalGroupSeq elements)
            |> Option.bind countRows
            |> Option.map (ScalarExprOps.typedCount m.ReturnType)
            |> Option.orElseWith (fun () -> tryTranslateGroupUdf groupParamName scalarColOpt wholeRowStructOpt rowShape cleanExpr)

        // ---------------------------------------------------------------------
        // Any over Sequence Chain: the steps and the predicate leave a row of the group.
        // ---------------------------------------------------------------------
        | MethodCall(m, null, (GroupSeqChain groupParamName source :: rest as args)) when m.Name = "Any" && args.Length <= 2 ->
            let seq =
                match rest with
                | [ CleanLambda predicate ] -> Where(source, predicate)
                | _ -> source
            match evalGroupSeq elements seq |> Option.bind countRows with
            | Some count -> Some(ScalarExpr.Binary(BinaryOp.Gt, count, ScalarExpr.Literal(LiteralValue.Int64 0L)))
            | None -> tryTranslateGroupUdf groupParamName scalarColOpt wholeRowStructOpt rowShape cleanExpr

        // ---------------------------------------------------------------------
        // All over Sequence Chain: the steps leave as many rows with the predicate as without.
        // ---------------------------------------------------------------------
        | MethodCall(m, null, [ GroupSeqChain groupParamName source; CleanLambda predicate ]) when m.Name = "All" ->
            let count seq = evalGroupSeq elements seq |> Option.bind countRows |> Option.map (castCountExpr true)
            match count source, count (Where(source, predicate)) with
            | Some rows, Some passing -> Some(ScalarExpr.Binary(BinaryOp.Eq, passing, rows))
            | _ -> tryTranslateGroupUdf groupParamName scalarColOpt wholeRowStructOpt rowShape cleanExpr

        // ---------------------------------------------------------------------
        // MinBy / MaxBy: seq.MinBy(x => x.ByCol).TargetCol, or the whole element
        // ---------------------------------------------------------------------
        | MemberAccess(MethodCall(m, null, [ GroupSeqChain groupParamName seq; CleanLambda key ]) as element, memberInfo) when isExtremumBy m key ->
            evalGroupSeq elements seq
            |> Option.bind (fun resolved -> membersOf resolved element.Type memberInfo |> Option.bind (extremumBy resolved m key))

        | MethodCall(m, null, [ GroupSeqChain groupParamName seq; CleanLambda key ]) when isExtremumBy m key ->
            evalGroupSeq elements seq
            |> Option.bind (fun resolved -> elementsOf resolved |> Option.bind (extremumBy resolved m key))

        // ---------------------------------------------------------------------
        // Quantile
        // ---------------------------------------------------------------------
        | MethodCall(m, null, args) when m.Name = "Quantile" ->
            let quantileParsed =
                match args with
                | [ GroupSeqChain groupParamName seq; CleanLambda selector; qExpr ] ->
                    Some(Select(seq, selector), qExpr, None)
                | [ GroupSeqChain groupParamName seq; CleanLambda selector; qExpr; methodExpr ] ->
                    Some(Select(seq, selector), qExpr, Some methodExpr)
                | [ GroupSeqChain groupParamName seq; qExpr; methodExpr ] ->
                    Some(seq, qExpr, Some methodExpr)
                | [ GroupSeqChain groupParamName seq; qExpr ] when (match qExpr with CleanLambda _ -> false | _ -> true) ->
                    Some(seq, qExpr, None)
                | _ -> None

            match quantileParsed with
            | Some(seq, qExpr, methodExprOpt) ->
                evalGroupSeq elements seq
                |> Option.bind elementsOf
                |> Option.bind (fun colS -> translateQuantileCall colS qExpr methodExprOpt)
            | None -> None

        // ---------------------------------------------------------------------
        // Statistical Dispersion with explicit ddof: seq.Std(selector, ddof) / seq.Var(ddof)
        // ---------------------------------------------------------------------
        | MethodCall(m, null, [ GroupSeqChain groupParamName seq; CleanLambda selector; ddof ]) when
            m.Name = "Std" || m.Name = "StdDev" || m.Name = "Var" || m.Name = "Variance" ->
            match PartialEvaluator.tryEvaluate ddof with
            | Some ddofVal ->
                let ddofByte = Convert.ToByte ddofVal
                evalGroupSeq elements (Select(seq, selector))
                |> Option.bind elementsOf
                |> Option.bind (translateDispersionOp m.Name ddofByte)
            | None -> None

        | MethodCall(m, null, [ GroupSeqChain groupParamName seq; ddof ]) when
            (m.Name = "Std" || m.Name = "StdDev" || m.Name = "Var" || m.Name = "Variance")
            && not (match ddof with CleanLambda _ -> true | _ -> false) ->
            match PartialEvaluator.tryEvaluate ddof with
            | Some ddofVal ->
                let ddofByte = Convert.ToByte ddofVal
                evalGroupSeq elements seq
                |> Option.bind elementsOf
                |> Option.bind (translateDispersionOp m.Name ddofByte)
            | None -> None

        // ---------------------------------------------------------------------
        // Nested List Aggregation: ToList() / ToArray()
        // ---------------------------------------------------------------------
        | MethodCall(m, null, [ GroupSeqChain groupParamName seq ]) when isListing m ->
            evalGroupSeq elements seq
            |> Option.bind elementsOf
            |> Option.map (fun values -> ScalarExpr.Function(ScalarFunction.Implode, [ values; ScalarExpr.Literal(LiteralValue.Bool true) ], LogicalTypes.ListOfUnknown))

        // ---------------------------------------------------------------------
        // One element: seq.First() / Last() / Single() / ElementAt(index), their OrDefault forms, and a member of it
        // ---------------------------------------------------------------------
        | ElementOf groupParamName (m, seq, index, memberOpt) ->
            let isOrDefault = m.Name.EndsWith "OrDefault"
            let pick = if m.Name.StartsWith "Last" then AggKind.Last else AggKind.First
            match evalGroupSeq elements seq, index |> Option.map (PartialEvaluator.tryEvaluate >> Option.map Convert.ToInt64) with
            | None, _ | _, Some None -> None
            | _, Some(Some i) when i < 0L -> None
            | Some resolved, position ->
                let resolved = match position with Some(Some i) -> addStep (Rows(i, Some 1L)) resolved | _ -> resolved
                let mayBeNone = not resolved.Elements.AreRows || resolved.Steps |> List.exists (function Keep _ | Rows _ -> true | _ -> false)
                let value =
                    match memberOpt with
                    | Some(element, memberInfo) -> membersOf resolved element memberInfo
                    | None -> elementsOf resolved
                    |> Option.map (fun values -> ScalarExpr.Aggregation(pick, Some values, false))
                let value =
                    // The default of a value type where no element is left, not null.
                    if isOrDefault && mayBeNone && memberOpt.IsNone && m.ReturnType.IsValueType && isNull (Nullable.GetUnderlyingType m.ReturnType) then
                        value |> Option.map (fun value ->
                            tryToLiteral (Activator.CreateInstance m.ReturnType) m.ReturnType
                            |> Option.map (fun none -> ScalarExpr.Coalesce [ value; none ])
                            |> Option.defaultValue value)
                    else value
                let invalid message = { Kind = QueryErrorKind.InvalidOperation; Message = message }
                let none =
                    if position.IsSome then { Kind = QueryErrorKind.ArgumentOutOfRange; Message = "" }
                    else invalid "Sequence contains no elements"
                let least = if isOrDefault then 0L else 1L
                let check =
                    if m.Name.StartsWith "Single" then Some { Min = least; Max = Some 1L; TooFew = none; TooMany = invalid "Sequence contains more than one element" }
                    elif isOrDefault || not mayBeNone then None
                    else Some { Min = least; Max = None; TooFew = none; TooMany = none }
                match value, check with
                | Some value, Some check ->
                    countRows resolved
                    |> Option.map (fun count -> ScalarExpr.Function(ScalarFunction.AssertCount check, [ count; value; ScalarExprOps.unguarded ], LogicalType.Unknown))
                | _ -> value

        // ---------------------------------------------------------------------
        // Standard Reductions (with or without selector): e.g. g.Sum(x => x.Field), g.Sum()
        // Of a sequence of the group only: `Math.Max(a, b)` is no reduction (it was a callback of the whole group).
        // ---------------------------------------------------------------------
        | MethodCall(m, null, args) when
            isNativeReductionMethod m.Name && (match args with GroupSeqChain groupParamName _ :: _ -> true | _ -> false)
            ->
            let seqOpt =
                match args with
                | [ GroupSeqChain groupParamName seq; CleanLambda selector ] -> Some(Select(seq, selector))
                | [ GroupSeqChain groupParamName seq ] -> Some seq
                | _ -> None

            match seqOpt with
            | Some seq ->
                evalGroupSeq elements seq
                |> Option.bind (fun resolved -> reducedElements resolved m)
                |> Option.bind (translateReduction m)
            | None -> tryTranslateGroupUdf groupParamName scalarColOpt wholeRowStructOpt rowShape cleanExpr

        // ---------------------------------------------------------------------
        // Composite Expressions: Binary, Unary, Constant, Conditional, MethodCall
        // ---------------------------------------------------------------------
        | MethodCall(m, null, [ key ]) when m.DeclaringType = typeof<NonNullKey> ->
            tryTranslateAggCore groupParamName scalarColOpt wholeRowStructOpt rowShape key |> Option.map ScalarExprOps.nonNull

        | MethodCall(m, target, args) when isNumericDeclaringType m.DeclaringType && isNull target ->
            translateNumericMethod
                (tryTranslateAggCore groupParamName scalarColOpt wholeRowStructOpt rowShape)
                m
                args

        | MethodCall(m, _, args) when isFloatingClassification m ->
            translateFloatingClassification (tryTranslateAggCore groupParamName scalarColOpt wholeRowStructOpt rowShape) m args

        | MethodCall(m, target, args) when m.DeclaringType = typeof<Convert> && isNull target ->
            tryConvertEquivalent m args |> Option.bind (tryTranslateAggCore groupParamName scalarColOpt wholeRowStructOpt rowShape)

        | :? ConditionalExpression as cond ->
            match
                tryTranslateAggCore groupParamName scalarColOpt wholeRowStructOpt rowShape cond.Test,
                tryTranslateAggCore groupParamName scalarColOpt wholeRowStructOpt rowShape cond.IfTrue,
                tryTranslateAggCore groupParamName scalarColOpt wholeRowStructOpt rowShape cond.IfFalse
            with
            | Some testS, Some trueS, Some falseS ->
                Some(ScalarExpr.Conditional(testS, trueS, falseS))
            | _ -> None

        | Binary(op, left, right) ->
            let left, right = OperatorAndUdfTranslator.asCharacters op left right
            match
                tryTranslateAggCore groupParamName scalarColOpt wholeRowStructOpt rowShape left,
                tryTranslateAggCore groupParamName scalarColOpt wholeRowStructOpt rowShape right
            with
            // C# semantics as in row expressions (null, NaN, truncating and decimal division, string +).
            | Some leftS, Some rightS ->
                // A string concatenation writes each operand as its own (unboxed) type's text.
                let textual = op = ExpressionType.Add && (left.Type = typeof<string> || right.Type = typeof<string>)
                let typeOf (e: Expression) = if textual then operandTextType e else e.Type
                OperatorAndUdfTranslator.combineBinary op (typeOf left, Some leftS) (typeOf right, Some rightS) cleanExpr.Type
            | _ -> None

        // C# semantics as in row expressions (an enum's value, a floating value truncated, a checked conversion).
        | Unary(op, operand) ->
            let eval _ e = tryTranslateAggCore groupParamName scalarColOpt wholeRowStructOpt rowShape e
            OperatorAndUdfTranslator.translateUnaryExpr eval TranslationContext.Empty op operand cleanExpr.Type

        | Constant(v, t) ->
            Some(toLiteral v t)

        | _ ->
            // A method that means an expression known here (`int.Max(a, b)` is `Math.Max(a, b)`), as that expression, as
            // in a row's.
            let aliased =
                match cleanExpr with
                | MethodCall(m, target, args) ->
                    BclAliases.tryRewrite m target args |> Option.bind (tryTranslateAggCore groupParamName scalarColOpt wholeRowStructOpt rowShape)
                | _ -> None
            aliased |> Option.orElseWith (fun () -> tryTranslateGroupUdf groupParamName scalarColOpt wholeRowStructOpt rowShape cleanExpr)

    /// Whether an expression reads the group's key, which the elements a callback gets do not tell.
    and private readsKey (groupParamName: string) (expr: Expression) : bool =
        let mutable found = false
        { new ExpressionVisitor() with
            override _.VisitMember node =
                match node.Expression with
                | :? ParameterExpression as p when p.Name = groupParamName && node.Member.Name = "Key" -> found <- true
                | _ -> ()
                base.VisitMember node }.Visit expr |> ignore
        found

    /// The sequences of the group an expression reads, at any depth, lambdas included; None when it reads another query.
    and private sequencesWithin (groupParamName: string) (expr: Expression) : Expression list option =
        let found = ResizeArray<Expression>()
        let mutable isPossible = true
        { new ExpressionVisitor() with
            override _.Visit node =
                match node with
                | null -> null
                | _ when typeof<System.Linq.IQueryable>.IsAssignableFrom node.Type ->
                    isPossible <- false
                    node
                | :? ParameterExpression as p when p.Name = groupParamName ->
                    found.Add node
                    node
                | _ -> base.Visit node }.Visit expr |> ignore
        if isPossible && found.Count > 0 then Some(List.ofSeq found) else None

    and private tryTranslateGroupUdf
        (groupParamName: string)
        (scalarColOpt: string option)
        (wholeRowStructOpt: ScalarExpr option)
        (rowShape: RowShape)
        (expr: Expression)
        : ScalarExpr option =
        let elements =
            { Scalar = scalarColOpt; Whole = wholeRowStructOpt; RowShape = rowShape; Group = groupParamName
              OfGroup = tryTranslateAggCore groupParamName scalarColOpt wholeRowStructOpt rowShape
              AreRows = true }
        try
            // (A backend that calls the method itself has the group's sequences collected into lists first, and calls it on the row of those: GroupRows.)
            if not CompilationScope.Current.Backend.CallsBack || SamidareConfig.DisallowUdfPushdown || isNull expr || expr.Type = typeof<System.Void> then
                None
            else
                let methodInfoOpt, rawArgs =
                    match expr with
                    | :? MethodCallExpression as mc ->
                        if isIntermediateSequenceMethod mc.Method then
                            None, []
                        else
                            let args =
                                if isNull mc.Object then
                                    mc.Arguments |> Seq.toList
                                else
                                    mc.Object :: (mc.Arguments |> Seq.toList)
                            Some mc.Method, args
                    | :? InvocationExpression as inv ->
                        let args = inv.Arguments |> Seq.toList
                        None, args
                    | :? MemberExpression as m when not (isNull m.Expression) && CompilationScope.Current.WholeGroupCallbacks -> None, [ m.Expression ]
                    | _ -> None, []

                // A tuple is a row of its parts, each translated by itself.
                if rawArgs.IsEmpty || buildsTuple expr || readsKey groupParamName expr || not (rawArgs |> List.exists (OperatorAndUdfTranslator.exprDependsOnParam groupParamName)) then
                    None
                else
                    let methodName =
                        match methodInfoOpt with
                        | Some m -> m.Name
                        | None -> "Invoke"

                    // Collect all argument expressions that depend on the group parameter
                    let dependentArgs =
                        rawArgs
                        |> List.filter (OperatorAndUdfTranslator.exprDependsOnParam groupParamName)

                    // Every dependent argument must be a sequence or rows from the group (GroupSeqChain), or, for a
                    // callback of the whole group, be computed by it from such sequences.
                    let resolveArgScalar (arg: Expression) : ScalarExpr option =
                        match (|GroupSeqChain|_|) groupParamName arg with
                        | Some seq ->
                            evalGroupSeq elements seq
                            |> Option.bind elementsOf
                        | None -> None

                    let translatedDependentArgs =
                        dependentArgs
                        |> List.collect (fun a ->
                            match resolveArgScalar a with
                            | Some s -> [ Some(a, s) ]
                            | None when CompilationScope.Current.WholeGroupCallbacks ->
                                match sequencesWithin groupParamName a with
                                | Some sequences -> sequences |> List.map (fun inner -> resolveArgScalar inner |> Option.map (fun s -> inner, s))
                                | None -> [ None ]
                            | None -> [ None ])

                    if translatedDependentArgs |> List.exists Option.isNone then
                        None
                    else
                        // Objects are only listed for the result: what reads them runs in the callback too.
                        let listsObjects =
                            match ClrTypeHelper.TryGetEnumerableElementType expr.Type with
                            | null -> false
                            | element -> not (ClrTypeHelper.IsScalarType expr.Type || ClrTypeHelper.IsScalarType element)
                        let isSupportedReturn =
                            ScalarExprOps.isUdfReturnTypeSupported expr.Type && (not listsObjects || CompilationScope.Current.WholeGroupCallbacks)

                        if not isSupportedReturn then
                            None
                        else
                            let retPlType =
                                (LogicalTypes.tryOfClrType expr.Type)
                                |> Option.defaultValue LogicalType.Unknown
                            let dynArgs = translatedDependentArgs |> List.choose id |> List.distinctBy fst
                            let dynCount = dynArgs.Length
                            // A sequence is one value, a list. Arrow data is the group's rows.
                            let returnsScalar = isScalarLikeResultType expr.Type || not (typeof<Apache.Arrow.IArrowArray>.IsAssignableFrom expr.Type)
                            let expr = OperatorAndUdfTranslator.listed expr

                            CompilationScope.Current.RecordCall(methodName, expr.ToString(), $"{methodName}: {expr}")

                            // The engine calls the callback with empty inputs over no groups (a query of no rows), to learn the output.
                            // Only a group of GroupBy is never empty, not the sequence of a GroupJoin.
                            let rec groupOf (e: Expression) : ParameterExpression option =
                                match unwrap e with
                                | :? ParameterExpression as p -> Some p
                                | :? MethodCallExpression as m when isNull m.Object && m.Arguments.Count > 0 -> groupOf m.Arguments.[0]
                                | _ -> None
                            let neverEmpty =
                                returnsScalar
                                && dynArgs
                                   |> List.forall (fun (a, _) ->
                                       groupOf a |> Option.exists (fun p -> ScopeNavigation.isGroupingType p.Type)
                                       && (|GroupSeqChain|_|) groupParamName a |> Option.exists keepsAnElement)

                            if dynCount = 1 then
                                let argExpr, scalarArg = dynArgs.[0]
                                let userFunc = OperatorAndUdfTranslator.compileSingleArgUdfDelegate argExpr expr
                                let arrowCallback = ArrowUdfBatchAdapter.CreateGroupAggregation(userFunc, argExpr.Type, expr.Type, neverEmpty)
                                Some(ScalarExpr.Udf(methodName, [ scalarArg ], retPlType, UdfInvoker.GroupSingleBatch(box arrowCallback, expr.Type, returnsScalar)))

                            // The callback of several sequences gives one value for each group (not those of `g.Concat(g)`).
                            elif dynCount > 1 && returnsScalar then
                                let userFunc = OperatorAndUdfTranslator.compileMultiArgUdfDelegate dynArgs expr
                                let inputTypes = dynArgs |> List.map (fun (a, _) -> a.Type) |> List.toArray
                                let arrowCallback = ArrowUdfBatchAdapter.CreateGroupAggregation(userFunc, inputTypes, expr.Type, neverEmpty)
                                let scalarArgs = dynArgs |> List.map snd
                                Some(ScalarExpr.Udf(methodName, scalarArgs, retPlType, UdfInvoker.GroupMultiBatch(box arrowCallback, expr.Type, returnsScalar)))
                            else
                                None
        with
        | :? InvalidQueryArgumentException -> reraise ()
        | _ -> None

    // =========================================================================
    // 5. Public API: Group Aggregation Translation with Alias
    // =========================================================================

    /// Attempts to translate group collection operations into pure symbolic ScalarExpr with optional alias.
    let tryTranslateAggWithScalarColAndScope
        (groupParamName: string)
        (scalarColOpt: string option)
        (wholeRowStructOpt: ScalarExpr option)
        (rowShape: RowShape)
        (expr: Expression)
        (aliasName: string)
        : ScalarExpr option =

        tryTranslateAggCore groupParamName scalarColOpt wholeRowStructOpt rowShape expr
        |> Option.map (fun s ->
            if String.IsNullOrEmpty aliasName then s
            else ScalarExpr.Alias(s, aliasName))
