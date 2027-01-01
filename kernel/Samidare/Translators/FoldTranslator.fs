namespace Kaminari.Samidare

open System
open System.Linq.Expressions
open System.Reflection
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Data.Building
open Kaminari.Sazanami.Data.Udf
open Kaminari.Sazanami.Marshalling

/// LINQ's Aggregate over a list of the row's: a state led through its items (ScalarFunction.ListFold).
module internal FoldTranslator =

    /// `list.Aggregate(f)`, `Aggregate(seed, f)` and `Aggregate(seed, f, result)`. (Not for a backend that calls back: the whole of it is one callback there.)
    let (|FoldInvocation|_|) (expr: Expression) : (Expression * Expression option * LambdaExpression * LambdaExpression option) option =
        match expr with
        | MethodCall(m, null, list :: rest) when
            m.Name = "Aggregate" && m.DeclaringType = typeof<System.Linq.Enumerable> && isListContainer list.Type
            && CompilationScope.TryCurrent |> Option.exists (fun scope -> not scope.Backend.CallsBack)
            ->
            match rest with
            | [ AsLambda step ] -> Some(list, None, step, None)
            | [ seed; AsLambda step ] -> Some(list, Some seed, step, None)
            | [ seed; AsLambda step; AsLambda result ] -> Some(list, Some seed, step, Some result)
            | _ -> None
        | _ -> None

    /// Whether what a constructor is given are the values of its members.
    let private isPlain (made: Expression) =
        match made with
        | :? NewExpression as made when not (isNull made.Constructor) && made.Arguments.Count > 0 ->
            ClrTypeHelper.IsTupleOrAnonymousType made.Type || ConstructorMembers.keepsArguments made.Constructor = Some true
        | _ -> true

    /// A value, `held` in the type a state has or as it comes, or an object of values as a struct of its members, where it is made or read.
    let rec private madeOf (held: bool) (eval: ScalarExprEvaluator) (ctx: TranslationContext) (e: Expression) : ScalarExpr option =
        if ClrTypeHelper.IsScalarType e.Type then
            let value = eval ctx e
            match (if held then heldAs e.Type else None) with
            | Some t -> value |> Option.map (fun value -> ScalarExpr.Cast(value, t, true))
            | None -> value
        elif isListContainer e.Type then
            eval ctx e
        else
            let e = ExpressionPatterns.unwrap e
            match e with
            | :? ConditionalExpression as c ->
                match eval ctx c.Test, madeOf held eval ctx c.IfTrue, madeOf held eval ctx c.IfFalse with
                | Some test, Some ifTrue, Some ifFalse -> Some(ScalarExpr.Conditional(test, ifTrue, ifFalse))
                | _ -> None
            | :? ConstantExpression as c when isNull c.Value -> OperatorAndUdfTranslator.storedType e.Type |> Option.map (LiteralValue.Null >> ScalarExpr.Literal)
            | _ ->
                match RowLayout.Members e.Type, (if isPlain e then RowExpressions.tryExtractMemberBindings e else None) with
                | null, _ -> None
                | members, Some given ->
                    let named (name: string) (m: MemberInfo) = String.Equals(m.Name, name, StringComparison.OrdinalIgnoreCase)
                    if given |> List.exists (fun (name, _) -> not (members |> Array.exists (named name))) then None
                    else
                        let fields =
                            [ for m in members do
                                  let t = match m with :? PropertyInfo as p -> p.PropertyType | m -> (m :?> FieldInfo).FieldType
                                  let value = match given |> List.tryFind (fun (name, _) -> named name m) with Some(_, value) -> value | None -> Expression.Default t
                                  madeOf held eval ctx value |> Option.map (fun value -> ScalarExpr.Alias(value, m.Name)) ]
                        if fields |> List.forall Option.isSome then
                            Some(ScalarExpr.Function(ScalarFunction.AsStruct, List.choose id fields, (if held then OperatorAndUdfTranslator.storedType e.Type else None) |> Option.defaultValue LogicalType.Unknown))
                        else None
                | _, None -> eval ctx e

    /// A state as the engine holds it.
    let private stateOf (eval: ScalarExprEvaluator) (ctx: TranslationContext) (e: Expression) : ScalarExpr option = madeOf true eval ctx e

    /// An object a function of a list's items makes of an item (`l.Select(v => new { v, x.Id })`): a struct of its members, each as it comes.
    let (|ObjectOfItem|_|) (eval: ScalarExprEvaluator) (ctx: TranslationContext) (e: Expression) : ScalarExpr option =
        let rec isMade (e: Expression) =
            match ExpressionPatterns.unwrap e with
            | :? ConditionalExpression as c -> isMade c.IfTrue && isMade c.IfFalse
            | :? ConstantExpression as c -> isNull c.Value
            | made -> isPlain made && not (isNull (RowLayout.Members made.Type)) && (RowExpressions.tryExtractMemberBindings made).IsSome
        let isOfItem = match ctx with TranslationContext.ListElement _ | TranslationContext.Fold _ -> managedEngine () | _ -> false
        if not isOfItem || ClrTypeHelper.IsScalarType e.Type || isListContainer e.Type || isDictionary e.Type || e.NodeType = ExpressionType.Constant || not (isMade e) then None
        else madeOf false eval ctx e

    let translate (eval: ScalarExprEvaluator) (ctx: TranslationContext) (list: Expression, seed: Expression option, step: LambdaExpression, result: LambdaExpression option) : ScalarExpr option =
        let typeOf (t: Type) = heldAs t |> Option.orElseWith (fun () -> LogicalTypes.tryOfClrTypeWithEnums t) |> Option.orElseWith (fun () -> OperatorAndUdfTranslator.storedType t) |> Option.defaultValue LogicalType.Unknown
        if step.Parameters.Count <> 2 then None
        else
            let state = step.Parameters.[0]
            let stateType = typeOf state.Type
            let stateNow = ScalarExprOps.foldPart ScalarExprOps.FoldState stateType
            let within = TranslationContext.Fold([ state.Name, stateNow; step.Parameters.[1].Name, ScalarExprOps.foldPart ScalarExprOps.FoldItem LogicalType.Unknown ], ctx)
            let items = eval ctx list |> Option.map (asElements list.Type)
            let next = stateOf eval within step.Body |> Option.filter (LogicalPlanOps.subqueryReadsElement >> not)
            let folded =
                match items, next, seed with
                | Some items, Some next, Some seed -> stateOf eval ctx seed |> Option.map (fun first -> ScalarExprOps.listFold items (Some first) stateType next)
                | Some items, Some next, None ->
                    let error = { Kind = QueryErrorKind.InvalidOperation; Message = "Sequence contains no elements" }
                    let count = ScalarExpr.Coalesce [ ScalarExpr.Function(ScalarFunction.ListLen, [ items ], LogicalTypes.UInt32); ScalarExpr.Literal(LiteralValue.UInt32 1u) ]
                    let folded =
                        match heldAs state.Type with
                        | None -> ScalarExprOps.listFold items None stateType next
                        // The first item is the first state, as states are held: nothing is made of it.
                        | Some held ->
                            let first = ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.ListGet, [ items; ScalarExpr.Literal(LiteralValue.Int64 0L) ], LogicalType.Unknown), held, true)
                            let isFirst = ScalarExpr.Binary(BinaryOp.Eq, ScalarExprOps.foldPart ScalarExprOps.FoldNumber LogicalTypes.Int64, ScalarExpr.Literal(LiteralValue.Int64 1L))
                            ScalarExprOps.listFold items (Some first) stateType (ScalarExpr.Conditional(isFirst, stateNow, next))
                    Some(ScalarExpr.Function(ScalarFunction.AssertCount { Min = 1L; Max = None; TooFew = error; TooMany = error }, [ count; folded; ScalarExprOps.unguarded ], stateType))
                | _ -> None
            match folded, result with
            | None, _ | _, None -> folded
            // What is made of the last state, which it may read more than once.
            | Some last, Some result ->
                stateOf eval (TranslationContext.ListElement(result.Parameters.[0].Name, ctx)) result.Body
                |> Option.filter (LogicalPlanOps.subqueryReadsElement >> not)
                |> Option.map (fun made ->
                    let only = ScalarExpr.Function(ScalarFunction.ListOf, [ last ], LogicalType.ListOf stateType)
                    ScalarExpr.Function(ScalarFunction.ListGet, [ ScalarExpr.Function(ScalarFunction.ListEval, [ only; made ], LogicalTypes.ListOfUnknown); ScalarExpr.Literal(LiteralValue.Int64 0L) ], typeOf result.ReturnType))
