namespace Kaminari.Samidare

open Kaminari.Samidare.IR
open System.Linq.Expressions
open System.Reflection
open System

/// Canonical constants used across the LINQ engine
[<RequireQualifiedAccess>]
module internal LinqConstants =
    [<Literal>]
    let DefaultRightSuffix = "_right"
    [<Literal>]
    let DefaultLeftSuffix = "_left"

/// What the stages within a group and the result after them read of the group beside its key.
[<NoComparison; NoEquality>]
type GroupReading =
    {
        /// Values of the whole group, as columns of these names.
        Values: (string * LambdaExpression) list
        /// The group in the lambdas of the stages, where they read its elements.
        Group: ParameterExpression
        /// The rows that are grouped.
        Source: Expression
    }

/// An as-of join: each outer row with the one inner row that comes nearest to it.
[<NoComparison; NoEquality>]
type AsOfStage =
    {
        Inner: Expression
        /// The keys it comes nearest by
        OuterOn: LambdaExpression
        InnerOn: LambdaExpression
        /// The keys that are to be equal: pair by pair, a selector of several (`new { t.A, t.B }`) being as many
        OuterBy: LambdaExpression list
        InnerBy: LambdaExpression list
        Result: LambdaExpression option
        Tolerance: AsofTolerance option
        Strategy: AsofStrategy
        /// What is asked of a row of one side alone, before the nearest is looked for: a row of which it is not true meets none
        OuterTests: LambdaExpression list
        InnerTests: LambdaExpression list
        /// Whether an equal key is a match
        AllowEq: bool
        /// Whether an outer row without a match is kept
        KeepsUnmatched: bool
    }

/// Linear representation of query expressions before optimization/fusion
[<RequireQualifiedAccess>]
type LinqStage =
    /// A query operator the pipeline does not translate (an overload with a comparer, an unknown operator):
    /// the query runs as LINQ to Objects, under the client evaluation policy, and never skips it.
    | Unsupported of operatorCall: string
    /// A step that would read other values than LINQ gives, for the reason told: the query runs as with Unsupported.
    | Refused of reason: string
    | Filter of LambdaExpression
    /// OrderBy, or with `breaksTies` ThenBy: the key orders the rows the orderings before it leave tied. An OrderBy orders all
    /// rows again, and those before it break its own ties.
    | Sort of LambdaExpression * isDescending: bool * nullsLast: bool * breaksTies: bool
    | SortDefault of isDescending: bool * nullsLast: bool // For .NET 7 Order() / OrderDescending()
    | TakeWhile of LambdaExpression
    | SkipWhile of LambdaExpression
    | Take of uint32
    | Skip of uint32
    | TakeLast of uint32
    | SkipLast of uint32
    | Chunk of size: int
    | AggregateBy of
        keySelector: LambdaExpression *
        seedExpr: Expression *
        seedFactoryOpt: LambdaExpression option *
        func: LambdaExpression *
        comparerOpt: Expression option
    | Distinct
    | DistinctBy of LambdaExpression
    | Concat of Expression
    | Append of Expression
    | Prepend of Expression
    | Union of Expression * keyLambdaOpt: LambdaExpression option
    | Join of MethodInfo * Expression * LambdaExpression * LambdaExpression * LambdaExpression option
    | JoinAsOf of AsOfStage
    | Explode of collectionLambda: LambdaExpression * resultLambdaOpt: LambdaExpression option
    | Unpivot of collectionLambda: LambdaExpression * resultLambdaOpt: LambdaExpression option
    | CrossJoin of innerExpr: Expression * resultLambdaOpt: LambdaExpression option
    /// A SelectMany over a query of its own that reads the outer row (`x => q.Where(y => y.B == x.A).Take(2)`); with
    /// `keepsUnmatched` (a trailing DefaultIfEmpty, not in `sequence`) an outer row without any comes once, with
    /// `unmatched` (the value given to DefaultIfEmpty, which may read the outer row) or the default.
    | Lateral of sequence: LambdaExpression * keepsUnmatched: bool * unmatched: Expression option * resultLambdaOpt: LambdaExpression option
    | SetOp of MethodInfo * Expression * LambdaExpression option * LambdaExpression option
    | GroupByKey of LambdaExpression
    | GroupPartitionSlice of
        keySelector: LambdaExpression *
        innerStages: LinqStage list *
        resSelectorOpt: LambdaExpression option *
        /// What the grouping makes of a row (`GroupBy(x => x.Key, x => x.Value)`): the groups of the result selector hold it.
        elementOpt: LambdaExpression option *
        groups: GroupReading
    | GroupByWithResult of LambdaExpression * LambdaExpression
    | GroupByWithElementAndResult of
        keySelector: LambdaExpression *
        elemSelector: LambdaExpression *
        resSelector: LambdaExpression
    | GroupByRollup of keySelector: LambdaExpression * resSelector: LambdaExpression
    | GroupByCube of keySelector: LambdaExpression * resSelector: LambdaExpression
    | GroupByGroupingSets of keySelector: LambdaExpression * setsExpr: Expression * resSelector: LambdaExpression
    | GroupJoin of
        methodInfo: MethodInfo *
        inner: Expression *
        outerKey: LambdaExpression *
        innerKey: LambdaExpression *
        resSelOpt: LambdaExpression option
    | Zip of secondExpr: Expression * resultLambdaOpt: LambdaExpression option
    | Reverse
    | Shuffle
    | Cast of targetType: Type
    | OfType of sourceType: Type * targetType: Type
    | DefaultIfEmpty of elementType: Type * defaultValExprOpt: Expression option
    | Project of LambdaExpression
    /// Select, Where, TakeWhile or SkipWhile (`operator`) whose lambda also takes the row's position in the sequence.
    | Positional of operator: string * LambdaExpression
    /// Of the last `last` rows, those before position `until` (`Take(^last..until)`).
    | TakeLastUntil of last: uint32 * until: int
    /// Take, Skip, TakeLast or SkipLast (`operator`) of a count read from the row of a query around this one.
    | CountFromRow of operator: string * count: Expression

/// Execution traits of pipeline stages that several components must agree on.
[<RequireQualifiedAccess>]
module internal LinqStageTraits =

    /// Stages whose elements are made while the rows are materialized (arrays of rows, .NET accumulators): the plan gives
    /// the rows before them. A query that ends in one has no plan of its own: it cannot be grafted into another query, its
    /// rows cannot be streamed batch by batch, and the steps after it run over the elements made.
    let isPostCollect (stage: LinqStage) : bool =
        match stage with
        | LinqStage.Chunk _
        | LinqStage.AggregateBy _ -> true
        | _ -> false

    let operatorName (stage: LinqStage) : string =
        match stage with
        | LinqStage.Chunk _ -> "Chunk"
        | LinqStage.AggregateBy _ -> "AggregateBy"
        | _ -> "an operator"

    /// The call of a stage over the elements of a group, for the reason a query falls back.
    let operatorCall (stage: LinqStage) : string =
        match stage with
        | LinqStage.Filter l -> $"Where({l})"
        | LinqStage.Project l -> $"Select({l})"
        | LinqStage.Sort(l, isDescending, _, breaksTies) ->
            let name = if breaksTies then "ThenBy" else "OrderBy"
            let direction = if isDescending then "Descending" else ""
            $"{name}{direction}({l})"
        | _ -> operatorName stage

    /// Stages whose materialization is not a flat row stream. Client row operations (a client Where / Select)
    /// stream over flat native rows, so once one is present these stages are only correct under LINQ-to-Objects.
    /// OfType is present: it filters materialized objects by runtime type.
    let breaksRowStream (stage: LinqStage) : bool =
        match stage with
        | LinqStage.Chunk _
        | LinqStage.AggregateBy _
        | LinqStage.DefaultIfEmpty _
        | LinqStage.OfType _ -> true
        | _ -> false
