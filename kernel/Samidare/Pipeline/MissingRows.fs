namespace Kaminari.Samidare

open System
open System.Linq.Expressions
open Kaminari.Samidare.IR

/// What is known about where a value of the query comes from: an object the query builds (`new { .. }`, a record) is never
/// null, whatever its members hold; an element a step passes on may be missing (an outer join's other side).
[<NoComparison; NoEquality>]
type internal ElementOrigin =
    {
        /// Whether the value may be null for want of an element.
        MayBeMissing: bool
        /// The members known by name, those of an object the query builds.
        Parts: Map<string, ElementOrigin>
        /// For a sequence whose elements are known (a group): their origin, and whether it has one at least.
        Elements: (ElementOrigin * bool) option
    }

/// Whether the rows of a compiled query may stand for a missing element. The columns of a missing element are all null,
/// and so may those of an object the query builds be (`new { x.Optional }`): the rows alone do not tell them apart, the
/// query's steps do. Where they do not say, an element may be missing.
[<RequireQualifiedAccess>]
module internal MissingRows =

    type private Scope = (ParameterExpression * ElementOrigin) list

    let private present = { MayBeMissing = false; Parts = Map.empty; Elements = None }
    let private unknown = { present with MayBeMissing = true }
    let private missing (origin: ElementOrigin) = { origin with MayBeMissing = true }

    let rec private either (a: ElementOrigin) (b: ElementOrigin) : ElementOrigin =
        {
            MayBeMissing = a.MayBeMissing || b.MayBeMissing
            Parts = a.Parts |> Map.toSeq |> Seq.choose (fun (name, part) -> b.Parts.TryFind name |> Option.map (fun other -> name, either part other)) |> Map.ofSeq
            Elements =
                match a.Elements, b.Elements with
                | Some(x, xFilled), Some(y, yFilled) -> Some(either x y, xFilled && yFilled)
                | _ -> None
        }

    /// An object built of `parts`, whose members are read by name, or by position where the object is a tuple.
    let private built (parts: (string list * ElementOrigin) list) : ElementOrigin =
        { present with
            Parts =
                parts
                |> List.indexed
                |> List.collect (fun (i, (names, origin)) -> $"Item{i + 1}" :: names |> List.map (fun name -> name, origin))
                |> Map.ofList
        }

    let private group (key: ElementOrigin) (elements: ElementOrigin) (filled: bool) : ElementOrigin =
        { present with Parts = Map.ofList [ "Key", key ]; Elements = Some(elements, filled) }

    let private isSequenceMethod (m: Reflection.MethodInfo) =
        m.DeclaringType = typeof<Linq.Enumerable> || m.DeclaringType = typeof<Linq.Queryable>

    let rec private ofExpression (scope: Scope) (e: Expression) : ElementOrigin =
        match e with
        | :? ParameterExpression as p ->
            scope |> List.tryPick (fun (parameter, origin) -> if obj.ReferenceEquals(parameter, p) then Some origin else None) |> Option.defaultValue unknown
        | :? ConstantExpression as c -> if isNull c.Value then unknown else present
        | :? UnaryExpression as u when u.NodeType = ExpressionType.Convert || u.NodeType = ExpressionType.Quote -> ofExpression scope u.Operand
        | :? NewExpression as n -> ofNew scope n
        | :? MemberInitExpression as init ->
            let bound =
                init.Bindings
                |> Seq.choose (function
                    | :? MemberAssignment as a -> Some(a.Member.Name, ofExpression scope a.Expression)
                    | _ -> None)
            let made = ofNew scope init.NewExpression
            { made with Parts = bound |> Seq.fold (fun parts (name, origin) -> Map.add name origin parts) made.Parts }
        | :? MemberExpression as m when not (isNull m.Expression) ->
            let owner = ofExpression scope m.Expression
            match owner.Parts.TryFind m.Member.Name with
            | Some part -> if owner.MayBeMissing then missing part else part
            | None -> unknown
        | :? ConditionalExpression as c -> either (ofExpression scope c.IfTrue) (ofExpression scope c.IfFalse)
        | :? BinaryExpression as b when b.NodeType = ExpressionType.Coalesce ->
            let other = ofExpression scope b.Right
            { either (ofExpression scope b.Left) other with MayBeMissing = other.MayBeMissing }
        | :? MethodCallExpression as call when
            call.Method.Name = "Create" && (call.Method.DeclaringType = typeof<ValueTuple> || call.Method.DeclaringType = typeof<Tuple>)
            -> call.Arguments |> Seq.map (fun argument -> [], ofExpression scope argument) |> List.ofSeq |> built
        | :? MethodCallExpression as call when isSequenceMethod call.Method && call.Arguments.Count > 0 ->
            match call.Method.Name, List.ofSeq call.Arguments with
            // The first element of a group is one; with a condition, or after a step that drops elements, there may be none.
            | ("First" | "FirstOrDefault" | "Last" | "LastOrDefault" | "Single" | "SingleOrDefault"), [ source ] ->
                match elementsOf scope source with
                | Some(elements, true) -> elements
                | _ -> unknown
            | _ -> { unknown with Elements = elementsOf scope e }
        | _ -> unknown

    and private ofNew (scope: Scope) (n: NewExpression) : ElementOrigin =
        let parameters = if isNull n.Constructor then [||] else n.Constructor.GetParameters()
        n.Arguments
        |> Seq.mapi (fun i argument ->
            let names = [ if i < parameters.Length then parameters.[i].Name
                          if not (isNull n.Members) then n.Members.[i].Name ]
            names, ofExpression scope argument)
        |> List.ofSeq
        |> built

    /// The elements of a sequence that comes from a group, and whether there is one at least.
    and private elementsOf (scope: Scope) (sequence: Expression) : (ElementOrigin * bool) option =
        match sequence with
        | :? MethodCallExpression as call when isSequenceMethod call.Method && call.Arguments.Count > 0 ->
            let source = elementsOf scope call.Arguments.[0]
            match call.Method.Name, List.ofSeq call.Arguments with
            | ("OrderBy" | "OrderByDescending" | "ThenBy" | "ThenByDescending" | "Reverse" | "Distinct" | "DistinctBy" | "AsEnumerable" | "AsQueryable" | "ToList" | "ToArray"), _ -> source
            | "Select", [ _; ExpressionPatterns.CleanLambda selector ] when selector.Parameters.Count = 1 ->
                source |> Option.map (fun (elements, filled) -> ofExpression ((selector.Parameters.[0], elements) :: scope) selector.Body, filled)
            | ("Where" | "Take" | "Skip" | "TakeLast" | "SkipLast" | "TakeWhile" | "SkipWhile"), _ -> source |> Option.map (fun (elements, _) -> elements, false)
            | _ -> None
        | _ -> (ofExpression scope sequence).Elements

    let private ofBody (lambda: LambdaExpression) (arguments: ElementOrigin list) (scope: Scope) : ElementOrigin =
        // A second parameter beyond the arguments is a position.
        let parameters = List.ofSeq lambda.Parameters |> List.truncate arguments.Length
        ofExpression (List.zip parameters (List.truncate parameters.Length arguments) @ scope) lambda.Body

    let private ofResult (result: LambdaExpression option) (a: ElementOrigin) (b: ElementOrigin) (scope: Scope) (otherwise: ElementOrigin) : ElementOrigin =
        match result with
        | Some selector -> ofBody selector [ a; b ] scope
        | None -> otherwise

    /// The elements after `stage`, given those before it.
    let rec private after (scope: Scope) (element: ElementOrigin) (stage: LinqStage) : ElementOrigin =
        let inner (sequence: Expression) = ofSequence scope sequence
        let pair a b = built [ [ "Outer" ], a; [ "Inner" ], b ]
        match stage with
        | LinqStage.Filter _ | LinqStage.Sort _ | LinqStage.SortDefault _ | LinqStage.TakeWhile _ | LinqStage.SkipWhile _
        | LinqStage.Take _ | LinqStage.Skip _ | LinqStage.TakeLast _ | LinqStage.SkipLast _ | LinqStage.TakeLastUntil _ | LinqStage.CountFromRow _
        | LinqStage.Distinct | LinqStage.DistinctBy _ | LinqStage.Reverse | LinqStage.Shuffle | LinqStage.SetOp _
        // Made while the rows, which are those before them, are read.
        | LinqStage.Chunk _ | LinqStage.AggregateBy _
        | LinqStage.Cast _ | LinqStage.OfType _ -> element
        | LinqStage.Unsupported _ | LinqStage.Refused _ | LinqStage.Unpivot(_, None) | LinqStage.Explode(_, None) -> unknown
        | LinqStage.DefaultIfEmpty(_, value) ->
            value |> Option.map (ofExpression scope >> either element) |> Option.defaultValue (missing element)
        | LinqStage.Project selector | LinqStage.Positional("Select", selector) -> ofBody selector [ element ] scope
        | LinqStage.Positional _ -> element
        | LinqStage.Concat second | LinqStage.Union(second, _) -> either element (inner second)
        | LinqStage.Append value | LinqStage.Prepend value -> either element (ofExpression scope value)
        | LinqStage.Join(method, second, _, _, result) ->
            let outer = if method.Name = "RightJoin" || method.Name = "FullJoin" then missing element else element
            let other = if method.Name = "LeftJoin" || method.Name = "FullJoin" then missing (inner second) else inner second
            ofResult result outer other scope (pair outer other)
        | LinqStage.JoinAsOf asOf ->
            let other = if asOf.KeepsUnmatched then missing (inner asOf.Inner) else inner asOf.Inner
            ofResult asOf.Result element other scope (pair element other)
        | LinqStage.CrossJoin(second, result) -> ofResult result element (inner second) scope (inner second)
        | LinqStage.Lateral(sequence, keepsUnmatched, unmatched, result) ->
            let scope = (sequence.Parameters.[0], element) :: scope
            let matched = ofSequence scope sequence.Body
            let other =
                match unmatched with
                | Some value -> either matched (ofExpression scope value)
                | None -> if keepsUnmatched then missing matched else matched
            ofResult result element other scope other
        | LinqStage.Unpivot(_, result) | LinqStage.Explode(_, result) -> ofResult result element unknown scope unknown
        | LinqStage.Zip(second, result) -> ofResult result element (inner second) scope (pair element (inner second))
        | LinqStage.GroupByKey key -> group (ofBody key [ element ] scope) element true
        | LinqStage.GroupByWithResult(key, selector) when selector.Parameters.Count = 1 ->
            group (ofBody key [ element ] scope) (ofBody selector [ element ] scope) true
        | LinqStage.GroupByWithResult(key, result) -> ofGroups scope key element element result
        | LinqStage.GroupByWithElementAndResult(key, selector, result) -> ofGroups scope key element (ofBody selector [ element ] scope) result
        | LinqStage.GroupByRollup(key, result) | LinqStage.GroupByCube(key, result) | LinqStage.GroupByGroupingSets(key, _, result) ->
            ofGroups scope key element element result
        | LinqStage.GroupPartitionSlice(key, steps, result, _, _) ->
            let grouped = match element.Elements with Some(elements, _) -> elements | None -> element
            let taken = steps |> List.fold (after scope) grouped
            ofResult result (group (ofBody key [ grouped ] scope) grouped true) taken scope taken
        | LinqStage.GroupJoin(_, second, _, _, result) ->
            let matches = group element (inner second) false
            ofResult result element matches scope matches

    /// The result of a selector over groups: `g => ..`, or `(key, elements) => ..`.
    and private ofGroups (scope: Scope) (key: LambdaExpression) (element: ElementOrigin) (selected: ElementOrigin) (result: LambdaExpression) : ElementOrigin =
        let keyOrigin = ofBody key [ element ] scope
        let groups = group keyOrigin selected true
        if result.Parameters.Count = 1 then ofBody result [ groups ] scope else ofBody result [ keyOrigin; groups ] scope

    /// The elements of a sequence another reads: a table's rows are all there, those of a collection may be null.
    and private ofSequence (scope: Scope) (sequence: Expression) : ElementOrigin =
        let root = sequenceRoot sequence
        let start =
            match root with
            | :? ParameterExpression | :? MemberExpression when (ofExpression scope root).Elements.IsSome -> fst (ofExpression scope root).Elements.Value
            | _ ->
                match PartialEvaluator.tryEvaluate root with
                | Some(:? IInternalQueryExplainable as query) ->
                    match (query :?> Linq.IQueryable).Expression with
                    | :? ConstantExpression -> present
                    | composed -> ofSequence [] composed
                // One that is safe to read twice.
                | Some(:? Collections.ICollection as values) when values |> Seq.cast<obj> |> Seq.forall (isNull >> not) -> present
                | _ -> unknown
        if obj.ReferenceEquals(root, sequence) then start
        else flattenStages sequence [] |> List.fold (after scope) start

    /// Whether the rows the plan of `stages` gives may stand for missing elements, in a query whose root is a table. They
    /// are the elements after the last stage, those a client step reads first (`residual`), or, where the query's elements
    /// are groups, the rows that are grouped.
    let mayBeRows (isGrouping: bool) (residual: ClientResidual) (stages: LinqStage list) : bool =
        let rows = if isGrouping then List.take (max 0 (stages.Length - 1)) stages else stages
        let origins = rows |> List.scan (after []) present
        match residual with
        | ClientResidual.None | ClientResidual.LinqToObjects -> (List.last origins).MayBeMissing
        | ClientResidual.RowOps ops ->
            let first = ops |> List.tryHead |> Option.map _.Lambda
            let reads (stage: LinqStage) =
                match stage, first with
                | (LinqStage.Filter lambda | LinqStage.Project lambda), Some read -> obj.ReferenceEquals(lambda, read)
                | _ -> false
            match rows |> List.tryFindIndex reads with
            | Some i -> origins.[i].MayBeMissing
            // Rewritten on the way: a step before it may have left an element out.
            | None -> origins |> List.exists _.MayBeMissing

    /// Whether a value read of `row`, an element after `stages`, may be missing, in a query whose root is a table.
    let mayBeMissingAfter (stages: LinqStage list) (row: ParameterExpression) : Expression -> bool =
        let element = lazy (stages |> List.fold (after []) present)
        fun value -> (ofExpression [ row, element.Value ] value).MayBeMissing

    /// Whether an element `selector` gives for an element of `sequence` may be missing.
    let maySelect (sequence: Expression) (selector: LambdaExpression) : bool = (ofBody selector [ ofSequence [] sequence ] []).MayBeMissing

    /// Whether an element of `sequence` may be missing.
    let mayBeIn (sequence: Expression) : bool = (ofSequence [] sequence).MayBeMissing

    /// The selector of the last of `stages` and the origins of its parameters: a Select's element, both sides of a join.
    let private lastSelection (stages: LinqStage list) : (LambdaExpression * Scope) option =
        match List.rev stages with
        | last :: before ->
            let element = before |> List.rev |> List.fold (after []) present
            let inner (sequence: Expression) = ofSequence [] sequence
            let bind (selector: LambdaExpression) (origins: ElementOrigin list) =
                Some(selector, List.zip (List.ofSeq selector.Parameters |> List.truncate origins.Length) (List.truncate selector.Parameters.Count origins))
            match last with
            | LinqStage.Project selector -> bind selector [ element ]
            | LinqStage.Join(method, second, _, _, Some result) ->
                let outer = if method.Name = "RightJoin" || method.Name = "FullJoin" then missing element else element
                let other = if method.Name = "LeftJoin" || method.Name = "FullJoin" then missing (inner second) else inner second
                bind result [ outer; other ]
            | LinqStage.JoinAsOf({ Result = Some result } as asOf) -> bind result [ element; (if asOf.KeepsUnmatched then missing (inner asOf.Inner) else inner asOf.Inner) ]
            | LinqStage.Lateral(sequence, keepsUnmatched, unmatched, Some result) ->
                let scope = [ sequence.Parameters.[0], element ]
                let matched = ofSequence scope sequence.Body
                let other =
                    match unmatched with
                    | Some value -> either matched (ofExpression scope value)
                    | None -> if keepsUnmatched then missing matched else matched
                bind result [ element; other ]
            // `from k in ks.DefaultIfEmpty()`: an element of the collection, or none.
            | LinqStage.Explode(collection, Some result) ->
                match collection.Body with
                | :? MethodCallExpression as call when call.Method.Name = "DefaultIfEmpty" && call.Arguments.Count = 1 && isSequenceMethod call.Method ->
                    bind result [ element; missing present ]
                | _ -> None
            | _ -> None
        | [] -> None

    /// What the last of `stages` selects as `memberName` (a member of the object it builds, case ignored; anything for a
    /// selection of one value) reads first of an element that may be missing (an outer join's other side): a member that
    /// cannot hold null (`k.Id`), as written, and its type. None where it reads none.
    let missingMemberRead (stages: LinqStage list) (memberName: string) : (string * Type) option =
        lastSelection stages
        |> Option.bind (fun (selector, scope) ->
            let named (name: string) = String.Equals(name, memberName, StringComparison.OrdinalIgnoreCase)
            let selected: Expression list =
                match selector.Body with
                | :? NewExpression as n when n.Arguments.Count > 0 ->
                    let names = if isNull n.Members then n.Constructor.GetParameters() |> Array.map _.Name else n.Members |> Seq.map _.Name |> Array.ofSeq
                    Seq.zip names n.Arguments |> Seq.filter (fst >> named) |> Seq.map snd |> List.ofSeq
                | :? MemberInitExpression as init ->
                    init.Bindings |> Seq.choose (function :? MemberAssignment as a when named a.Member.Name -> Some a.Expression | _ -> None) |> List.ofSeq
                | _ -> []
            let selected = if selected.IsEmpty then [ selector.Body ] else selected
            let reads = ResizeArray<MemberExpression>()
            // The parameters of lambdas within the selection (`g.Where(x => x.Id == 2)`) are elements of a group or of a
            // subquery, not rows an outer join leaves missing.
            let inner = Collections.Generic.HashSet<ParameterExpression>()
            let rec root (e: Expression) =
                match e with
                | :? MemberExpression as m when not (isNull m.Expression) -> root m.Expression
                | _ -> e
            let finder =
                { new ExpressionVisitor() with
                    override _.VisitLambda<'T>(node: Expression<'T>) =
                        for p in node.Parameters do inner.Add p |> ignore
                        base.VisitLambda node
                    override _.VisitMember(m) =
                        if not (isNull m.Expression) && m.Type.IsValueType && isNull (Nullable.GetUnderlyingType m.Type)
                           && not m.Expression.Type.IsValueType
                           && not (match root m.Expression with :? ParameterExpression as p -> inner.Contains p | _ -> false)
                           && (ofExpression scope m.Expression).MayBeMissing then
                            reads.Add m
                        base.VisitMember m }
            selected |> List.iter (finder.Visit >> ignore)
            reads
            |> Seq.tryHead
            |> Option.map (fun read ->
                // As written: the compiler's renaming of a parameter (`k__6`) left out.
                let written (name: string) =
                    match name.LastIndexOf "__" with
                    | i when i > 0 && i + 2 < name.Length && name.Substring(i + 2) |> Seq.forall Char.IsAsciiDigit -> name.Substring(0, i)
                    | _ -> name
                let owner =
                    match read.Expression with
                    | :? ParameterExpression as p -> written p.Name
                    | :? MemberExpression as m -> m.Member.Name
                    | _ -> "the element"
                $"{owner}.{read.Member.Name}", read.Type))
