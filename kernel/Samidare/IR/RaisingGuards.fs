namespace Kaminari.Samidare.IR

/// Short-circuit evaluation for the raising row nodes (SEMANTICS.md, Guards). A frontend whose language skips the
/// right of AND / OR, the untaken branch of CASE and the later arguments of COALESCE (SQL as Spark evaluates it, C#'s
/// `&&`, `||`, `?:`, `??`) runs this once, right after binding and before the optimizer (which may reorder conjuncts):
/// it conjoins into each `CheckedNarrow` / `CheckedRescale` / `CheckedCast` / `CheckedDivide` / `RequireListed` / `RequirePresent` /
/// `AssertCount` / `MapOf` / `MapOfEntries` / `VectorDistance` / `SeriesCount` / `JsonRead` / `JsonChanged` / `JsonEntries` / `ParsedDecimal` / `CheckedFloatingToDecimal` guard the conditions under which the node
/// is reached.
/// Running it twice repeats conditions, which changes nothing but the plan's size.
module RaisingGuards =

    let private isRaising (fn: ScalarFunction) =
        match fn with
        | ScalarFunction.CheckedNarrow
        | ScalarFunction.CheckedRescale
        | ScalarFunction.CheckedCast
        | ScalarFunction.CheckedDivide _
        | ScalarFunction.AssertCount _
        | ScalarFunction.MapOf
        | ScalarFunction.MapOfEntries
        | ScalarFunction.VectorDistance _
        | ScalarFunction.SeriesCount _
        | ScalarFunction.RequireListed _
        | ScalarFunction.JsonRead _
        | ScalarFunction.JsonReadAll _
        | ScalarFunction.JsonChanged _
        | ScalarFunction.JsonEntries _
        | ScalarFunction.ParsedDecimal _
        | ScalarFunction.CheckedFloatingToDecimal
        | ScalarFunction.RequirePresent _ -> true
        | _ -> false

    let private isTrue (e: ScalarExpr) =
        match e with
        | ScalarExpr.Literal(LiteralValue.Bool true) -> true
        | _ -> false

    let private bool (v: bool) = ScalarExpr.Literal(LiteralValue.Bool v)

    /// The conjunction of the conditions, literal true for none.
    let private conjoin (conditions: ScalarExpr list) : ScalarExpr =
        match conditions |> List.filter (isTrue >> not) with
        | [] -> ScalarExprOps.unguarded
        | first :: rest -> rest |> List.fold (fun acc c -> ScalarExpr.Binary(BinaryOp.And, acc, c)) first

    /// A condition as a guard computes it: its raising nodes as the values they give where they do not raise, as
    /// they are checked where the condition itself is evaluated (a row they fail fails there). A copy of a guarded
    /// condition would carry its guards, and those theirs, into each node below it: twice the size for each level of
    /// conditions over a repeated value.
    /// (`known` has what became of each object: a chain of conditions is copied once, not anew for each that comes behind it.)
    let rec private disarmedOnce (known: System.Collections.Generic.Dictionary<ScalarExpr, ScalarExpr>) (condition: ScalarExpr) : ScalarExpr =
        match condition with
        | ScalarExpr.Column _
        | ScalarExpr.Literal _ -> condition
        | _ ->
            match known.TryGetValue condition with
            | true, made -> made
            | _ ->
                let made = disarm (disarmedOnce known) condition
                known.[condition] <- made
                made

    and private disarm (disarmed: ScalarExpr -> ScalarExpr) (condition: ScalarExpr) : ScalarExpr =
        match condition with
        | ScalarExpr.Function((ScalarFunction.CheckedNarrow | ScalarFunction.CheckedRescale | ScalarFunction.CheckedCast), [ value; _ ], t) when t <> LogicalType.Unknown ->
            ScalarExpr.Cast(disarmed value, t, false)
        | ScalarExpr.Function(ScalarFunction.RequireListed _, [ value; _ ], _) -> disarmed value
        | ScalarExpr.Function(ScalarFunction.CheckedFloatingToDecimal, [ value; _ ], t) -> ScalarExpr.Function(ScalarFunction.FloatingToDecimal, [ disarmed value ], t)
        // (ParsedText gives null where it fails.)
        | ScalarExpr.Function(ScalarFunction.ParsedDecimal(styles, culture), [ text; _ ], t) -> ScalarExpr.Function(ScalarFunction.ParsedText(TextReading.Number(styles, culture)), [ disarmed text ], t)
        | ScalarExpr.Function(ScalarFunction.RequirePresent _, value :: _, _) -> disarmed value
        | ScalarExpr.Function(ScalarFunction.AssertCount _, [ _; value; _ ], _) -> disarmed value
        // (Of more numbers than there are it fails still: where the condition is evaluated it does so too.)
        | ScalarExpr.Function(ScalarFunction.SeriesCount _ as count, [ first; stop; step; _ ], t) ->
            let step = disarmed step
            ScalarExpr.Function(count, [ disarmed first; disarmed stop; step; ScalarExpr.Binary(BinaryOp.NotEq, step, ScalarExpr.Literal(LiteralValue.Int64 0L)) ], t)
        | ScalarExpr.Function((ScalarFunction.JsonRead _ | ScalarFunction.JsonReadAll _ | ScalarFunction.JsonEntries _) as read, [ text; _ ], t) ->
            let text = disarmed text
            ScalarExpr.Function(read, [ text; ScalarExpr.Function(ScalarFunction.JsonValid, [ text ], LogicalTypes.Boolean) ], t)
        | ScalarExpr.Function(ScalarFunction.JsonChanged _ as change, (_ :: _ as args), t) ->
            let texts = args |> List.take (args.Length - 1) |> List.map disarmed
            // (A merge is not null where its first text is.)
            let valid = texts |> List.map (fun text -> ScalarExpr.Coalesce [ ScalarExpr.Function(ScalarFunction.JsonValid, [ text ], LogicalTypes.Boolean); bool true ])
            ScalarExpr.Function(change, texts @ [ conjoin valid ], t)
        // The map where no key is null, and null (no failure) where one is.
        | ScalarExpr.Function(ScalarFunction.MapOf, (_ :: _ as args), t) ->
            let operands = args |> List.take (args.Length - 1) |> List.map disarmed
            let present =
                ScalarExprOps.mapKeys (operands @ [ ScalarExprOps.unguarded ])
                |> List.filter (ScalarExprOps.mapKeyNeverNull >> not)
                |> List.map (fun key -> ScalarExpr.Unary(UnaryOp.IsNotNull, key))
            ScalarExpr.Function(ScalarFunction.MapOf, operands @ [ conjoin present ], t)
        | ScalarExpr.Function(ScalarFunction.MapOfEntries, [ entries; _ ], t) ->
            let entries = disarmed entries
            // (A null entry has a null key.)
            let key = ScalarExpr.Function(ScalarFunction.StructFieldByIndex, [ ScalarExpr.Column(ScalarExprOps.elementName 0); ScalarExpr.Literal(LiteralValue.Int32 0) ], LogicalType.Unknown)
            let present = ScalarExpr.Function(ScalarFunction.ListAll, [ entries; ScalarExpr.Unary(UnaryOp.IsNotNull, key) ], LogicalTypes.Boolean)
            ScalarExpr.Function(ScalarFunction.MapOfEntries, [ entries; present ], t)
        | ScalarExpr.Aggregation _
        | ScalarExpr.Window _
        | ScalarExpr.SortBy _
        | ScalarExpr.Subquery _ -> condition
        | _ -> ScalarExprOps.mapChildren disarmed condition

    /// Whether a subtree holds a raising node or a subquery (whose plan is guarded): what `guard` changes. Each node
    /// object is looked at once, so a subtree in several places costs once.
    let private changesUnder () : ScalarExpr -> bool =
        let known = System.Collections.Generic.Dictionary<ScalarExpr, bool>(HashIdentity.Reference)
        let rec changes (expr: ScalarExpr) =
            match known.TryGetValue expr with
            | true, answer -> answer
            | _ ->
                let answer =
                    match expr with
                    | ScalarExpr.Function(fn, _ :: _, _) when isRaising fn -> true
                    | ScalarExpr.Subquery _ -> true
                    | _ -> ScalarExprOps.children expr |> List.exists changes
                known.[expr] <- answer
                answer
        changes

    /// What a walk of one node's expressions keeps: the subtrees it leaves as they are (changesUnder), and conditions as guards have them.
    type private Walk =
        { Changes: ScalarExpr -> bool
          Disarmed: ScalarExpr -> ScalarExpr }

    let private walk () = { Changes = changesUnder (); Disarmed = disarmedOnce (System.Collections.Generic.Dictionary<ScalarExpr, ScalarExpr>(HashIdentity.Reference)) }

    /// `reached`: the conditions (outermost first) under which `expr` is evaluated. What `walk` says does not change stays the same object: a value read in several places stays one.
    let rec private guard (walk: Walk) (reached: ScalarExpr list) (expr: ScalarExpr) : ScalarExpr =
        let guard = guard walk
        let guardFallbacks = guardFallbacks walk
        let changes, disarmed = walk.Changes, walk.Disarmed
        let under extra e = if changes e then guard (reached @ [ disarmed extra ]) e else e
        match expr with
        | _ when not (changes expr) -> expr
        | ScalarExpr.Function(fn, args, t) when isRaising fn && not args.IsEmpty ->
            let args = args |> List.map (guard reached)
            let operands, own = List.splitAt (args.Length - 1) args
            ScalarExpr.Function(fn, operands @ [ conjoin (reached @ own) ], t)
        // A null test takes the else branch.
        | ScalarExpr.Conditional(test, ifTrue, ifFalse) ->
            let test = guard reached test
            let taken = ScalarExpr.Coalesce [ test; bool false ]
            ScalarExpr.Conditional(test, under taken ifTrue, under (ScalarExpr.Unary(UnaryOp.Not, taken)) ifFalse)
        // Kleene: the right side decides unless the left is false (AND) or true (OR).
        | ScalarExpr.Binary(BinaryOp.And, left, right) ->
            let left = guard reached left
            ScalarExpr.Binary(BinaryOp.And, left, under (ScalarExpr.Coalesce [ left; bool true ]) right)
        | ScalarExpr.Binary(BinaryOp.Or, left, right) ->
            let left = guard reached left
            ScalarExpr.Binary(BinaryOp.Or, left, under (ScalarExpr.Unary(UnaryOp.Not, ScalarExpr.Coalesce [ left; bool false ])) right)
        | ScalarExpr.Coalesce exprs -> ScalarExpr.Coalesce(guardFallbacks reached exprs)
        | ScalarExpr.Function(ScalarFunction.FillNull, args, t) -> ScalarExpr.Function(ScalarFunction.FillNull, guardFallbacks reached args, t)
        // An aggregation's or a window's argument is evaluated over its own rows: only the conditions inside it apply.
        | ScalarExpr.Aggregation _
        | ScalarExpr.Window _
        | ScalarExpr.SortBy _ -> ScalarExprOps.mapChildren (guard []) expr
        // What is worked out for each element of a list is computed for each of them: the conditions over the row go to the list, which is
        // null, of no element, where the function is not reached.
        | ScalarExpr.Function(fn, list :: bodies, t) when ScalarExprOps.hasElementLambda fn ->
            let list = guard reached list
            let list =
                if reached.IsEmpty || not (bodies |> List.exists changes) then list
                else ScalarExpr.Conditional(conjoin reached, list, ScalarExpr.Literal(LiteralValue.Null LogicalTypes.Null))
            ScalarExpr.Function(fn, list :: (bodies |> List.map (guard [])), t)
        | ScalarExpr.Subquery(scope, subplan, kind) ->
            let kind =
                match kind with
                | SubqueryKind.In(target, nullsEqual) -> SubqueryKind.In(guard reached target, nullsEqual)
                | other -> other
            ScalarExpr.Subquery(scope, ofPlan subplan, kind)
        | _ -> ScalarExprOps.mapChildren (guard reached) expr

    /// Each argument after the first is evaluated only where every earlier one is null.
    and private guardFallbacks (walk: Walk) (reached: ScalarExpr list) (exprs: ScalarExpr list) : ScalarExpr list =
        let guard = guard walk
        let folded, _ =
            exprs
            |> List.fold
                (fun (acc, earlier) e ->
                    let e = guard (reached @ earlier) e
                    e :: acc, earlier @ [ ScalarExpr.Unary(UnaryOp.IsNull, walk.Disarmed e) ])
                ([], [])
        List.rev folded

    /// Every expression of the plan (subqueries' plans included) with its raising nodes guarded.
    and ofPlan (plan: LogicalPlan) : LogicalPlan =
        plan |> LogicalPlanOps.sharedOnce (fun ofPlan plan -> plan |> LogicalPlanOps.mapInputs ofPlan |> LogicalPlanOps.mapExpressions (guard (walk ()) []))

    /// The expression with its raising nodes guarded.
    let ofExpr (expr: ScalarExpr) : ScalarExpr = guard (walk ()) [] expr
