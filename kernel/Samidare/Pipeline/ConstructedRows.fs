namespace Kaminari.Samidare

open System.Linq
open System.Linq.Expressions
open Kaminari.Samidare.ExpressionPatterns

/// Steps after a selection of objects whose constructor computes their members (ConstructorMembers): the engine would read what
/// the constructor was given. A selection that ends the query is right, as each object is made by its constructor.
module internal ConstructedRows =

    /// The object made by the lambda of a key or a result, if its constructor computes its members.
    let private altering (l: LambdaExpression) = ConstructorMembers.tryAltering l.Body

    let private refusal (made: NewExpression) =
        LinqStage.Refused
            $"The constructor of {made.Type.Name} gives its members other values than its arguments, which the engine does not know. Do the steps before the selection of {made.Type.Name}, or select the plain values."

    /// The stages with the first one refused that reads the members of such objects: a key made of one, or what follows a
    /// selection of them.
    let refuseAltered (stages: LinqStage list) : LinqStage list =
        let keepsRows =
            function
            | LinqStage.Take _ | LinqStage.Skip _ | LinqStage.TakeLast _ | LinqStage.SkipLast _ | LinqStage.Reverse | LinqStage.Shuffle | LinqStage.Chunk _ | LinqStage.Cast _ -> true
            | _ -> false
        let rec walk (stages: LinqStage list) =
            match stages with
            | [] -> []
            | stage :: rest ->
                let key =
                    match stage with
                    | LinqStage.GroupByKey key | LinqStage.GroupByWithResult(key, _) | LinqStage.GroupByWithElementAndResult(key, _, _)
                    | LinqStage.GroupByRollup(key, _) | LinqStage.GroupByCube(key, _) | LinqStage.DistinctBy key
                    | LinqStage.Join(_, _, key, _, _) | LinqStage.GroupJoin(_, _, key, _, _) | LinqStage.GroupPartitionSlice(key, _, _, _, _) -> altering key
                    | _ -> None
                let result =
                    match stage with
                    | LinqStage.Project l | LinqStage.Positional("Select", l) | LinqStage.GroupByWithResult(_, l) | LinqStage.GroupByWithElementAndResult(_, _, l)
                    | LinqStage.Join(_, _, _, _, Some l) | LinqStage.GroupJoin(_, _, _, _, Some l) | LinqStage.CrossJoin(_, Some l) | LinqStage.Lateral(_, _, _, Some l)
                    | LinqStage.Explode(_, Some l) | LinqStage.Zip(_, Some l) | LinqStage.GroupPartitionSlice(_, _, Some l, _, _) -> altering l
                    | _ -> None
                match key, result with
                | Some made, _ -> refusal made :: stage :: rest
                | None, Some made when not (List.forall keepsRows rest) -> refusal made :: stage :: rest
                | _ -> stage :: walk rest
        walk stages

    /// Whether the elements of a query are such objects.
    let rec areElementsOf (source: Expression) : bool =
        match source with
        | MethodCall(m, null, source :: arguments) when m.DeclaringType = typeof<Queryable> ->
            match m.Name, List.tryLast arguments with
            | ("Select" | "SelectMany" | "Join" | "GroupJoin" | "LeftJoin" | "RightJoin" | "Zip" | "GroupBy"), Some(CleanLambda l) -> (altering l).IsSome
            | ("Where" | "OrderBy" | "OrderByDescending" | "ThenBy" | "ThenByDescending" | "Take" | "Skip" | "TakeLast" | "SkipLast" | "TakeWhile" | "SkipWhile" | "Reverse" | "Distinct" | "DistinctBy"), _ -> areElementsOf source
            | _ -> false
        | _ -> false
