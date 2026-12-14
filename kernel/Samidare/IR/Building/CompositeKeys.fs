namespace Kaminari.Samidare.IR

open System.Linq.Expressions
open Kaminari.Samidare

/// Objects a `let` builds from values of the row (`let key = new { x.A, B = x.B + 1 }`). RowStages.project keeps them as
/// entities of the row, so their members resolve like those of any other; here they are used whole.
module internal CompositeKeys =

    /// Whether a stage resolves what it reads through the row shape. The others look columns up by name, where a member
    /// of such an object may be the name of another column.
    let isReadBy (stage: LinqStage) : bool =
        match stage with
        | LinqStage.Filter _ | LinqStage.Project _ | LinqStage.Sort _ | LinqStage.TakeWhile _ | LinqStage.SkipWhile _ | LinqStage.Positional _ | LinqStage.CountFromRow _ | LinqStage.TakeLastUntil _
        | LinqStage.Take _ | LinqStage.Skip _ | LinqStage.TakeLast _ | LinqStage.SkipLast _ | LinqStage.Reverse | LinqStage.Distinct
        | LinqStage.GroupByKey _ | LinqStage.GroupByWithElementAndResult _ | LinqStage.GroupByWithResult _
        | LinqStage.Join _ | LinqStage.GroupJoin _ | LinqStage.CrossJoin _ | LinqStage.Lateral _ | LinqStage.Concat _
        | LinqStage.Union(_, None) | LinqStage.SetOp(_, _, None, _) -> true
        | _ -> false

    /// A key or group element that is such an object as the object written out, the form the planners read.
    let private written (rowShape: RowShape) (key: LambdaExpression) : LambdaExpression =
        let body = ExpressionPatterns.unwrap key.Body
        match tryMemberPath key.Parameters.[0].Name body with
        | Some path when rowShape.IsComposite path ->
            let members = body.Type.GetConstructors().[0].GetParameters() |> Array.map (fun p -> body.Type.GetProperty p.Name)
            let values = members |> Array.map (fun m -> Expression.Property(body, m) :> Expression)
            let infos = members |> Array.map (fun m -> m :> System.Reflection.MemberInfo)
            Expression.Lambda(Expression.New(body.Type.GetConstructors().[0], values, infos), key.Parameters)
        | _ -> key

    let writeOut (rowShape: RowShape) (stage: LinqStage) : LinqStage =
        if not rowShape.HasComposites then
            stage
        else
            match stage with
            | LinqStage.GroupByKey key -> LinqStage.GroupByKey(written rowShape key)
            | LinqStage.GroupByWithResult(key, second) ->
                // With one parameter the second selector is the element's, with two the result's.
                LinqStage.GroupByWithResult(written rowShape key, (if second.Parameters.Count = 1 then written rowShape second else second))
            | LinqStage.GroupByWithElementAndResult(key, element, result) ->
                LinqStage.GroupByWithElementAndResult(written rowShape key, written rowShape element, result)
            | LinqStage.Join(m, inner, outerKey, innerKey, result) -> LinqStage.Join(m, inner, written rowShape outerKey, innerKey, result)
            | LinqStage.GroupJoin(m, inner, outerKey, innerKey, result) ->
                LinqStage.GroupJoin(m, inner, written rowShape outerKey, innerKey, result)
            | other -> other
