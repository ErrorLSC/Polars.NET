namespace Kaminari.Samidare

open System.Collections.Generic
open System.Linq.Expressions

/// Lambda parameters by name. An expression tree tells its parameters apart by identity, and any of them may share a name:
/// `g => g.Sum(g => g.Price)`, a join whose key selectors say `x` and whose result selector says `(y, x)`, the transparent
/// identifiers C# names alike in an outer and an inner query. The translators resolve parameters, and the entities of a
/// row, by name: a parameter and the member that holds an entity (`(a, b) => new { b = a, a = b }`) must differ too.
module internal ParameterNames =

    /// The expression with a name of its own for each parameter. The first to have a name keeps it, so that messages read as
    /// the query does; a later one gets a number behind it, the name staying its prefix, which the resolvers read
    /// (`<>h__TransparentIdentifier`, F#'s `_arg`). The same expression always gets the same names: they are in the key of
    /// the plan cache. A parameter no lambda here declares is an enclosing query's and keeps its name. An expression whose
    /// names are apart is returned as it is.
    let apart (expr: Expression) : Expression =
        let names = Dictionary<string, ParameterExpression>()
        let members = HashSet<string>()
        let mutable clash = false
        let declared = HashSet<ParameterExpression>(HashIdentity.Reference)
        { new ExpressionVisitor() with
            override this.VisitLambda<'T>(node: Expression<'T>) =
                for p in node.Parameters do declared.Add p |> ignore
                base.VisitLambda node }.Visit expr
        |> ignore
        { new ExpressionVisitor() with
            override _.VisitParameter(node) =
                if not (declared.Contains node) && not (isNull node.Name) then names.[node.Name] <- node
                node :> Expression }.Visit expr
        |> ignore
        // Every name is known before one is given out: a number must not make a name that comes later.
        { new ExpressionVisitor() with
            override _.VisitParameter(node) =
                match node.Name with
                | null -> clash <- true
                | name ->
                    match names.TryGetValue name with
                    | true, other when not (obj.ReferenceEquals(other, node)) -> clash <- true
                    | true, _ -> ()
                    | _ -> names.Add(name, node)
                node :> Expression
            override this.VisitNew(node) =
                if not (isNull node.Members) then
                    for m in node.Members do members.Add m.Name |> ignore
                base.VisitNew node
            override this.VisitLambda<'T>(node: Expression<'T>) =
                for p in node.Parameters do this.VisitParameter p |> ignore
                base.VisitLambda node }.Visit expr
        |> ignore
        if not clash && not (names.Keys |> Seq.exists members.Contains) then
            expr
        else
            let renamed = Dictionary<ParameterExpression, ParameterExpression>(HashIdentity.Reference)
            let mutable number = 1
            let rec fresh (name: string) =
                number <- number + 1
                let candidate = $"{name}__{number}"
                if names.ContainsKey candidate || members.Contains candidate then fresh name else candidate
            { new ExpressionVisitor() with
                override this.VisitLambda<'T>(node: Expression<'T>) =
                    for p in node.Parameters do
                        let isFirst =
                            not (isNull p.Name) && not (members.Contains p.Name) && (match names.TryGetValue p.Name with | true, first -> obj.ReferenceEquals(first, p) | _ -> false)
                        if not isFirst && not (renamed.ContainsKey p) then
                            let name = fresh (if isNull p.Name then "p" else p.Name)
                            let replacement = Expression.Parameter(p.Type, name)
                            names.Add(name, replacement)
                            renamed.Add(p, replacement)
                    if node.Parameters |> Seq.exists renamed.ContainsKey then
                        let parameters = node.Parameters |> Seq.map (fun p -> match renamed.TryGetValue p with | true, r -> r | _ -> p) |> Seq.toArray
                        Expression.Lambda(node.Type, this.Visit node.Body, node.Name, node.TailCall, parameters) :> Expression
                    else
                        base.VisitLambda node
                override _.VisitParameter(node) =
                    match renamed.TryGetValue node with
                    | true, replacement -> replacement :> Expression
                    | _ -> node :> Expression }.Visit expr
