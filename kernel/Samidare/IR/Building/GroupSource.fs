namespace Kaminari.Samidare.IR

open System
open System.Linq
open System.Linq.Expressions
open Kaminari.Samidare
open Kaminari.Sazanami.Marshalling

/// The elements of a group where a lambda over one of them reads the others (`g.Count(z => z.Price > x.Price)`, pairs within
/// a group): the rows that are grouped, those whose key is the key of the element's row. A join gives them, not a list per group.
module internal GroupSource =

    /// Whether two values of a key are of one group: nulls are equal, and so are NaNs, which `==` tells apart.
    let private isSame (a: Expression) (b: Expression) : Expression option =
        match ClrTypeHelper.UnwrapCoreType a.Type with
        | core when core = typeof<float> || core = typeof<float32> ->
            Some(Expression.Call(typeof<obj>, "Equals", [||], Expression.Convert(a, typeof<obj>), Expression.Convert(b, typeof<obj>)))
        // None for a type without an equality the engine knows.
        | _ -> try Some(Expression.Equal(a, b)) with :? InvalidOperationException -> None

    /// Whether a query gives the same rows each time it is read.
    let private isRepeatable (source: Expression) =
        let mutable isOne = true
        { new ExpressionVisitor() with
            override _.VisitMethodCall node =
                if node.Method.Name = "Shuffle" then isOne <- false
                base.VisitMethodCall node }.Visit source |> ignore
        isOne

    /// The rows of `source` in the group, by `key`, that `row` is in.
    let private rowsLike (source: Expression) (key: LambdaExpression) (row: ParameterExpression) : Expression option =
        let other = Expression.Parameter(row.Type, CompilationScope.Current.FreshName "member")
        let values (row: ParameterExpression) =
            match EntityKeys.flatNullable key with
            | flat when not (ClrTypeHelper.IsScalarType key.ReturnType) -> tryExtractMemberBindings (inlineRows [ row ] flat) |> Option.map (List.map snd)
            | flat -> Some [ inlineRows [ row ] flat ]
        match values other, values row with
        | Some(_ :: _ as others), Some own when isRepeatable source ->
            let same = List.map2 isSame others own
            if same |> List.forall Option.isSome then
                let condition = same |> List.map Option.get |> List.reduce (fun a b -> Expression.AndAlso(a, b))
                Some(Expression.Call(typeof<Queryable>, "Where", [| row.Type |], source, Expression.Quote(Expression.Lambda(condition, other))))
            else
                None
        | _ -> None

    /// An operator of Enumerable over a query as that of Queryable, where there is one.
    let private overQuery (call: MethodCallExpression) (arguments: Expression array) : Expression =
        let m = call.Method
        let asWritten () = call.Update(null, arguments) :> Expression
        if m.DeclaringType <> typeof<Enumerable> || arguments.Length = 0 || not (typeof<IQueryable>.IsAssignableFrom arguments.[0].Type) then asWritten ()
        elif m.Name = "AsEnumerable" then arguments.[0]
        elif not m.IsGenericMethod then
            let element = ClrTypeHelper.TryGetEnumerableElementType arguments.[0].Type
            match typeof<Queryable>.GetMethod(m.Name, [| typedefof<IQueryable<_>>.MakeGenericType element |]) with
            | null -> asWritten ()
            | found -> Expression.Call(found, arguments)
        else
            match FSharpAst.toQueryableMethod m (m.GetGenericArguments()) with
            | Some found when arguments |> Seq.indexed |> Seq.forall (fun (i, a) -> i = 0 || (a :? LambdaExpression) || found.GetParameters().[i].ParameterType.IsAssignableFrom a.Type) ->
                Expression.Call(found, arguments |> Array.map (fun a -> match a with :? LambdaExpression as l -> Expression.Quote l :> Expression | _ -> a))
            | _ -> asWritten ()

    /// `body`, over a row and its group, with the sequences it makes of the group made of the rows like `row`. None when it
    /// holds the group in another way, or the group is not known by the values of its key.
    let readingElements (groups: GroupReading) (key: LambdaExpression) (row: ParameterExpression) (group: ParameterExpression) (body: Expression) : Expression option =
        if not (FSharpAst.referencesParameter group body) then
            Some body
        else
            let mutable isKnown = true
            let isGroup (e: Expression) = obj.ReferenceEquals(ExpressionPatterns.unwrap e, group)
            let written =
                { new ExpressionVisitor() with
                    override _.VisitMember node =
                        // The key, which the caller writes.
                        if node.Member.Name = "Key" && isGroup node.Expression then node else base.VisitMember node
                    override this.VisitMethodCall node =
                        let argument (i: int) (e: Expression) =
                            if i = 0 && isNull node.Object && isGroup e then
                                match rowsLike groups.Source key row with
                                // Not for a parameter that takes the group itself (`ValueTuple.Create(g, x)`, a method of the user's).
                                | Some rows when node.Method.GetParameters().[0].ParameterType.IsAssignableFrom rows.Type -> rows
                                | _ ->
                                    isKnown <- false
                                    e
                            else
                                this.Visit e
                        if isNull node.Object then overQuery node (node.Arguments |> Seq.mapi argument |> Array.ofSeq) else base.VisitMethodCall node
                    override _.VisitParameter p =
                        if obj.ReferenceEquals(p, group) then isKnown <- false
                        p }.Visit body
            if isKnown then Some written else None
