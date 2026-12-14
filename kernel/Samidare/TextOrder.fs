namespace Kaminari.Samidare

open System
open System.Collections
open System.Collections.Generic
open System.Linq
open System.Linq.Expressions

/// The order of sort keys that are text or hold text, ordinal as the engine's (upper case before lower), for steps
/// that run on the client: LINQ-to-Objects compares text by the current culture.
module internal TextOrder =

    /// Compares text ordinally, inside tuples too; other values as they compare themselves.
    type private OrdinalText() =
        static member val Instance = OrdinalText()

        interface IComparer with
            member this.Compare(a, b) =
                match a, b with
                | (:? string as a), (:? string as b) -> String.CompareOrdinal(a, b)
                | (:? IStructuralComparable as a), _ when not (isNull b) -> a.CompareTo(b, this)
                | _ -> Comparer.Default.Compare(a, b)

    type private OrdinalKeys<'TKey>() =
        interface IComparer<'TKey> with
            member _.Compare(a, b) = (OrdinalText.Instance :> IComparer).Compare(a, b)

    let rec private holdsText (key: Type) =
        key = typeof<string> || (typeof<IStructuralComparable>.IsAssignableFrom key && key.IsGenericType && key.GetGenericArguments() |> Array.exists holdsText)

    let private comparerOf (key: Type) =
        let comparer = Activator.CreateInstance(typedefof<OrdinalKeys<_>>.MakeGenericType key)
        Expression.Constant(comparer, typedefof<IComparer<_>>.MakeGenericType key) :> Expression

    let private sortsByKey =
        function
        | "OrderBy" | "OrderByDescending" | "ThenBy" | "ThenByDescending" | "MinBy" | "MaxBy" -> true
        | _ -> false

    /// The expression with every operator that orders by text given a comparer, its lambdas' included; one with a comparer
    /// of its own keeps it.
    let makeOrdinal (expr: Expression) : Expression =
        { new ExpressionVisitor() with
            override this.VisitMethodCall node =
                let operators = node.Method.DeclaringType
                let visited = base.VisitMethodCall node
                if operators <> typeof<Queryable> && operators <> typeof<Enumerable> || not node.Method.IsGenericMethod then
                    visited
                else
                    let call = visited :?> MethodCallExpression
                    let types = node.Method.GetGenericArguments()
                    match node.Method.Name, List.ofSeq call.Arguments with
                    | name, [ source; key ] when sortsByKey name && holdsText types.[1] ->
                        Expression.Call(operators, name, types, source, key, comparerOf types.[1])
                    | ("Min" | "Max" | "Order" | "OrderDescending" as name), [ source ] when holdsText types.[0] ->
                        Expression.Call(operators, name, types, source, comparerOf types.[0])
                    | ("Min" | "Max" as name), [ source; selector ] when types.Length = 2 && holdsText types.[1] ->
                        Expression.Call(operators, name, [| types.[1] |], Expression.Call(operators, "Select", types, source, selector), comparerOf types.[1])
                    | _ -> visited }.Visit expr
