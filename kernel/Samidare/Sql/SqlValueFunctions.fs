namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Text

/// Functions of values of any type: COALESCE and its like, random numbers and UUIDs.
module internal SqlValueFunctions =
    open SqlBinding
    open SqlConversions
    open SqlScalarCalls

    /// Their names.
    let names =
        set [ "typeof"; "ifnull"; "greatest"; "least"; "random"; "gen_random_uuid"; "uuid"; "coalesce"; "nullif" ]

    /// The value of a call of one of them.
    let bind (f: SqlScalarCall) : SqlValue =
        let binder = f.Binder
        let span = f.Span
        let name = f.Name
        let call = f.Call
        let args = f.Args
        let arity = f.Arity
        match name with
        | "typeof" ->
            arity [ 1 ]
            text (str (SqlTypes.nameOf args.[0].Type))
        | "ifnull" ->
            arity [ 2 ]
            let values, t = unifyAll binder (call.Arguments |> List.map (fun a -> a.Span)) "combine ifnull() arguments of" args
            value (ScalarExpr.Coalesce(values |> List.map (fun v -> v.Expr))) t
        | "greatest"
        | "least" ->
            if args.IsEmpty then fail binder span $"{name}() needs arguments" None
            let values, t = unifyAll binder (call.Arguments |> List.map (fun a -> a.Span)) $"compare {name}() arguments of" args
            expectOrdered binder span $"{name}()" t
            value (SqlFunctions.extreme (name = "greatest") (values |> List.map (fun v -> v.Expr))) t
        | "random" ->
            // Another one for each row, and for each place it is written at.
            if not args.IsEmpty then fail binder span "random() takes no arguments" (Some "Numbers that come again are hash(id, 42) % 100: the same for a row each time.")
            value (fn (ScalarFunction.RandomNumber(Threading.Interlocked.Increment(&SqlRandom.places))) [] LogicalTypes.Float64) LogicalTypes.Float64
        | "gen_random_uuid"
        | "uuid" ->
            // Another one for each row, and for each place it is written at.
            arity [ 0 ]
            value (fn (ScalarFunction.RandomUuid(Threading.Interlocked.Increment(&SqlRandom.places))) [] LogicalTypes.Uuid) LogicalTypes.Uuid
        | "coalesce" ->
            if args.IsEmpty then fail binder span "coalesce() needs arguments" None
            let values, t = unifyAll binder (call.Arguments |> List.map (fun a -> a.Span)) "combine coalesce() arguments of" args
            value (ScalarExpr.Coalesce(values |> List.map (fun v -> v.Expr))) t
        | "nullif" ->
            arity [ 2 ]
            let a, b, t = unify binder span "compare" args.[0] args.[1]
            value (ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, a.Expr, b.Expr), lit (LiteralValue.Null t), a.Expr)) t
        | _ -> f.NotHere()
