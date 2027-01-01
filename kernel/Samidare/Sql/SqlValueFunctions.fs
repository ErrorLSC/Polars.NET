namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Text

/// Functions of values of any type: COALESCE and its like, random numbers and UUIDs.
module internal SqlValueFunctions =
    open SqlBinding
    open SqlConversions
    open SqlOperators
    open SqlScalarCalls

    /// Their names.
    let names =
        set [ "typeof"; "ifnull"; "greatest"; "least"; "random"; "gen_random_uuid"; "uuid"; "coalesce"; "nullif"; "pg_typeof"; "divide"; "error"; "assert_true" ]

    /// What fails the query with a text on the rows where that is one: NULL on the others.
    let private failing (message: ScalarExpr) : SqlValue =
        value (fn (ScalarFunction.RequirePresent "{}") [ lit (LiteralValue.Null LogicalTypes.Null); message; ScalarExprOps.unguarded ] LogicalTypes.Null) LogicalTypes.Null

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
        | "pg_typeof" ->
            arity [ 1 ]
            text (str ((SqlTypes.nameOf args.[0].Type).ToLowerInvariant()))
        | "error" ->
            // Fails the query on a row that is reached, with the message; a NULL message fails none. A value of type NULL, as no row has one.
            arity [ 1 ]
            failing (f.TextArg 0)
        | "assert_true" ->
            // NULL where the condition is true: else, and where it is NULL, it fails as error does.
            arity [ 1; 2 ]
            let condition =
                match SqlTypes.classify args.[0].Type with
                | SqlTypeClass.Integer _ -> ScalarExpr.Binary(BinaryOp.NotEq, args.[0].Expr, ScalarExpr.Cast(lit (LiteralValue.Int32 0), args.[0].Type, true))
                | _ -> (expectBoolean binder call.Arguments.[0].Span "The condition of assert_true()" args.[0]).Expr
            let bare = str "Assertion failed"
            let message = if args.Length = 1 then bare else ScalarExpr.Coalesce [ (joinedTexts [ str "Assertion: "; f.TextArg 1 ]).Expr; bare ]
            failing (ScalarExpr.Conditional(ScalarExpr.Coalesce [ condition; lit (LiteralValue.Bool false) ], lit (LiteralValue.Null LogicalTypes.String), message))
        | "divide" ->
            // Of integers the whole part of the quotient, as `//`; of other numbers the quotient.
            arity [ 2 ]
            let isWhole (v: SqlValue) = SqlTypes.isInteger v.Type || SqlTypes.isNull v.Type
            let op = if isWhole args.[0] && isWhole args.[1] then SqlBinaryOp.IntegerDivide else SqlBinaryOp.Divide
            arithmetic binder span op args.[0] args.[1] call.Arguments.[0].Span call.Arguments.[1].Span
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
            let t = if SqlTypes.isJson args.[0].Type then args.[0].Type else t
            value (ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, a.Expr, b.Expr), lit (LiteralValue.Null t), a.Expr)) t
        | _ -> f.NotHere()
