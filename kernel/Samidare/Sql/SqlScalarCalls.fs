namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR

/// A call of a function of values with its arguments bound, and what its kind of function asks of them: how many they are, a text, a list, a number written as a literal.
module internal SqlScalarCalls =
    open SqlBinding
    open SqlConversions

    let fn (f: ScalarFunction) (arguments: ScalarExpr list) (t: LogicalType) = ScalarExpr.Function(f, arguments, t)
    let str (s: string) = lit (LiteralValue.String s)
    let text (e: ScalarExpr) = value e LogicalTypes.String
    let double (e: ScalarExpr) = value e LogicalTypes.Float64

    /// `args`: what the call's arguments were bound to, in their order.
    [<Sealed>]
    type SqlScalarCall(binder: SqlBinder, span: SqlSpan, name: string, call: SqlFunctionCall, args: SqlValue list) =
        member _.Binder = binder
        member _.Span = span
        /// Its name in lower case.
        member _.Name = name
        member _.Call = call
        member _.Args = args

        /// Where a file is asked for a function that is not among its names.
        member _.NotHere() : SqlValue = failwith $"[Samidare Bug] {name}() is in the names of a file that does not bind it."

        member _.Arity(counts: int list) =
            if not (counts |> List.contains args.Length) then
                let expected = String.Join(" or ", counts)
                fail binder span $"{name}() takes {expected} argument(s), not {args.Length}" None

        member _.IntegerLiteral(i: int) =
            match args.[i].Expr with
            | ScalarExpr.Literal(LiteralValue.Int32 n) -> n
            | _ -> fail binder call.Arguments.[i].Span $"Argument {i + 1} of {name}() must be a whole number written as a literal" None

        member _.TextArg(i: int) : ScalarExpr =
            if i >= args.Length then fail binder span $"{name}() takes more than {args.Length} argument(s)" None
            match SqlTypes.classify args.[i].Type with
            | SqlTypeClass.String -> args.[i].Expr
            | SqlTypeClass.Null -> lit (LiteralValue.Null LogicalTypes.String)
            | _ -> fail binder call.Arguments.[i].Span $"Argument {i + 1} of {name}() is text, not a value of type {SqlTypes.display args.[i].Type}" (Some "Convert it with CAST(... AS VARCHAR).")

        member _.StringLiteral(i: int) : string =
            match args.[i].Expr with
            | ScalarExpr.Literal(LiteralValue.String s) -> s
            | _ -> fail binder call.Arguments.[i].Span $"Argument {i + 1} of {name}() must be text written as a literal" None

        /// A number as a DOUBLE.
        member _.DoubleArg(i: int) : ScalarExpr =
            expectNumeric binder call.Arguments.[i].Span $"{name}()" args.[i]
            match SqlTypes.classify args.[i].Type with
            | SqlTypeClass.Floating 64 -> args.[i].Expr
            | _ -> ScalarExpr.Cast(args.[i].Expr, LogicalTypes.Float64, false)

        /// The item type of an argument that is a list.
        member _.ListArg(i: int) : LogicalType =
            match SqlTypes.classify args.[i].Type with
            | SqlTypeClass.List itemType -> itemType
            | _ -> fail binder call.Arguments.[i].Span $"Argument {i + 1} of {name}() is a list, not a value of type {SqlTypes.display args.[i].Type}" None

        /// The bytes of a BLOB, or of a text in UTF-8.
        member this.BytesArg(i: int) : ScalarExpr =
            match SqlTypes.classify args.[i].Type with
            | SqlTypeClass.Blob -> args.[i].Expr
            | SqlTypeClass.String
            | SqlTypeClass.Null -> ScalarExpr.Cast(this.TextArg i, LogicalTypes.Binary, false)
            | _ -> fail binder call.Arguments.[i].Span $"Argument {i + 1} of {name}() is text or a BLOB, not a value of type {SqlTypes.display args.[i].Type}" (Some "Convert it with CAST(... AS VARCHAR).")
