namespace Kaminari.Samidare.Sql

open System
open Kaminari.Samidare.IR

/// Functions whose value is an expression of SQL's, as functions of a catalog.
module internal SqlDefinedFunctions =

    /// `e` with what is given for some of its columns. What a list's function works out for each item reads an item of a list around, where that is what is given, as one further out.
    let rec private put (given: Map<string, ScalarExpr>) (e: ScalarExpr) : ScalarExpr =
        match e with
        | ScalarExpr.Column name -> given |> Map.tryFind name |> Option.defaultValue e
        | ScalarExpr.Function(fn, list :: bodies, t) when ScalarExprOps.hasElementLambda fn ->
            let within = given |> Map.map (fun _ -> ScalarExprOps.elementsFromWithin)
            ScalarExpr.Function(fn, put given list :: (bodies |> List.map (put within)), t)
        | _ -> ScalarExprOps.mapChildren (put given) e

    /// `body`, a value of type `t`, with what is given for its columns, and with `once` for others: values it reads for each item of a list and that are others, or calls of
    /// the program's, each time they are worked out. Each is the one item of a list, and the body what is worked out for that.
    let rec private putOnce (t: LogicalType) (once: (string * SqlValue) list) (given: Map<string, ScalarExpr>) (body: ScalarExpr) : ScalarExpr =
        match once with
        | [] -> put given body
        | (name, v) :: others ->
            let within = ScalarExprOps.elementsFromWithin
            let others = others |> List.map (fun (name, v) -> name, { v with Expr = within v.Expr })
            let inner = putOnce t others (given |> Map.map (fun _ -> within) |> Map.add name (ScalarExpr.Column(ScalarExprOps.elementName 0))) body
            let made = ScalarExpr.Function(ScalarFunction.ListEval, [ (SqlExpressions.listValue [ v.Expr ] v.Type).Expr; inner ], LogicalType.ListOf t)
            ScalarExpr.Function(ScalarFunction.ListGet, [ made; ScalarExpr.Literal(LiteralValue.Int64 0L) ], t)

    let private typeNamed (binder: SqlBinder) (written: SqlTypeName) : LogicalType =
        match SqlTypes.ofTypeName written with
        | Some t -> t
        | None -> SqlExpressions.fail binder written.Span $"Unknown type {(SqlTypes.unknownName written).Name}" (Some $"Types: {SqlTypes.names}, and lists of them (INTEGER[]).")

    /// The function a text defines, which calls those of `catalog`; that has none of its name. Fails with SqlException where its body is no expression of its parameters.
    let private ofDefinition (catalog: ISqlCatalog) (text: string) (definition: SqlFunctionDefinition) : SqlFunction =
        let where = "in the body of a function"
        let columns (types: LogicalType list) =
            List.mapi2 (fun i (name: SqlIdentifier, _) t -> { Name = name.Text; Internal = $"{i} of {definition.Name.Text}"; Type = t; Field = None; Unqualified = true }) definition.Parameters types
        let binderOf (columns: SqlColumn list) (known: Map<string, ScalarExpr>) : SqlBinder =
            { Text = text
              Zone = catalog.TimeZone
              Catalog = catalog
              Once = None
              Scope = { SqlScope.Empty with Relations = [ { Name = None; Columns = columns; IsItem = false } ] }
              Known = known
              Aggregates = SqlAggregates.Refused where
              WindowsRefused = Some where
              Unnests = SqlUnnests.Refused where
              Subquery = fun binder query -> SqlExpressions.fail binder query.Span $"Subqueries are not allowed {where}" None
              NextScope = fun () -> failwith "[Samidare Bug] A subquery in the body of a function."
              WindowRefusal = fun _ -> None }
        let unbound = binderOf (columns [ for _ in definition.Parameters -> LogicalTypes.Null ]) Map.empty
        let types = definition.Parameters |> List.map (snd >> Option.map (typeNamed unbound))
        let returns = definition.Returns |> Option.map (typeNamed unbound)
        SqlExpressions.checkBody definition.Name.Text unbound definition.Body
        /// The body's value of parameters of these types, some of them known.
        let bound (columns: SqlColumn list) (known: Map<string, ScalarExpr>) : SqlValue =
            let binder = binderOf columns known
            let v = SqlExpressions.bind binder definition.Body
            match returns with
            | Some t -> SqlExpressions.typedValue binder definition.Body.Span $"what {definition.Name.Text}() returns" t v
            | None -> v
        // (Of parameters without a type nothing more is known before a call.)
        if types |> List.forall Option.isSome then bound (columns (List.map Option.get types)) Map.empty |> ignore
        { Parameters = types |> List.map (fun t -> { Type = t; Names = None })
          Scans = false
          // Bound for each call: what is written once in the body and is another value each time (random()) is one of each call's own.
          Call =
            fun arguments ->
                try
                    let given =
                        List.map2 (fun (expr, t) declared ->
                            let v: SqlValue = { Expr = expr; Type = t }
                            match declared with
                            | Some declared -> SqlExpressions.typedValue unbound definition.Name.Span "an argument" declared v
                            | None -> v) arguments types
                    let columns = columns (given |> List.map _.Type)
                    let values = List.map2 (fun (c: SqlColumn) (v: SqlValue) -> c.Internal, v) columns given
                    // A literal is seen as one: the digits of round(x, digits), a format.
                    let known, computed = values |> List.partition (fun (_, v) -> v.Expr.IsLiteral)
                    let exprs (values: (string * SqlValue) list) = values |> List.map (fun (name, v) -> name, v.Expr) |> Map.ofList
                    let v = bound columns (exprs known)
                    // (Equal expressions of a row are worked out once; those of an item are for each item.)
                    let readOfItems = if SqlTypes.isNull v.Type then Set.empty else ScalarExprOps.elementsReadOfRow v.Expr
                    let once, others = computed |> List.partition (fun (name, v) -> readOfItems.Contains name && ScalarExprOps.containsCallback v.Expr)
                    Ok(putOnce v.Type once (exprs others) v.Expr, v.Type)
                with :? SqlException as refused ->
                    Error($"has no value for these arguments, by {text.Substring(refused.Span.Start, refused.Span.Length)} in its body: {refused.Reason}", refused.Suggestion) }

    /// Runs `CREATE FUNCTION` or `DROP FUNCTION`; the catalog is as it was where that fails.
    let run (catalog: SqlCatalog) (text: string) (statement: SqlStatement) : unit =
        let fail (name: SqlIdentifier) reason hint = raise (SqlException(reason, text, name.Span, Some hint))
        match statement with
        | SqlStatement.CreateFunction definition ->
            let name = definition.Name
            if SqlExpressions.isOwnName name.Text then fail name $"SQL has a '{name.Text}' of its own, which no other hides" "Give the function another name."
            if not definition.Replaces && ((catalog :> ISqlCatalog).FindFunction name.Text).IsSome then
                fail name $"The catalog has a function '{name.Text}' (case does not tell names apart, nor do parameters)" "CREATE OR REPLACE FUNCTION puts this one in its place."
            catalog.ReplaceFunction(name.Text, ofDefinition (catalog.FunctionsBeside name.Text) text definition)
        | SqlStatement.DropFunction(name, ifExists) ->
            if not (catalog.UnregisterFunction name.Text) && not ifExists then
                let near = SqlNames.suggest name.Text (catalog :> ISqlCatalog).FunctionNames
                fail name $"The catalog has no function '{name.Text}'" (match near with Some near -> $"Did you mean {near}?" | None -> "DROP FUNCTION IF EXISTS takes one away where there is one.")
        | SqlStatement.Copy _ -> failwith "[Samidare Bug] COPY defines nothing."
