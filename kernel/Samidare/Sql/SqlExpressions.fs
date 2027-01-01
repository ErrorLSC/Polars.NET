namespace Kaminari.Samidare.Sql

open System
open System.Globalization
open System.Text
open System.Text.RegularExpressions
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Text

/// Binds expressions (sql-frontend design, S2): names to columns, SQL's types and functions to the IR's. What needs no expression bound inside it stands in the files before this one.
module internal SqlExpressions =
    open SqlBinding
    open SqlCalls
    open SqlConversions
    open SqlTimes
    open SqlOperators
    open SqlTexts
    open SqlNested
    open SqlScalarCalls

    /// The functions of values that need no more than their arguments bound, by what they are of.
    let private valueFunctions: (Set<string> * (SqlScalarCall -> SqlValue)) list =
        [ SqlValueFunctions.names, SqlValueFunctions.bind
          SqlNumberFunctions.names, SqlNumberFunctions.bind
          SqlTextFunctions.names, SqlTextFunctions.bind
          SqlTimeFunctions.names, SqlTimeFunctions.bind
          SqlJsonFunctions.names, SqlJsonFunctions.bind
          SqlMapFunctions.names, SqlMapFunctions.bind
          SqlListFunctions.names, SqlListFunctions.bind ]

    /// Those bound here, whose arguments are bound in ways of their own.
    let private scalarNames =
        Set.unionMany (vectorNames :: List.map fst valueFunctions)
        + set [ "array_apply"; "array_filter"; "array_transform"; "array_zip"; "grouping"; "if"; "iif"; "list_apply"; "list_filter"; "list_transform"; "list_zip"
                "unnest"; "add"; "subtract"; "multiply"; "date_add"; "like_escape"; "not_like_escape"; "ilike_escape"; "not_ilike_escape"; "constant_or_null"
                "array_extract"; "list_extract"; "list_element"; "list_value"; "array_value"; "ago" ]
        + set otherNames.Keys

    /// The names of SQL's own functions.
    let private ownNames = Set.unionMany [ aggregateNames; rankNames; navigationNames; distributionNames; scalarNames ]

    /// Whether a name, in any case, is one SQL has itself: of a function, or a word that stands for something else in front of a parenthesis.
    let isOwnName (name: string) =
        ownNames.Contains(name.ToLowerInvariant()) || itemNames.Contains(name.ToLowerInvariant()) || SqlParser.ownFunctions.Contains name || SqlParser.fileFunctions.Contains name || SqlLexer.isReserved name

    /// The most nodes an expression may have. Some forms write an operand twice (nullif(x, y) is NULL where x is y, else x): of thirty within one another a text of
    /// a line is a billion nodes.
    [<Literal>]
    let private MostNodes = 250_000L

    let rec bind (binder: SqlBinder) (e: SqlExpr) : SqlValue =
        match binder.Once with
        | None -> bindSized binder e
        | Some once ->
            let known = once.In binder.Scope
            match known.TryGetValue e with
            | true, value -> value
            | _ ->
                let value = bindSized binder e
                known.[e] <- value
                value

    and private bindSized (binder: SqlBinder) (e: SqlExpr) : SqlValue =
        let bound = bindAsWritten binder e
        if ScalarExprOps.sizeOf bound.Expr > MostNodes then
            fail binder e.Span "This expression is too large: written out, its operands stand in it many times over" (Some "Name a part of it in a query in FROM, and use that column: SELECT ... FROM (SELECT ... AS part FROM t).")
        bound

    and private bindAsWritten (binder: SqlBinder) (e: SqlExpr) : SqlValue =
        Depth.check ()
        let reached = match e.Kind with SqlExprKind.Column name -> Some(name, SqlNames.reach binder.Scope name) | _ -> None
        match reached with
        | Some(name, SqlResolution.NotFound _) when isClock name -> bindColumn binder e.Span name
        | Some(name, SqlResolution.Found(column, subqueries, (_ :: _ as fields))) -> fieldsOfColumn binder e name column subqueries fields
        | _ ->
        match binder.Aggregates with
        | SqlAggregates.Grouped grouping when not (containsAggregateIn grouping.Once.Aggregates e) && not (holdsWindowOrSubquery grouping.Once.Others e) ->
            // Over groups: an expression equal to a grouping key is that key's column.
            // (An item of a list is no key, and the list is to be read of the groups: it is not unnested here.)
            let ungrouped = { binder with Once = Some grouping.Once; Aggregates = SqlAggregates.Refused ""; Unnests = SqlUnnests.Items(fun list -> value (ScalarExpr.Column "unnest()") (unnestedItem binder e.Span list)) }
            let asInput = bind ungrouped e
            match grouping.Keys |> List.tryFind (fun (key, _) -> key = asInput.Expr) with
            | Some(_, grouped) -> grouped
            | None ->
                match e.Kind with
                | SqlExprKind.Column name when not (isOuter binder name || isItem binder name) && (rowFields binder e).IsNone -> notGrouped binder e.Span name
                | _ -> bindNode binder e
        | _ -> bindNode binder e

    /// The column a name leads to, and the fields read of the struct it holds (`s.a.b`), one by one. Over groups each is a grouping key, or read of
    /// what is one (`GROUP BY s` has every field of s).
    and private fieldsOfColumn (binder: SqlBinder) (e: SqlExpr) (name: SqlName) (column: SqlColumn) (subqueries: int list) (fields: SqlIdentifier list) : SqlValue =
        let read = List.fold (fieldRead binder e.Span)
        let whole = columnValue binder column subqueries
        match binder.Aggregates with
        | SqlAggregates.Grouped grouping when subqueries.IsEmpty && not (isItem binder name) ->
            let keyOf (count: int) =
                let part = read whole (List.take count fields)
                grouping.Keys |> List.tryFind (fun (key, _) -> key = part.Expr) |> Option.map (fun (_, key) -> read key (List.skip count fields))
            match [ fields.Length .. -1 .. 0 ] |> List.tryPick keyOf with
            | Some key -> key
            | None -> notGrouped binder e.Span name
        | _ -> read whole fields

    and private notGrouped (binder: SqlBinder) (span: SqlSpan) (name: SqlName) : SqlValue =
        let shown = name |> List.map (fun p -> p.Text) |> String.concat "."
        fail binder span $"The column {shown} must appear in GROUP BY or be used in an aggregate function" None

    // The row is that of the last query reached, which holds the last of the subqueries gone through.
    and private columnValue (binder: SqlBinder) (column: SqlColumn) (subqueries: int list) : SqlValue =
        match subqueries, column.Field with
        | [], None -> value (binder.Known |> Map.tryFind column.Internal |> Option.defaultValue (ScalarExpr.Column column.Internal)) column.Type
        | [], Some field -> value (fieldOf (ScalarExpr.Column column.Internal) (field, column.Type)) column.Type
        // (A column that is a field is an item's: a subquery that reads one is refused.)
        | _ -> value (ScalarExpr.OuterColumn(List.last subqueries, column.Internal, column.Type)) column.Type

    /// Whether a column name reaches a column of a query around this one (constant over this query's groups).
    and private isOuter (binder: SqlBinder) (name: SqlName) =
        match SqlNames.reach binder.Scope name with
        | SqlResolution.Found(_, _ :: _, _) -> true
        | _ -> false

    /// Whether a column name is that of the item a function of a list's items is worked out for.
    and private isItem (binder: SqlBinder) (name: SqlName) =
        match SqlNames.reach binder.Scope name with
        | SqlResolution.Found({ Internal = ScalarExprOps.Element _ }, [], _) -> true
        | _ -> false

    /// A subquery bound where the query around gives groups (SELECT, HAVING and ORDER BY of a grouping query, outside
    /// an aggregate's arguments): the row it is evaluated for is a group's, so a column it reads of the query around is
    /// a grouping key, read as the key's column; any other column is neither grouped nor aggregated.
    and private subqueryOf (binder: SqlBinder) (query: SqlQuery) : SqlSubquery =
        let sub = binder.Subquery binder query
        match binder.Aggregates with
        | SqlAggregates.Grouped grouping ->
            let shown (name: string) =
                binder.Scope.Relations
                |> List.tryPick (fun r ->
                    r.Columns
                    |> List.tryFind (fun c -> c.Internal = name)
                    |> Option.map (fun c -> SqlNames.qualified r c))
                |> Option.defaultValue name
            let replace (name: string) (_: LogicalType) =
                match grouping.Keys |> List.tryFind (fun (key, _) -> key = ScalarExpr.Column name) with
                | Some(_, { Expr = ScalarExpr.Column keyColumn; Type = t }) -> ScalarExpr.OuterColumn(sub.Scope, keyColumn, t)
                | _ -> fail binder query.Span $"The subquery reads {shown name}, which must appear in GROUP BY or be used in an aggregate function" None
            { sub with Plan = LogicalPlanOps.mapOuterColumns sub.Scope replace sub.Plan }
        | SqlAggregates.Refused _ -> sub

    /// The columns of the row an expression is, the name of a table alone, `list(s)` of `FROM sales s`; None for another. (A column of the name comes first.)
    and private rowFields (binder: SqlBinder) (e: SqlExpr) : (SqlIdentifier * SqlExpr) list option =
        match e.Kind with
        | SqlExprKind.Column [ name ] when (SqlNames.resolve binder.Scope [ name ]).IsNotFound && not (isClock [ name ]) ->
            SqlNames.rowOf binder.Scope name
            |> Option.map (fun row ->
                [ for c in row.Columns do
                      let field = { Text = c.Name; Quoted = true; Span = e.Span }
                      field, { e with Kind = SqlExprKind.Column((row.Path |> List.map (fun part -> { part with Quoted = true; Span = e.Span })) @ [ field ]) } ])
        | _ -> None

    and private bindNode (binder: SqlBinder) (e: SqlExpr) : SqlValue =
        match rowFields binder e with
        | Some fields -> bindNode binder { e with Kind = SqlExprKind.StructLiteral fields }
        | None ->
        let span = e.Span
        let row (e: SqlExpr) = match e.Kind with SqlExprKind.Row items -> Some items | _ -> None
        /// The items of two rows that are compared, side by side.
        let paired (left: SqlExpr) (right: SqlExpr) =
            match row left, row right with
            | Some a, Some b when a.Length = b.Length -> List.zip a b
            | Some a, Some b -> fail binder span $"A row of {a.Length} values is compared with one of {b.Length}" None
            | _, other ->
                let single = if other.IsNone then right else left
                fail binder single.Span "A row of values is compared with a row of as many" (Some "Write (a, b) = (1, 2), or (a, b) IN ((1, 2), (3, 4)).")
        let node (kind: SqlExprKind) = { Kind = kind; Span = span }
        let binary (op: SqlBinaryOp) (a: SqlExpr) (b: SqlExpr) = node (SqlExprKind.Binary(op, a, b))
        match e.Kind with
        // Rows of values, item by item as ISO SQL has it: equal where all are, less by the first that differs; NULL where a NULL leaves it open.
        | SqlExprKind.Binary((SqlBinaryOp.Eq | SqlBinaryOp.NotEq | SqlBinaryOp.Lt | SqlBinaryOp.LtEq | SqlBinaryOp.Gt | SqlBinaryOp.GtEq) as op, left, right) when (row left).IsSome || (row right).IsSome ->
            let pairs = paired left right
            let compared =
                match op with
                | SqlBinaryOp.Eq -> pairs |> List.map (fun (a, b) -> binary op a b) |> List.reduce (binary SqlBinaryOp.And)
                | SqlBinaryOp.NotEq -> pairs |> List.map (fun (a, b) -> binary op a b) |> List.reduce (binary SqlBinaryOp.Or)
                | _ ->
                    let strict = if op = SqlBinaryOp.Lt || op = SqlBinaryOp.LtEq then SqlBinaryOp.Lt else SqlBinaryOp.Gt
                    let rec from (pairs: (SqlExpr * SqlExpr) list) =
                        match pairs with
                        | [ (a, b) ] -> binary op a b
                        | (a, b) :: rest -> binary SqlBinaryOp.Or (binary strict a b) (binary SqlBinaryOp.And (binary SqlBinaryOp.Eq a b) (from rest))
                        | [] -> invalidOp "row"
                    from pairs
            bind binder compared
        | SqlExprKind.IsDistinctFrom(left, right, negated) when (row left).IsSome || (row right).IsSome ->
            paired left right
            |> List.map (fun (a, b) -> node (SqlExprKind.IsDistinctFrom(a, b, negated)))
            |> List.reduce (binary (if negated then SqlBinaryOp.And else SqlBinaryOp.Or))
            |> bind binder
        | SqlExprKind.Between(operand, low, high, negated) when (row operand).IsSome ->
            let between = binary SqlBinaryOp.And (binary SqlBinaryOp.GtEq operand low) (binary SqlBinaryOp.LtEq operand high)
            bind binder (if negated then node (SqlExprKind.Unary(SqlUnaryOp.Not, between)) else between)
        | SqlExprKind.InList(operand, items, negated) when items |> List.exists (fun i -> i.Kind.IsListParameter) ->
            match items |> List.collect itemsOf with
            // (Of no values none is it, whatever it is, a NULL too: as of a query without rows.)
            | [] ->
                match operand.Kind with
                | SqlExprKind.Row parts -> parts |> List.iter (bind binder >> ignore)
                | _ -> bind binder operand |> ignore
                boolLit negated
            | items -> bind binder (node (SqlExprKind.InList(operand, items, negated)))
        | SqlExprKind.InList(operand, items, negated) when (row operand).IsSome ->
            let found = items |> List.map (fun item -> { Kind = SqlExprKind.Binary(SqlBinaryOp.Eq, operand, item); Span = item.Span }) |> List.reduce (binary SqlBinaryOp.Or)
            bind binder (if negated then node (SqlExprKind.Unary(SqlUnaryOp.Not, found)) else found)
        | SqlExprKind.InSubquery({ Kind = SqlExprKind.Row items }, query, negated) -> rowInSubquery binder span items query negated
        | SqlExprKind.Row _ -> fail binder span "A row of values is compared with another or looked up by IN; it is no value of its own" (Some "For a struct of them write {'a': ..., 'b': ...}, for a list [..., ...].")
        | SqlExprKind.AllColumns -> fail binder span "ALL stands alone in ORDER BY" None
        | SqlExprKind.Literal literal ->
            match literal with
            | SqlLiteral.Integer _
            | SqlLiteral.Decimal _
            | SqlLiteral.Float _ -> numberLiteral binder span literal
            | SqlLiteral.String s -> value (lit (LiteralValue.String s)) LogicalTypes.String
            | SqlLiteral.Boolean b -> boolLit b
            | SqlLiteral.Null -> nullOf LogicalTypes.Null
            | SqlLiteral.Typed("DATE", text) -> value (lit (parseTemporal binder span text LogicalTypes.Date)) LogicalTypes.Date
            | SqlLiteral.Typed("TIMESTAMPTZ", text) -> value (lit (parseTemporal binder span text LogicalTypes.DatetimeUtc)) LogicalTypes.DatetimeUtc
            | SqlLiteral.Typed("UUID", text) -> value (lit (parseTemporal binder span text LogicalTypes.Uuid)) LogicalTypes.Uuid
            | SqlLiteral.Typed("TIME", text) -> value (lit (parseTemporal binder span text LogicalTypes.Time)) LogicalTypes.Time
            | SqlLiteral.Typed("TIMESTAMP", text) -> value (lit (parseTemporal binder span text LogicalTypes.Datetime)) LogicalTypes.Datetime
            | SqlLiteral.Typed(typeName, _) -> fail binder span $"{typeName} literals are not supported" None
            // Spark's own syntax (SparkExpression texts are bound by SparkExpressions).
            | SqlLiteral.Suffixed _ -> fail binder span "Typed number suffixes are Spark's, not SQL's" None
            | SqlLiteral.Interval(text, unit) -> intervalOf binder span text unit
            | SqlLiteral.Parameter(_, LiteralValue.Decimal m) ->
                // (As the same number written in the text.)
                let digits = Decimal.Truncate(abs m).ToString(CultureInfo.InvariantCulture).TrimStart('0').Length
                let t = SqlTypes.decimal (max 1 (digits + int m.Scale), int m.Scale)
                value (ScalarExpr.Cast(lit (LiteralValue.Decimal m), t, false)) t
            | SqlLiteral.Parameter(_, given) -> value (lit given) given.DataType
            // (The plan has no literal of bytes: those its digits say.)
            | SqlLiteral.Bytes(_, bytes) -> value (ScalarExpr.Function(ScalarFunction.HexDecode, [ lit (LiteralValue.String(Convert.ToHexString bytes)) ], LogicalTypes.Binary)) LogicalTypes.Binary

        | SqlExprKind.Column name -> bindColumn binder span name

        | SqlExprKind.Unary(SqlUnaryOp.Not, operand) ->
            let v = expectBoolean binder operand.Span "The operand of NOT" (bind binder operand)
            value (ScalarExpr.Unary(UnaryOp.Not, v.Expr)) LogicalTypes.Boolean
        | SqlExprKind.Unary(SqlUnaryOp.Negate, operand) ->
            let v = bind binder operand
            match v.Expr with
            | ScalarExpr.Literal(LiteralValue.TimeSpan by) -> value (lit (LiteralValue.TimeSpan(-by))) v.Type
            | CalendarInterval(months, time) -> calendarInterval -months (-time)
            | _ ->
            expectNumeric binder operand.Span "Negation" v
            match v.Expr with
            | ScalarExpr.Literal(LiteralValue.Int32 n) when n <> Int32.MinValue -> value (lit (LiteralValue.Int32 -n)) v.Type
            | ScalarExpr.Literal(LiteralValue.Int64 n) when n <> Int64.MinValue -> value (lit (LiteralValue.Int64 -n)) v.Type
            | ScalarExpr.Literal(LiteralValue.Float64 x) -> value (lit (LiteralValue.Float64 -x)) v.Type
            | ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.Decimal m), t, strict) -> value (ScalarExpr.Cast(lit (LiteralValue.Decimal -m), t, strict)) v.Type
            // (Of an unsigned integer it is a signed one.)
            | _ when SqlTypes.isUnsigned v.Type -> numeric binder SqlBinaryOp.Subtract "-" (value (lit (LiteralValue.Int32 0)) LogicalTypes.Int32) v span operand.Span
            | _ -> value (ScalarExpr.Unary(UnaryOp.Negate, v.Expr)) v.Type
        | SqlExprKind.Unary(SqlUnaryOp.Plus, operand) ->
            let v = bind binder operand
            expectNumeric binder operand.Span "Unary +" v
            v
        | SqlExprKind.Unary(SqlUnaryOp.BitNot, operand) ->
            // Every bit the other way: -x - 1 of a signed integer, the type's greatest value less x of an unsigned one.
            let v = bind binder operand
            match SqlTypes.classify v.Type with
            | SqlTypeClass.Null -> nullOf LogicalTypes.Null
            | SqlTypeClass.Integer(width, signed) ->
                let ones =
                    match width, signed with
                    | _, true -> ScalarExpr.Cast(lit (LiteralValue.Int32 -1), v.Type, false)
                    | 8, _ -> lit (LiteralValue.UInt8 Byte.MaxValue)
                    | 16, _ -> lit (LiteralValue.UInt16 UInt16.MaxValue)
                    | 32, _ -> lit (LiteralValue.UInt32 UInt32.MaxValue)
                    | _ -> lit (LiteralValue.UInt64 UInt64.MaxValue)
                value (ScalarExpr.Binary(BinaryOp.Xor, v.Expr, ones)) v.Type
            | _ -> notOfBits binder operand.Span "~" v

        | SqlExprKind.Binary((SqlBinaryOp.And | SqlBinaryOp.Or) as op, left, right) ->
            // A union case's ToString goes through reflection: name the operator directly.
            let what = if op = SqlBinaryOp.And then "An operand of AND" else "An operand of OR"
            let side (x: SqlExpr) = expectBoolean binder x.Span what (bind binder x)
            let l, r = side left, side right
            value (ScalarExpr.Binary((if op = SqlBinaryOp.And then BinaryOp.And else BinaryOp.Or), l.Expr, r.Expr)) LogicalTypes.Boolean

        | SqlExprKind.Binary((SqlBinaryOp.Eq | SqlBinaryOp.NotEq | SqlBinaryOp.Lt | SqlBinaryOp.LtEq | SqlBinaryOp.Gt | SqlBinaryOp.GtEq) as op, left, right) ->
            let l, r, common = unify binder span "compare" (bind binder left) (bind binder right)
            if op <> SqlBinaryOp.Eq && op <> SqlBinaryOp.NotEq then expectOrdered binder span "A comparison by <, <=, > or >=" common
            let irOp =
                match op with
                | SqlBinaryOp.Eq -> BinaryOp.Eq
                | SqlBinaryOp.NotEq -> BinaryOp.NotEq
                | SqlBinaryOp.Lt -> BinaryOp.Lt
                | SqlBinaryOp.LtEq -> BinaryOp.LtEq
                | SqlBinaryOp.Gt -> BinaryOp.Gt
                | _ -> BinaryOp.GtEq
            value (ScalarExpr.Binary(irOp, l.Expr, r.Expr)) LogicalTypes.Boolean

        | SqlExprKind.Binary(SqlBinaryOp.Concat, left, right) ->
            // (a || b || c is one concatenation of three: each is looked at for NULL once.)
            let rec operands (e: SqlExpr) (behind: SqlExpr list) =
                Depth.check ()
                match e.Kind with
                | SqlExprKind.Binary(SqlBinaryOp.Concat, a, b) -> operands a (operands b behind)
                | _ -> e :: behind
            let written = operands e []
            let values = if written.Length > 2 then written |> List.map (fun o -> match o.Kind with SqlExprKind.ArrayLiteral _ -> None | _ -> Some(bind binder o)) else []
            if not values.IsEmpty && values |> List.forall (function Some v -> hasText v | None -> false) then
                let texts = List.map2 (fun o (v: SqlValue option) -> (asText binder o v.Value).Expr) written values
                joinedTexts texts
            else
            let lv, rv = match bindTogether binder "concatenate" [ left; right ] with [ l; r ] -> l, r | _ -> invalidOp "||"
            match SqlTypes.classify lv.Type, SqlTypes.classify rv.Type with
            // Of lists: the items of the first and behind them those of the second; NULL when either is.
            | SqlTypeClass.List _, _
            | _, SqlTypeClass.List _ -> listsConcatenated binder span [ left.Span, lv; right.Span, rv ]
            | _ ->
                let l, r = asText binder left lv, asText binder right rv
                // SQL's || is null when an operand is (the IR's StringConcat reads null as the empty string).
                let anyNull = ScalarExpr.Binary(BinaryOp.Or, ScalarExpr.Unary(UnaryOp.IsNull, l.Expr), ScalarExpr.Unary(UnaryOp.IsNull, r.Expr))
                value (ScalarExpr.Conditional(anyNull, lit (LiteralValue.Null LogicalTypes.String), ScalarExpr.Binary(BinaryOp.StringConcat, l.Expr, r.Expr))) LogicalTypes.String

        | SqlExprKind.Binary((SqlBinaryOp.Distance | SqlBinaryOp.CosineDistance) as op, left, right) ->
            if op = SqlBinaryOp.Distance then ofVectors binder "<->" "distance" [ left; right ] else ofVectors binder "<=>" "cosine_distance" [ left; right ]

        | SqlExprKind.Binary(SqlBinaryOp.Power, left, right) ->
            let call = { Name = [ { Text = "pow"; Quoted = false; Span = span } ]; Distinct = false; Star = false; Arguments = [ left; right ]; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }
            scalarFunction binder span "pow" call
        | SqlExprKind.Binary((SqlBinaryOp.BitAnd | SqlBinaryOp.BitOr) as op, left, right) ->
            let shown, irOp = if op = SqlBinaryOp.BitAnd then "&", BinaryOp.BitAnd else "|", BinaryOp.BitOr
            ofBits binder span shown irOp (bind binder left) (bind binder right) left.Span right.Span
        | SqlExprKind.Binary((SqlBinaryOp.ShiftLeft | SqlBinaryOp.ShiftRight) as op, left, right) ->
            shifted binder (op = SqlBinaryOp.ShiftLeft) (bind binder left) (bind binder right) left.Span right.Span

        | SqlExprKind.Binary(op, left, right) ->
            // (UTC's clocks have no day of another length than 24 hours.)
            let written (e: SqlExpr) =
                if binder.Zone = "UTC" then None
                else writtenInterval binder e |> Option.filter (fun (i, times) -> i.Days <> 0L && (times.IsNone || not i.IsOfMonths))
            match op, written left, written right with
            | (SqlBinaryOp.Add | SqlBinaryOp.Subtract), _, Some(interval, times) ->
                let at = bind binder left
                if SqlTypes.classify at.Type = SqlTypeClass.Instant then movedByClocks binder at interval times (op = SqlBinaryOp.Subtract)
                else arithmetic binder span op at (bind binder right) left.Span right.Span
            | SqlBinaryOp.Add, Some(interval, times), _ ->
                let at = bind binder right
                if SqlTypes.classify at.Type = SqlTypeClass.Instant then movedByClocks binder at interval times false
                else arithmetic binder span op (bind binder left) at left.Span right.Span
            | _ -> arithmetic binder span op (bind binder left) (bind binder right) left.Span right.Span

        | SqlExprKind.IsNull(operand, negated) ->
            let v = bind binder operand
            value (ScalarExpr.Unary((if negated then UnaryOp.IsNotNull else UnaryOp.IsNull), v.Expr)) LogicalTypes.Boolean

        | SqlExprKind.IsDistinctFrom(left, right, negated) ->
            let l, r, _ = unify binder span "compare" (bind binder left) (bind binder right)
            match l.Expr, r.Expr with
            | tested, ScalarExpr.Literal(LiteralValue.Null _)
            | ScalarExpr.Literal(LiteralValue.Null _), tested -> value (ScalarExpr.Unary((if negated then UnaryOp.IsNull else UnaryOp.IsNotNull), tested)) LogicalTypes.Boolean
            | _ -> value (ScalarExpr.Binary((if negated then BinaryOp.EqMissing else BinaryOp.NotEqMissing), l.Expr, r.Expr)) LogicalTypes.Boolean

        | SqlExprKind.Between(operand, low, high, negated) ->
            let x = bind binder operand
            let values, common = unifyAll binder [ operand.Span; low.Span; high.Span ] "compare" [ x; bind binder low; bind binder high ]
            expectOrdered binder span "BETWEEN" common
            let x, lo, hi = values.[0], values.[1], values.[2]
            let between = ScalarExpr.Binary(BinaryOp.And, ScalarExpr.Binary(BinaryOp.GtEq, x.Expr, lo.Expr), ScalarExpr.Binary(BinaryOp.LtEq, x.Expr, hi.Expr))
            value (if negated then ScalarExpr.Unary(UnaryOp.Not, between) else between) LogicalTypes.Boolean

        | SqlExprKind.InList(operand, items, negated) ->
            let operandValue = bind binder operand
            let values, common = unifyAll binder (operand.Span :: (items |> List.map (fun i -> i.Span))) "compare" (operandValue :: (items |> List.map (bind binder)))
            // (Among decimals a number written out is that number whatever type it has: the values stay as they are, and theirs is none to be cast to.)
            let isDecimal t = match SqlTypes.classify t with SqlTypeClass.Decimal _ -> true | _ -> false
            let ofDecimals = isDecimal common
            let literals =
                values.Tail
                |> List.choose (fun v ->
                    match v.Expr with
                    | ScalarExpr.Literal l -> Some l
                    | ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.Decimal _ as l), _, _) when ofDecimals -> Some l
                    | _ -> None)
            let x, items = (if ofDecimals && isDecimal operandValue.Type && literals.Length = values.Tail.Length then operandValue else values.Head), values.Tail
            if literals.Length = items.Length then
                value (ScalarExpr.InList(x.Expr, InListSource.Literals literals, negated, false)) LogicalTypes.Boolean
            else
                let any = items |> List.map (fun v -> ScalarExpr.Binary(BinaryOp.Eq, x.Expr, v.Expr)) |> List.reduce (fun a b -> ScalarExpr.Binary(BinaryOp.Or, a, b))
                value (if negated then ScalarExpr.Unary(UnaryOp.Not, any) else any) LogicalTypes.Boolean

        | SqlExprKind.InSubquery(operand, query, negated) ->
            let x = bind binder operand
            let sub = subqueryOf binder query
            match sub.Columns with
            | [ (column, t) ] ->
                let common =
                    match SqlTypes.common x.Type t with
                    | Some c -> c
                    | None -> fail binder span $"Cannot compare {SqlTypes.display x.Type} with the subquery's {SqlTypes.display t}" (SqlTypes.nestedAdvice x.Type t)
                let x = convert binder operand.Span x common
                let plan =
                    if t.Display = common.Display then sub.Plan
                    else LogicalPlan.Project(sub.Plan, [ column, widen binder.Zone t common (ScalarExpr.Column column) ])
                let test = ScalarExpr.Subquery(sub.Scope, plan, SubqueryKind.In(x.Expr, false))
                value (if negated then ScalarExpr.Unary(UnaryOp.Not, test) else test) LogicalTypes.Boolean
            | columns -> fail binder query.Span $"The subquery of IN must give one column, not {columns.Length}" None

        | SqlExprKind.Quantified(operand, SqlBinaryOp.Eq, false, query) -> bindNode binder { e with Kind = SqlExprKind.InSubquery(operand, query, false) }
        | SqlExprKind.Quantified(operand, SqlBinaryOp.NotEq, true, query) -> bindNode binder { e with Kind = SqlExprKind.InSubquery(operand, query, true) }
        | SqlExprKind.Quantified(operand, op, all, query) -> quantified binder span operand op all query

        | SqlExprKind.Exists query ->
            let sub = subqueryOf binder query
            value (ScalarExpr.Subquery(sub.Scope, sub.Plan, SubqueryKind.Exists)) LogicalTypes.Boolean

        | SqlExprKind.ScalarSubquery query ->
            let sub = subqueryOf binder query
            match sub.Columns with
            | [ (_, t) ] -> value (ScalarExpr.Subquery(sub.Scope, sub.Plan, SubqueryKind.Scalar)) t
            | columns -> fail binder query.Span $"A subquery used as a value must give one column, not {columns.Length}" None

        | SqlExprKind.Like(operand, pattern, escape, negated) -> like binder span operand pattern escape negated false
        | SqlExprKind.ILike(operand, pattern, escape, negated) -> like binder span operand pattern escape negated true
        | SqlExprKind.RLike _ -> fail binder span "RLIKE is Spark's, not SQL's" None

        | SqlExprKind.Case(operand, whens, otherwise) ->
            let tests =
                match operand with
                | Some o ->
                    let subject = bind binder o
                    whens
                    |> List.map (fun (w, _) ->
                        let l, r, _ = unify binder w.Span "compare" subject (bind binder w)
                        value (ScalarExpr.Binary(BinaryOp.Eq, l.Expr, r.Expr)) LogicalTypes.Boolean)
                | None -> whens |> List.map (fun (w, _) -> expectBoolean binder w.Span "A WHEN condition" (bind binder w))
            let resultSpans = (whens |> List.map (fun (_, v) -> v.Span)) @ (otherwise |> Option.map (fun o -> [ o.Span ]) |> Option.defaultValue [ span ])
            let resultValues = bindTogether binder "combine CASE results of" ((whens |> List.map snd) @ Option.toList otherwise)
            let resultValues = if otherwise.IsNone then resultValues @ [ nullOf LogicalTypes.Null ] else resultValues
            let results, t = unifyAll binder resultSpans "combine CASE results of" resultValues
            let rec chain (tests: SqlValue list) (results: SqlValue list) =
                Depth.check ()
                match tests, results with
                | [], [ last ] -> last.Expr
                | test :: tests, result :: results -> ScalarExpr.Conditional(test.Expr, result.Expr, chain tests results)
                | _ -> invalidOp "CASE arms"
            value (chain tests results) t

        // A list written out, cast to a list type: each item cast to the item type (an empty one gets its type so).
        | SqlExprKind.Cast({ Kind = SqlExprKind.ArrayLiteral items }, ({ Name = "ARRAY"; Arguments = [ itemTypeName ] } as typeName), isTry) ->
            match SqlTypes.ofTypeName typeName with
            | Some listType ->
                let itemType = (LogicalTypes.tryItem listType).Value
                let cast (item: SqlExpr) = (bind binder { Kind = SqlExprKind.Cast(item, itemTypeName, isTry); Span = item.Span }).Expr
                match SqlTypes.fixedSize listType with
                | Some size when size <> items.Length && isTry -> nullOf listType
                | Some size when size <> items.Length ->
                    fail binder span $"A list of {items.Length} items is no {SqlTypes.display listType}, whose lists have {size}" (Some "TRY_CAST gives NULL there.")
                | Some _ -> value (ScalarExpr.Cast((listValue (items |> List.map cast) itemType).Expr, listType, true)) listType
                | None -> listValue (items |> List.map cast) itemType
            | None -> fail binder typeName.Span $"Unknown type {(SqlTypes.unknownName itemTypeName).Name}" (Some $"Types: {SqlTypes.names}, and lists of them (INTEGER[]).")

        // A struct written out, cast to a struct type: each field cast to that of its name.
        | SqlExprKind.Cast({ Kind = SqlExprKind.StructLiteral written }, ({ Name = "STRUCT"; Fields = _ :: _ } as typeName), isTry) when (SqlTypes.ofTypeName typeName).IsSome ->
            let names (a: SqlIdentifier) (b: SqlIdentifier) = String.Equals(a.Text, b.Text, StringComparison.OrdinalIgnoreCase)
            // (A field the type lacks is dropped, once it is found to be a value.)
            for name, v in written do
                if not (typeName.Fields |> List.exists (names name)) then bind binder v |> ignore
            if not (typeName.Fields |> List.exists (fun f -> written |> List.exists (fst >> names f))) then
                noFieldInCommon binder span (written |> List.map (fun (n, _) -> n.Text)) (typeName.Fields |> List.map (fun f -> f.Text))
            structValue (
                List.map2
                    (fun (f: SqlIdentifier) (fieldType: SqlTypeName) ->
                        match written |> List.tryFind (fst >> names f) with
                        | Some(_, v) -> f.Text, bind binder { Kind = SqlExprKind.Cast(v, fieldType, isTry); Span = v.Span }
                        | None -> f.Text, nullOf (SqlTypes.ofTypeName fieldType).Value)
                    typeName.Fields
                    typeName.Arguments)

        | SqlExprKind.Cast(operand, typeName, isTry) ->
            let target =
                match SqlTypes.ofTypeName typeName with
                | Some t -> t
                | None -> fail binder typeName.Span $"Unknown type {(SqlTypes.unknownName typeName).Name}" (Some $"Types: {SqlTypes.names}, and lists of them (INTEGER[], of 3 items each INTEGER[3]).")
            castTo binder span operand.Span (bind binder operand) target isTry

        | SqlExprKind.ToColumn(operand, target, column) ->
            let refuse span t = fail binder span $"A list is no {SqlTypes.display t}" None
            if isUntyped operand then typedAs refuse target operand
            else
                let v = bind binder operand
                try castTo binder operand.Span operand.Span v target false
                with :? SqlException as e -> fail binder e.Span $"{e.Reason}, the type of the column {column}" e.Suggestion

        | SqlExprKind.Extract(field, operand) ->
            let v = bind binder operand
            datePartOf binder span operand.Span "EXTRACT" field v

        | SqlExprKind.Function call -> bindCall binder span call
        | SqlExprKind.Subscript(target, key) ->
            let read = bind binder target
            match SqlTypes.classify read.Type with
            | _ when SqlTypes.isJson read.Type -> jsonRead binder "A subscript" JsonReading.Json target.Span read (Some(key.Span, bind binder key))
            | SqlTypeClass.String -> character binder read key.Span (bind binder key)
            | _ -> mapLookup binder span read key.Span (bind binder key)
        | SqlExprKind.Field(target, field) -> fieldRead binder span (bind binder target) field
        | SqlExprKind.StructLiteral fields -> structValue (fields |> List.map (fun (name, v) -> name.Text, bind binder v))
        | SqlExprKind.StructInsert(target, fields) ->
            let whole = bind binder target
            match SqlTypes.classify whole.Type with
            | SqlTypeClass.Struct had ->
                for name, _ in fields do
                    if had |> List.exists (fun (n, _) -> String.Equals(n, name.Text, StringComparison.OrdinalIgnoreCase)) then
                        fail binder name.Span $"The struct has a field {name.Text} already" None
                // (Of a NULL struct too it is a struct: its fields are NULL.)
                structValue ((had |> List.map (fun (n, t) -> n, value (fieldOf whole.Expr (n, t)) t)) @ (fields |> List.map (fun (name, v) -> name.Text, bind binder v)))
            | _ -> fail binder target.Span $"struct_insert() takes a struct, not {SqlTypes.display whole.Type}" None
        | SqlExprKind.Slice(target, low, high, step) ->
            let bound (e: SqlExpr option) = e |> Option.map (fun e -> e.Span, bind binder e)
            match step with
            | None -> slice binder span (bind binder target) (bound low) (bound high)
            | Some step -> steppedSlice binder span (bind binder target) (bound low) (bound high) (step.Span, bind binder step)
        | SqlExprKind.ListParameter list ->
            match itemsOf e with
            | items when items |> List.forall (fun i -> match i.Kind with SqlExprKind.Literal SqlLiteral.Null -> true | _ -> false) ->
                listValue (items |> List.map (fun _ -> lit (LiteralValue.Null list.ItemType))) list.ItemType
            | items -> bind binder (node (SqlExprKind.ArrayLiteral items))
        | SqlExprKind.ArrayLiteral [] -> fail binder span "An empty list has no item type" (Some "Give it one: CAST([] AS INTEGER[]).")
        | SqlExprKind.ArrayLiteral items ->
            let values, itemType = unifyAll binder (items |> List.map (fun i -> i.Span)) "combine list items of" (bindTogether binder "combine list items of" items)
            if SqlTypes.isNull itemType then fail binder span "A list of NULLs has no item type" (Some "Give it one: CAST([NULL] AS INTEGER[]).")
            listValue (values |> List.map (fun v -> v.Expr)) itemType
        | SqlExprKind.Series series ->
            // The numbers as a list: worked out of their indices.
            let numbers = seriesNumbers binder series (fun _ date -> date)
            let start = match numbers.Item with SqlSeriesItem.MonthsFrom start -> Some start | _ -> None
            if numbers.First :: numbers.Step :: Option.toList start |> List.exists ScalarExprOps.containsWindow then
                fail binder span $"A window function in {series.Name}() is not supported" (Some "Work it out in a query in FROM, and read its column.")
            let indices = ScalarExpr.Function(ScalarFunction.ListIndices, [ numbers.Count ], LogicalType.ListOf LogicalTypes.Int64)
            let within = ScalarExprOps.elementsFromWithin
            let number = { numbers with First = within numbers.First; Step = within numbers.Step; Item = (match start with Some start -> SqlSeriesItem.MonthsFrom(within start) | None -> numbers.Item) }
            let index = ScalarExpr.Column ""
            let listOf (item: ScalarExpr) (t: LogicalType) =
                let list = if item = index then indices else ScalarExpr.Function(ScalarFunction.ListEval, [ indices; item ], LogicalType.ListOf t)
                if LogicalPlanOps.subqueryReadsElement list then fail binder span "A subquery that reads the item is not supported: it is another one for each item of a list" (Some "Unnest the list, and join.")
                value list (LogicalType.ListOf t)
            match numbers.Item with
            | SqlSeriesItem.Number t -> castTo binder span span (listOf (number.At index) LogicalTypes.Int64) (LogicalType.ListOf t) false
            | _ -> listOf (number.ItemAt index) LogicalTypes.Date
        | SqlExprKind.Lambda _ ->
            fail binder span "A function of each item (x -> ...) is no value of its own" (Some "It is the second argument of list_transform(list, x -> ...) and list_filter(list, x -> ...).")
        | SqlExprKind.MapLiteral [] ->
            fail binder span "MAP {} has no key and value types" (Some "Give the map entries (MAP {'k': 1}), or read empty maps from a table.")
        | SqlExprKind.MapLiteral entries ->
            mapValue binder span (entries |> List.map (fun (k, v) -> (k.Span, bind binder k), (v.Span, bind binder v)))

    and private bindColumn (binder: SqlBinder) (span: SqlSpan) (name: SqlName) : SqlValue =
        let shown = name |> List.map (fun p -> p.Text) |> String.concat "."
        match SqlNames.reach binder.Scope name with
        | SqlResolution.Found(column, subqueries, _) -> columnValue binder column subqueries
        | SqlResolution.Ambiguous candidates ->
            let choices = String.Join(" or ", candidates)
            fail binder span $"The column name {shown} is ambiguous: it could be {choices}" (Some "Qualify it with its table's name or alias.")
        | SqlResolution.NoRelation qualifier ->
            let relations = binder.Scope.Relations |> List.choose (fun r -> r.Name |> Option.map (fun n -> n.Text))
            let hint = SqlNames.suggest qualifier relations |> Option.map (fun n -> $"Did you mean {n}?")
            fail binder span $"No table or alias named {qualifier} in this query" hint
        | SqlResolution.NoField(column, field) ->
            match SqlTypes.classify column.Type with
            | SqlTypeClass.Struct _ -> fieldRead binder span (columnValue binder column []) field
            | _ -> fail binder span $"{column.Name} is no table of this query and no struct, but a column of type {SqlTypes.display column.Type}: it has no {field.Text}" None
        // The clock, whose names stand without parentheses, where no column has one of them.
        | SqlResolution.NotFound _ when isClock name -> clock binder (name.Head.Text.ToLowerInvariant())
        | SqlResolution.NotFound inReach ->
            let last = (List.last name).Text
            let hint = SqlNames.suggest last inReach.Value |> Option.map (fun n -> $"Did you mean {n}?")
            fail binder span $"Unknown column {shown}" hint

    /// An instant moved by an interval written out that has days: by its months, then by its days as the query's clocks show them (noon stays noon where the clocks change
    /// between), at last by its hours and what is shorter, which pass.
    and private movedByClocks (binder: SqlBinder) (at: SqlValue) (interval: WrittenInterval) (times: SqlExpr option) (isBack: bool) : SqlValue =
        let sign = if isBack then -1L else 1L
        let fold (e: ScalarExpr) = KnownTimes.tryFold e |> Option.defaultValue e
        let by (time: ScalarExpr) (t: LogicalType) (length: TimeSpan) = fold (ScalarExpr.Function(ScalarFunction.DtOffsetBy, [ time; lit (LiteralValue.TimeSpan length) ], t))
        let shown = (local binder at).Expr
        let instant (shown: ScalarExpr) = fromZone binder.Zone LogicalTypes.Datetime shown
        match times with
        | None ->
            let months = int (sign * interval.Months)
            let moved = if months = 0 then shown else fold (ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ shown; lit (LiteralValue.Int32 months) ], LogicalTypes.Datetime))
            let moved = instant (by moved LogicalTypes.Datetime (TimeSpan.FromTicks(sign * interval.Days * TimeSpan.TicksPerDay)))
            value (if interval.Time = TimeSpan.Zero then moved else by moved LogicalTypes.DatetimeUtc (TimeSpan.FromTicks(sign * interval.Time.Ticks))) LogicalTypes.DatetimeUtc
        | Some times ->
            let n = whole binder times.Span "What an interval is multiplied by" (bind binder times)
            // `n` times a length, on the count of microseconds of a time.
            let later (time: ScalarExpr) (t: LogicalType) (length: int64) =
                let micros = ScalarExpr.Binary(BinaryOp.Multiply, n, lit (LiteralValue.Int64(sign * length / TimeSpan.TicksPerMicrosecond)))
                ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Add, ScalarExpr.Cast(time, LogicalTypes.Int64, false), micros), t, false)
            let moved = instant (later shown LogicalTypes.Datetime (interval.Days * TimeSpan.TicksPerDay))
            let moved = if interval.Time = TimeSpan.Zero then moved else later moved LogicalTypes.DatetimeUtc interval.Time.Ticks
            // (Moved by no day, one of two hours the clocks show alike stays itself.)
            let still = ScalarExpr.Binary(BinaryOp.Eq, n, lit (LiteralValue.Int64 0L))
            value (ScalarExpr.Conditional(still, ScalarExpr.Cast(at.Expr, LogicalTypes.DatetimeUtc, false), moved)) LogicalTypes.DatetimeUtc

    /// `x op ANY (query)` and `x op ALL (query)` (other than `= ANY`, which is IN, and `<> ALL`, NOT IN), by SQL's
    /// three-valued rules over the subquery's values: ANY is false over no rows, ALL true; else null for a null x;
    /// else decided by the values that are not null (ANY true when x compares true with one, ALL false when with one
    /// it does not: the extreme value decides, MIN and MAX of SQL); else null when a value is null; else ALL true and
    /// ANY false. The count, the count of values, MIN and MAX are scalar subqueries over the same rows, which the
    /// Decorrelation pass computes in one grouping.
    and private quantified (binder: SqlBinder) (span: SqlSpan) (operand: SqlExpr) (op: SqlBinaryOp) (all: bool) (query: SqlQuery) : SqlValue =
        let x = bind binder operand
        let sub = subqueryOf binder query
        let quantifier = if all then "ALL" else "ANY"
        let column, t =
            match sub.Columns with
            | [ single ] -> single
            | columns -> fail binder query.Span $"The subquery of {quantifier} must give one column, not {columns.Length}" None
        let common =
            match SqlTypes.common x.Type t with
            | Some c -> c
            | None -> fail binder span $"Cannot compare {SqlTypes.display x.Type} with the subquery's {SqlTypes.display t}" (SqlTypes.nestedAdvice x.Type t)
        expectOrdered binder span $"A comparison with {quantifier}" common
        let x = (convert binder operand.Span x common).Expr
        let rows =
            if t.Display = common.Display then sub.Plan
            else LogicalPlan.Project(sub.Plan, [ column, widen binder.Zone t common (ScalarExpr.Column column) ])
        let over (aggregate: ScalarExpr) =
            let scope = binder.NextScope()
            let plan = LogicalPlanOps.mapOuterColumns sub.Scope (fun name ty -> ScalarExpr.OuterColumn(scope, name, ty)) rows
            ScalarExpr.Subquery(scope, LogicalPlan.Project(plan, [ "q", aggregate ]), SubqueryKind.Scalar)
        let v = Some(ScalarExpr.Column column)
        let asLong (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
        let count = asLong (over (ScalarExpr.Aggregation(AggKind.Len, None, false)))
        let values = asLong (over (ScalarExpr.Aggregation(AggKind.Count, v, false)))
        let low = over (ScalarExpr.Aggregation(AggKind.MinNanLargest, v, false))
        let high = over (ScalarExpr.Aggregation(AggKind.MaxNanLargest, v, false))
        let compare (bound: ScalarExpr) =
            let irOp =
                match op with
                | SqlBinaryOp.Lt -> BinaryOp.Lt
                | SqlBinaryOp.LtEq -> BinaryOp.LtEq
                | SqlBinaryOp.Gt -> BinaryOp.Gt
                | _ -> BinaryOp.GtEq
            ScalarExpr.Binary(irOp, x, bound)
        let differs = ScalarExpr.Binary(BinaryOp.Or, ScalarExpr.Binary(BinaryOp.NotEq, x, low), ScalarExpr.Binary(BinaryOp.NotEq, x, high))
        let not' e = ScalarExpr.Unary(UnaryOp.Not, e)
        // The test the values that are not null decide by, and the result it decides.
        let decisive =
            match op, all with
            | (SqlBinaryOp.Gt | SqlBinaryOp.GtEq), false -> compare low
            | (SqlBinaryOp.Lt | SqlBinaryOp.LtEq), false -> compare high
            | (SqlBinaryOp.Gt | SqlBinaryOp.GtEq), true -> not' (compare high)
            | (SqlBinaryOp.Lt | SqlBinaryOp.LtEq), true -> not' (compare low)
            | SqlBinaryOp.Eq, true
            | SqlBinaryOp.NotEq, false -> differs
            | _ -> fail binder span $"{quantifier} needs a comparison" None
        let bool b = lit (LiteralValue.Bool b)
        let unknown = lit (LiteralValue.Null LogicalTypes.Boolean)
        let test =
            ScalarExpr.Conditional(
                ScalarExpr.Binary(BinaryOp.Eq, count, lit (LiteralValue.Int64 0L)),
                bool all,
                ScalarExpr.Conditional(
                    ScalarExpr.Unary(UnaryOp.IsNull, x),
                    unknown,
                    ScalarExpr.Conditional(
                        decisive,
                        bool (not all),
                        ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Gt, count, values), unknown, bool all))))
        value test LogicalTypes.Boolean

    /// `(a, b) IN (query)`, by ISO SQL's rule: true where a row of the query equals it item by item; else NULL where one would but for a
    /// NULL on either side; else false. Each part is an EXISTS that reads the items as its outer row's (`rowInFound` reads the shape in a condition).
    and private rowInSubquery (binder: SqlBinder) (span: SqlSpan) (items: SqlExpr list) (query: SqlQuery) (negated: bool) : SqlValue =
        let values = items |> List.map (bind binder)
        let sub = subqueryOf binder query
        if sub.Columns.Length <> values.Length then
            fail binder query.Span $"The subquery of IN must give {values.Length} columns, as many as the row has values, not {sub.Columns.Length}" None
        if values |> List.exists (fun v -> ScalarExprOps.containsSubquery v.Expr) then
            fail binder span "A subquery among the values of a row before IN is not supported" (Some "Work it out in a query around, as a column.")
        let pairs =
            List.map3
                (fun (v: SqlValue) (item: SqlExpr) (column, t) ->
                    match SqlTypes.common v.Type t with
                    | Some common -> (convert binder item.Span v common).Expr, (column, (if t.Display = common.Display then ScalarExpr.Column column else widen binder.Zone t common (ScalarExpr.Column column)))
                    | None -> fail binder item.Span $"Cannot compare {SqlTypes.display v.Type} with the subquery's {SqlTypes.display t}" (SqlTypes.nestedAdvice v.Type t))
                values
                items
                sub.Columns
        let rows = LogicalPlan.Project(sub.Plan, pairs |> List.map snd)
        let isNull (e: ScalarExpr) = ScalarExpr.Unary(UnaryOp.IsNull, e)
        let all (op: BinaryOp) = List.reduce (fun a b -> ScalarExpr.Binary(op, a, b))
        /// Whether some row passes a test of the pairs, each the item as the outer row has it and the query's column.
        let exists (test: (ScalarExpr * ScalarExpr) list -> ScalarExpr) =
            let scope = binder.NextScope()
            let ofOuter = ScalarExprOps.substitute (fun c -> Some(ScalarExpr.OuterColumn(scope, c, LogicalType.Unknown)))
            let plan = LogicalPlanOps.mapOuterColumns sub.Scope (fun name t -> ScalarExpr.OuterColumn(scope, name, t)) rows
            ScalarExpr.Subquery(scope, LogicalPlan.Filter(plan, test (pairs |> List.map (fun (x, (column, _)) -> ofOuter x, ScalarExpr.Column column))), SubqueryKind.Exists)
        let equal (x: ScalarExpr, y: ScalarExpr) = ScalarExpr.Binary(BinaryOp.Eq, y, x)
        let found = exists (List.map equal >> all BinaryOp.And)
        /// A row that differs in no item, with a NULL among those `nulls` names.
        let open' (nulls: (ScalarExpr * ScalarExpr) list -> ScalarExpr list) =
            exists (fun pairs ->
                ScalarExpr.Binary(BinaryOp.And, nulls pairs |> List.map isNull |> all BinaryOp.Or, pairs |> List.map (fun p -> ScalarExpr.Coalesce [ equal p; lit (LiteralValue.Bool true) ]) |> all BinaryOp.And))
        let mayBeNull (e: ScalarExpr) = match e with ScalarExpr.Literal(LiteralValue.Null _) -> true | ScalarExpr.Literal _ -> false | _ -> true
        let undecided = open' (List.map snd)
        let undecided =
            if pairs |> List.exists (fst >> mayBeNull) then ScalarExpr.Binary(BinaryOp.Or, undecided, open' (List.map fst >> List.filter mayBeNull)) else undecided
        let test = ScalarExpr.Conditional(found, lit (LiteralValue.Bool true), ScalarExpr.Conditional(undecided, lit (LiteralValue.Null LogicalTypes.Boolean), lit (LiteralValue.Bool false)))
        value (if negated then ScalarExpr.Unary(UnaryOp.Not, test) else test) LogicalTypes.Boolean

    /// LIKE, and ILIKE (`ignoresCase`): that of the text and the pattern in lower case.
    and private like (binder: SqlBinder) (span: SqlSpan) (operand: SqlExpr) (pattern: SqlExpr) (escape: SqlExpr option) (negated: bool) (ignoresCase: bool) : SqlValue =
        let subject = asText binder operand (bind binder operand)
        let subject = if ignoresCase then { subject with Expr = ScalarExpr.Function(ScalarFunction.ToLower, [ subject.Expr ], LogicalTypes.String) } else subject
        // (Texts put together are one: '%' || @part || '%'.)
        let rec written (e: SqlExpr) =
            match e.Kind with
            | SqlExprKind.Literal(SqlLiteral.String p) -> Some p
            | SqlExprKind.Binary(SqlBinaryOp.Concat, a, b) -> Option.map2 (+) (written a) (written b)
            | _ -> None
        let patternText =
            match written pattern with
            | Some p -> p
            | None -> fail binder pattern.Span "A LIKE pattern must be a string literal" None
        let escapeChar =
            match escape with
            | None -> None
            | Some { Kind = SqlExprKind.Literal(SqlLiteral.String e) } when e.Length = 1 -> Some e.[0]
            | Some e -> fail binder e.Span "ESCAPE takes one character, written as a string literal" None
        // The pattern as pieces: Some text for literal text, None for % (any text), and '_' (any one character).
        let pieces = ResizeArray<Choice<string, unit, unit>>()
        let text = StringBuilder()
        let flush () =
            if text.Length > 0 then
                pieces.Add(Choice1Of3(if ignoresCase then text.ToString().ToLowerInvariant() else text.ToString()))
                text.Clear() |> ignore
        let mutable i = 0
        while i < patternText.Length do
            let c = patternText.[i]
            if escapeChar = Some c then
                if i + 1 >= patternText.Length then fail binder pattern.Span "A LIKE pattern cannot end with its escape character" None
                text.Append(patternText.[i + 1]) |> ignore
                i <- i + 2
            elif c = '%' then
                flush ()
                if pieces.Count = 0 || pieces.[pieces.Count - 1] <> Choice2Of3() then pieces.Add(Choice2Of3())
                i <- i + 1
            elif c = '_' then
                flush ()
                pieces.Add(Choice3Of3())
                i <- i + 1
            else
                text.Append c |> ignore
                i <- i + 1
        flush ()
        let str (s: string) = lit (LiteralValue.String s)
        let test =
            match List.ofSeq pieces with
            | [] -> ScalarExpr.Binary(BinaryOp.Eq, subject.Expr, str "")
            | [ Choice1Of3 t ] -> ScalarExpr.Binary(BinaryOp.Eq, subject.Expr, str t)
            | [ Choice1Of3 t; Choice2Of3() ] -> ScalarExpr.Binary(BinaryOp.StartsWith, subject.Expr, str t)
            | [ Choice2Of3(); Choice1Of3 t ] -> ScalarExpr.Binary(BinaryOp.EndsWith, subject.Expr, str t)
            // The IR's Like is a literal substring test.
            | [ Choice2Of3(); Choice1Of3 t; Choice2Of3() ] -> ScalarExpr.Binary(BinaryOp.Like, subject.Expr, str t)
            | [ Choice2Of3() ] -> ScalarExpr.Unary(UnaryOp.IsNotNull, subject.Expr)
            | pieces ->
                let regex = StringBuilder("^(?s:")
                for piece in pieces do
                    match piece with
                    | Choice1Of3 t -> regex.Append(Text.RegularExpressions.Regex.Escape t) |> ignore
                    | Choice2Of3() -> regex.Append(".*") |> ignore
                    | Choice3Of3() -> regex.Append('.') |> ignore
                ScalarExpr.Binary(BinaryOp.RegexMatch, subject.Expr, str (regex.Append(")$").ToString()))
        value (if negated then ScalarExpr.Unary(UnaryOp.Not, test) else test) LogicalTypes.Boolean

    // Function calls

    and private bindCall (binder: SqlBinder) (span: SqlSpan) (call: SqlFunctionCall) : SqlValue =
        let name =
            match functionName call with
            | Some n -> n
            | None -> fail binder span "Qualified function names are not supported" None
        // (count() is count( * ).)
        let call = if name = "count" && call.Arguments.IsEmpty && not call.Distinct then { call with Star = true } else call
        if call.IgnoreNulls && not (navigationNames.Contains name) then
            fail binder span $"IGNORE NULLS is for lag(), lead(), first_value(), last_value() and nth_value(), not {name}()" None
        // (A row of values is counted as a struct of them, which is never NULL itself: (NULL, NULL) is one of its values.)
        let call =
            match call.Arguments with
            | [ { Kind = SqlExprKind.Row items } as row ] when name = "count" ->
                let fields = items |> List.mapi (fun i item -> { Text = $"{i + 1}"; Quoted = true; Span = item.Span }, item)
                { call with Arguments = [ { row with Kind = SqlExprKind.StructLiteral fields } ] }
            | _ -> call
        match madeOf binder span name call with
        | Some e -> bindNode binder e
        | None ->
        // FILTER (WHERE condition): the aggregate reads its argument on the rows the condition holds for and a null on
        // the others, which every aggregate skips; count(*) counts the rows it holds for.
        let call =
            match call.Filter with
            | None -> call
            // (A list is of the rows the condition holds for alone: a null in place of the others would be an item. Joined
            // texts are a list's.)
            // (The first or the last value is that of such a row, and may be a null of its own.)
            | Some _ when listNames.Contains name || ofARowNames.Contains name -> call
            | Some condition ->
                if not (aggregateNames.Contains name) then fail binder condition.Span $"FILTER is for aggregates, not {name}()" None
                let kept (x: SqlExpr) = { Kind = SqlExprKind.Case(None, [ condition, x ], None); Span = x.Span }
                match call.Arguments with
                | _ when call.Star && name = "count" ->
                    { call with Star = false; Filter = None; Arguments = [ kept { Kind = SqlExprKind.Literal(SqlLiteral.Integer "1"); Span = condition.Span } ] }
                // (Another aggregate of * is refused as it is without FILTER.)
                | _ when call.Star -> { call with Filter = None }
                | first :: rest ->
                    // (mode() is ordered by its value, which stays the one it reads.)
                    let orderBy = if name = "mode" then call.OrderBy |> List.map (fun o -> { o with Expr = kept o.Expr }) else call.OrderBy
                    { call with Filter = None; Arguments = kept first :: rest; OrderBy = orderBy }
                | [] -> call
        // ORDER BY inside the parentheses is the order an aggregate reads its rows in.
        match call.OrderBy with
        | first :: _ when not (aggregateNames.Contains name) -> fail binder first.Span $"ORDER BY inside the parentheses is for aggregates, not {name}()" None
        | _ -> ()
        match call.Over with
        | Some window ->
            match binder.WindowsRefused with
            | Some where -> fail binder span $"Window functions are not allowed {where}" None
            | None -> bindWindow binder span name call window
        | None when aggregateNames.Contains name ->
            match binder.Aggregates with
            | SqlAggregates.Refused where ->
                // SQL makes an aggregate of only the query around's columns that query's aggregate (`max(t.o)` in a
                // subquery of a query grouping t): not supported.
                let rec names (x: SqlExpr) =
                    match x.Kind with
                    | SqlExprKind.Column name -> [ name ]
                    | _ -> children x |> List.collect names
                match call.Arguments |> List.collect names with
                | _ :: _ as read when read |> List.forall (isOuter binder) ->
                    fail binder span $"{name}() over columns of the query around is that query's aggregate, which is not supported inside a subquery" (Some "Compute the aggregate in the query around and compare with it there.")
                | _ -> fail binder span $"Aggregate functions are not allowed {where}" None
            | SqlAggregates.Grouped grouping ->
                let inner = { binder with Aggregates = SqlAggregates.Refused "inside another aggregate"; WindowsRefused = Some "inside an aggregate" }
                if name = "single" then onlyValue binder inner grouping span call else
                let made = aggregate inner span name call false
                if ScalarExprOps.readsElement made.Expr then fail binder span $"Aggregate functions are not allowed for each item of a list: {name}() reads the item" (Some "A list's own functions (list_sum, list_max, ...) read its items.")
                grouping.Aggregate made
        | None when rankNames.Contains name || navigationNames.Contains name || distributionNames.Contains name -> fail binder span $"{name}() needs OVER (...)" (Some $"Write {name}() OVER (ORDER BY ...).")
        | None when name = "if" || name = "iif" ->
            match call.Arguments with
            | [ condition; whenTrue; otherwise ] when not call.Distinct -> bindNode binder { Kind = SqlExprKind.Case(None, [ condition, whenTrue ], Some otherwise); Span = span }
            | args -> fail binder span $"{name}() takes a condition and two values, not {args.Length} argument(s)" (Some $"Write {name}(condition, value, other value).")
        | None ->
            match written span name call with
            | Some e -> bindNode binder e
            | None -> scalarFunction binder span name call

    /// An aggregate that is made of others over the same rows (its FILTER, its window are theirs): `geomean(x)` is exp(avg(ln(x))). None where it is none of them.
    and private madeOf (binder: SqlBinder) (span: SqlSpan) (name: string) (call: SqlFunctionCall) : SqlExpr option =
        let node (kind: SqlExprKind) = { Kind = kind; Span = span }
        let named (name: string) = [ { Text = name; Quoted = false; Span = span } ]
        let over (name: string) (arguments: SqlExpr list) = node (SqlExprKind.Function { call with Name = named name; Arguments = arguments })
        let scalar (name: string) (argument: SqlExpr) =
            node (SqlExprKind.Function { Name = named name; Distinct = false; Star = false; Arguments = [ argument ]; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None })
        let double (e: SqlExpr) = node (SqlExprKind.Cast(e, { Name = "DOUBLE"; Parameters = []; Arguments = []; Fields = []; Span = span }, false))
        let divided (a: SqlExpr) (b: SqlExpr) = Some(node (SqlExprKind.Binary(SqlBinaryOp.Divide, a, b)))
        match name with
        | "geomean"
        | "sem"
        | "wavg" when call.Star -> fail binder span $"{name}(*) is not an aggregate; only count(*) is" None
        | "geomean" ->
            match call.Arguments with
            | [ x ] -> Some(scalar "exp" (over "avg" [ scalar "ln" x ]))
            | args -> fail binder span $"geomean() takes one argument, not {args.Length}" None
        | "sem" ->
            // The standard error of the mean, by the deviation of the values as they are (of one value 0).
            match call.Arguments with
            | [ x ] -> divided (over "stddev_pop" [ x ]) (scalar "sqrt" (over "count" [ x ]))
            | args -> fail binder span $"sem() takes one argument, not {args.Length}" None
        | "wavg" ->
            match call.Arguments with
            | _ when call.Distinct -> fail binder span "wavg(DISTINCT ...) is not supported" (Some "Take each pair once in a subquery: SELECT DISTINCT x, weight FROM ...")
            | [ x; weight ] ->
                let weighed = node (SqlExprKind.Binary(SqlBinaryOp.Multiply, double x, weight))
                divided (over "sum" [ weighed ]) (over "sum" [ node (SqlExprKind.Case(None, [ node (SqlExprKind.IsNull(x, true)), double weight ], None)) ])
            | args -> fail binder span $"wavg() takes two arguments (a value and its weight), not {args.Length}" None
        | _ -> None

    /// The call of a function that is another name for what has signs or words of its own: `add(a, b)` is a + b. None where it is none of them, or has other arguments.
    and private written (span: SqlSpan) (name: string) (call: SqlFunctionCall) : SqlExpr option =
        let node (kind: SqlExprKind) = Some { Kind = kind; Span = span }
        match name, call.Arguments with
        | _ when call.Distinct || call.Star -> None
        | ("add" | "date_add"), [ a; b ] -> node (SqlExprKind.Binary(SqlBinaryOp.Add, a, b))
        | "subtract", [ a; b ] -> node (SqlExprKind.Binary(SqlBinaryOp.Subtract, a, b))
        | "multiply", [ a; b ] -> node (SqlExprKind.Binary(SqlBinaryOp.Multiply, a, b))
        | "add", [ a ] -> node (SqlExprKind.Unary(SqlUnaryOp.Plus, a))
        | "subtract", [ a ] -> node (SqlExprKind.Unary(SqlUnaryOp.Negate, a))
        | ("like_escape" | "not_like_escape"), [ x; pattern; escape ] -> node (SqlExprKind.Like(x, pattern, Some escape, name.StartsWith "not"))
        | ("ilike_escape" | "not_ilike_escape"), [ x; pattern; escape ] -> node (SqlExprKind.ILike(x, pattern, Some escape, name.StartsWith "not"))
        | "constant_or_null", x :: (_ :: _ as others) ->
            let anyNull =
                others
                |> List.map (fun other -> { Kind = SqlExprKind.IsNull(other, false); Span = other.Span })
                |> List.reduce (fun a b -> { Kind = SqlExprKind.Binary(SqlBinaryOp.Or, a, b); Span = span })
            node (SqlExprKind.Case(None, [ anyNull, { Kind = SqlExprKind.Literal SqlLiteral.Null; Span = span } ], Some x))
        | ("list_extract" | "list_element" | "array_extract"), [ x; key ] -> node (SqlExprKind.Subscript(x, key))
        | "list_value", items -> node (SqlExprKind.ArrayLiteral items)
        | "ago", [ interval ] ->
            let now = { Name = [ { Text = "now"; Quoted = false; Span = span } ]; Distinct = false; Star = false; Arguments = []; OrderBy = []; IgnoreNulls = false; Filter = None; Over = None }
            let interval = match interval.Kind with SqlExprKind.Literal(SqlLiteral.String text) -> { interval with Kind = SqlExprKind.Literal(SqlLiteral.Interval(text, "")) } | _ -> interval
            node (SqlExprKind.Binary(SqlBinaryOp.Subtract, { Kind = SqlExprKind.Function now; Span = span }, interval))
        | _ -> None

    /// `single(x)`: the one value of the group that is not NULL, NULL where there is none. More than one fails the query, and says of which group. (No
    /// function of standard SQL's: Calcite has it as SINGLE_VALUE, .NET as Single().)
    and private onlyValue (binder: SqlBinder) (inner: SqlBinder) (grouping: SqlGrouping) (span: SqlSpan) (call: SqlFunctionCall) : SqlValue =
        let argument =
            match call.Arguments with
            | [ a ] when not call.Star -> a
            | args -> fail binder span $"single() takes one argument, not {args.Length}" None
        let held name = grouping.Aggregate(aggregate inner span name call false)
        let taken, counted = held "any_value", held "count"
        let isMany = ScalarExpr.Binary(BinaryOp.Gt, counted.Expr, lit (LiteralValue.Int64 1L))
        // (Where a value shown is NULL there is nothing to tell: the group has one value, or none.)
        let tooMany = ScalarExpr.Conditional(isMany, counted.Expr, lit (LiteralValue.Null LogicalTypes.Int64))
        // The keys as texts, but for those that have none (lists, structs).
        let keys =
            grouping.Keys
            |> List.map (fun (_, key) ->
                match SqlTypes.classify key.Type with
                | SqlTypeClass.List _ | SqlTypeClass.Map _ | SqlTypeClass.Struct _ -> lit (LiteralValue.String "...")
                | SqlTypeClass.String -> ScalarExpr.Coalesce [ key.Expr; lit (LiteralValue.String "NULL") ]
                | _ -> ScalarExpr.Coalesce [ ScalarExpr.Cast(key.Expr, LogicalTypes.String, true); lit (LiteralValue.String "NULL") ])
        let written (e: SqlExpr) = binder.Text.Substring(e.Span.Start, e.Span.Length).Replace("{}", "{ }")
        // (A FILTER is written into the argument by now, which then stands where its value does.)
        let rows =
            match argument.Kind with
            | SqlExprKind.Case(None, [ condition, x ], None) when x.Span = argument.Span -> $" for {written condition}"
            | _ -> ""
        let group = if keys.IsEmpty then "" else " in the group (" + String.Join(", ", keys |> List.map (fun _ -> "{}")) + ")"
        let message = $"single({written argument}) finds {{}} values{rows}{group}, where there may be one: any_value() takes any of them"
        value (ScalarExpr.Function(ScalarFunction.RequirePresent message, [ ScalarExpr.Conditional(isMany, lit (LiteralValue.Null taken.Type), taken.Expr); tooMany ] @ keys @ [ ScalarExprOps.unguarded ], taken.Type)) taken.Type

    /// The fractions of a quantile, written as literals: one, or a list of them (`true`).
    and private fractions (binder: SqlBinder) (name: string) (written: SqlExpr) : float list * bool =
        let one (f: SqlExpr) =
            let fraction =
                match (bind binder f).Expr with
                | ScalarExpr.Literal(LiteralValue.Float64 x) -> x
                | ScalarExpr.Literal(LiteralValue.Int32 n) -> float n
                | ScalarExpr.Literal(LiteralValue.Decimal d)
                | ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.Decimal d), _, _) -> float d
                | _ -> fail binder f.Span $"The fraction of {name}() must be a number written as a literal, or a list of such" None
            if not (fraction >= 0.0 && fraction <= 1.0) then fail binder f.Span $"The fraction of {name}() is between 0 and 1" None
            fraction
        match written.Kind with
        | SqlExprKind.ArrayLiteral items -> items |> List.collect itemsOf |> List.map one, true
        | _ -> [ one written ], false

    /// How many values an aggregate gives at most, written as a literal.
    and private most (binder: SqlBinder) (name: string) (written: SqlExpr) : int =
        match (bind binder written).Expr with
        | ScalarExpr.Literal(LiteralValue.Int32 n) when n > 0 && n < 1_000_000 -> n
        | _ -> fail binder written.Span $"{name}() takes how many values to give as a whole number from 1 to 999999, written as a literal" None

    /// An aggregate over its (input) arguments: its IR expression and SQL type. `framed`: over the rows of a frame, whose list is in the window's order.
    and private aggregate (binder: SqlBinder) (span: SqlSpan) (name: string) (call: SqlFunctionCall) (framed: bool) : SqlValue =
        let distinct = call.Distinct
        let single () =
            match call.Arguments with
            | [ a ] -> bind binder a
            | args -> fail binder span $"{name}() takes one argument, not {args.Length}" None
        let agg kind (arg: ScalarExpr) = ScalarExpr.Aggregation(kind, Some arg, distinct)
        let asBigint (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
        // The order written inside the call: a list and joined texts are in it, a NULL key where the query's ORDER BY has it
        // (first upwards), rows equal in every key in the order of the rows; any_value() takes its value in it. What another
        // aggregate gives does not depend on it.
        let orders = call.OrderBy |> List.map (fun item -> orderOf binder item, item)
        /// The values of the group as a list that is never NULL: of the rows the condition holds for, each value once with
        /// DISTINCT (in the order of its first row, NULL one of them), in the order written (LINQ's shapes of
        /// g.Where(p).Select(v).Distinct().OrderBy(k): each step over the rows the steps before it left, a key written
        /// under the same steps as the value).
        let listOf (v: SqlValue) (kept: ScalarExpr option) : ScalarExpr =
            let t = LogicalType.ListOf v.Type
            if framed then
                let values = match kept with Some condition -> ScalarExpr.Function(ScalarFunction.Filter, [ v.Expr; condition ], v.Type) | None -> v.Expr
                let list = ScalarExpr.Aggregation(AggKind.List, Some values, false)
                let list = if distinct then ScalarExpr.Function(ScalarFunction.ListUnique, [ list ], t) else list
                match orders with
                | [] -> list
                | [ (order, _), _ ] when order.Expr = v.Expr && order.NullsLast = order.Descending -> ScalarExpr.Function(ScalarFunction.ListSort, [ list; lit (LiteralValue.Bool order.Descending) ], t)
                | (_, item) :: _ ->
                    fail binder item.Span $"ORDER BY inside {name}() is, beside an order of its window, by its argument alone, NULL the smallest" (Some $"Write the order inside the call, over the whole partition: {name}(... ORDER BY ...) OVER (PARTITION BY ...).")
            elif kept.IsNone && not distinct && orders.IsEmpty then ScalarExpr.Aggregation(AggKind.List, Some v.Expr, false)
            else
                if distinct then
                    match orders |> List.tryFind (fun ((order, _), _) -> order.Expr <> v.Expr) with
                    | Some(_, item) ->
                        fail binder item.Span $"{name}(DISTINCT ...) is ordered by its argument alone" (Some "Order by the argument itself, or sort the list: list_sort(...).")
                    | None -> ()
                let filtered (x: ScalarExpr) (t: LogicalType) = match kept with Some condition -> ScalarExpr.Function(ScalarFunction.Filter, [ x; condition ], t) | None -> x
                let rows (x: ScalarExpr) (t: LogicalType) =
                    if distinct then
                        let first = ScalarExpr.Function(ScalarFunction.IsFirstDistinct, [ filtered v.Expr v.Type ], LogicalTypes.Boolean)
                        ScalarExpr.Function(ScalarFunction.Filter, [ filtered x t; first ], t)
                    else filtered x t
                let values = rows v.Expr v.Type
                let values = if orders.IsEmpty then values else ScalarExpr.SortBy(values, orders |> List.map (fun ((order, key), _) -> { order with Expr = rows order.Expr key.Type }))
                ScalarExpr.Function(ScalarFunction.Implode, [ values; lit (LiteralValue.Bool true) ], LogicalType.ListOf v.Type)
        /// The `n` first values in an order, of the rows that have what is asked for, as a list; NULL where there are none.
        let firstOf (n: int) (v: SqlValue) (has: ScalarExpr option) (order: (SortOrder * LogicalType)) =
            let t = LogicalType.ListOf v.Type
            let rows (x: ScalarExpr) (t: LogicalType) = match has with Some has -> ScalarExpr.Function(ScalarFunction.Filter, [ x; has ], t) | None -> x
            let once (x: ScalarExpr) (t: LogicalType) =
                if distinct then ScalarExpr.Function(ScalarFunction.Filter, [ rows x t; ScalarExpr.Function(ScalarFunction.IsFirstDistinct, [ rows v.Expr v.Type ], LogicalTypes.Boolean) ], t) else rows x t
            let by, keyType = order
            let ordered = ScalarExpr.SortBy(once v.Expr v.Type, [ { by with Expr = once by.Expr keyType } ])
            let listed = ScalarExpr.Function(ScalarFunction.Implode, [ ScalarExpr.Slice(ordered, 0L, uint32 n); lit (LiteralValue.Bool true) ], t)
            let counted =
                match has with
                | Some has -> ScalarExpr.Aggregation(AggKind.Count, Some(ScalarExpr.Conditional(has, lit (LiteralValue.Int32 1), lit (LiteralValue.Null LogicalTypes.Int32))), false)
                | None -> ScalarExpr.Aggregation(AggKind.Len, None, false)
            value (ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Eq, asBigint counted, lit (LiteralValue.Int64 0L)), lit (LiteralValue.Null t), listed)) t
        let kept () = call.Filter |> Option.map (fun c -> (expectBoolean binder c.Span "A FILTER condition" (bind binder c)).Expr)
        /// Whether the group has no value that is not NULL among the rows a condition holds for.
        let noValues (v: SqlValue) (kept: ScalarExpr option) =
            let counted = match kept with Some condition -> ScalarExpr.Conditional(condition, v.Expr, lit (LiteralValue.Null v.Type)) | None -> v.Expr
            ScalarExpr.Binary(BinaryOp.Eq, asBigint (ScalarExpr.Aggregation(AggKind.Count, Some counted, false)), lit (LiteralValue.Int64 0L))
        /// One value for each fraction: a list of them where they were written as one, NULL over no values.
        let forEach (written: SqlExpr) (of': SqlValue) (t: LogicalType) (one: float -> ScalarExpr) =
            match fractions binder name written with
            | fractions, true ->
                let listed = LogicalType.ListOf t
                value (ScalarExpr.Conditional(noValues of' None, lit (LiteralValue.Null listed), (listValue (fractions |> List.map one) t).Expr)) listed
            | fractions, false -> value (one fractions.Head) t
        let discrete (v: SqlValue) (fraction: float) =
            ScalarExpr.Cast(agg (AggKind.Quantile(fraction, QuantileMethod.Equiprobable)) v.Expr, v.Type, false)
        /// A statistic of the values as doubles.
        let measured (measure: NumberMeasure) =
            let v = single ()
            if SqlTypes.isNull v.Type then nullOf LogicalTypes.Float64
            else
                expectNumeric binder span $"{name}()" v
                value (agg (AggKind.Numbers measure) (ScalarExpr.Cast(v.Expr, LogicalTypes.Float64, false))) LogicalTypes.Float64
        match name with
        | "count" when call.Star -> value (asBigint (ScalarExpr.Aggregation(AggKind.Len, None, false))) LogicalTypes.Int64
        | "approx_count_distinct" when call.Star -> fail binder span "approx_count_distinct(*) is not an aggregate; only count(*) is" None
        | "count"
        | "approx_count_distinct" ->
            let v = single ()
            // (The distinct values are counted exactly, which an approximate count may be.)
            if distinct || name = "approx_count_distinct" then
                // The IR's distinct count counts null as a value; SQL's skips it.
                let distinctCount = asBigint (ScalarExpr.Aggregation(AggKind.Count, Some v.Expr, true))
                let anyNull =
                    ScalarExpr.Binary(BinaryOp.Lt, asBigint (ScalarExpr.Aggregation(AggKind.Count, Some v.Expr, false)), asBigint (ScalarExpr.Aggregation(AggKind.Len, None, false)))
                let nullCounted = ScalarExpr.Conditional(anyNull, lit (LiteralValue.Int64 1L), lit (LiteralValue.Int64 0L))
                value (ScalarExpr.Binary(BinaryOp.Subtract, distinctCount, nullCounted)) LogicalTypes.Int64
            else value (asBigint (ScalarExpr.Aggregation(AggKind.Count, Some v.Expr, false))) LogicalTypes.Int64
        | _ when call.Star -> fail binder span $"{name}(*) is not an aggregate; only count(*) is" None
        | "sum" ->
            let v = single ()
            match SqlTypes.classify v.Type with
            // (Their values alone pass a BIGINT.)
            | SqlTypeClass.Integer(64, false) ->
                let t = SqlTypes.decimal (30, 0)
                value (agg AggKind.SumOrNull (ScalarExpr.Cast(v.Expr, t, false))) t
            // (Of booleans: how many are true.)
            | SqlTypeClass.Boolean
            | SqlTypeClass.Integer _ -> value (agg AggKind.SumOrNull (ScalarExpr.Cast(v.Expr, LogicalTypes.Int64, false))) LogicalTypes.Int64
            | SqlTypeClass.Decimal(p, s) ->
                let t = SqlTypes.decimal (min SqlTypes.maxPrecision (p + 10), s)
                value (agg AggKind.SumOrNull (ScalarExpr.Cast(v.Expr, t, false))) t
            | SqlTypeClass.Floating _ -> value (agg AggKind.SumOrNull (ScalarExpr.Cast(v.Expr, LogicalTypes.Float64, false))) LogicalTypes.Float64
            | SqlTypeClass.Null -> nullOf LogicalTypes.Int64
            | _ -> fail binder span $"sum() needs numbers, not {SqlTypes.display v.Type}" None
        | "avg" ->
            let v = single ()
            match SqlTypes.classify v.Type with
            | SqlTypeClass.Decimal(p, s) ->
                decimalMean (p, s) (agg AggKind.SumOrNull (ScalarExpr.Cast(v.Expr, SqlTypes.decimal (min SqlTypes.maxPrecision (p + 10), s), false))) (ScalarExpr.Aggregation(AggKind.Count, Some v.Expr, distinct))
            | SqlTypeClass.Integer _
            | SqlTypeClass.Floating _ -> value (agg AggKind.Mean (ScalarExpr.Cast(v.Expr, LogicalTypes.Float64, false))) LogicalTypes.Float64
            | SqlTypeClass.Null -> nullOf LogicalTypes.Float64
            | _ -> fail binder span $"avg() needs numbers, not {SqlTypes.display v.Type}" None
        | "decimal_average" ->
            let v = single ()
            match SqlTypes.classify v.Type with
            | SqlTypeClass.Decimal(p, s) ->
                let total = agg AggKind.SumOrNull (ScalarExpr.Cast(v.Expr, SqlTypes.decimal (SqlTypes.maxPrecision, s), false))
                SqlAggregateParts.exactMean (p, s) total (ScalarExpr.Aggregation(AggKind.Count, Some v.Expr, distinct))
            | _ -> fail binder span $"decimal_average() is of a DECIMAL, not {SqlTypes.display v.Type}" (Some "Write avg(...), or CAST(... AS DECIMAL(18, 2)).")
        | "fsum" -> measured NumberMeasure.CarefulSum
        | "favg" -> measured NumberMeasure.CarefulMean
        | "product" -> measured NumberMeasure.Product
        | "skewness" -> measured NumberMeasure.Skewness
        | "kurtosis" -> measured NumberMeasure.Kurtosis
        | "kurtosis_pop" -> measured NumberMeasure.PopulationKurtosis
        | "min"
        | "max" when call.Arguments.Length = 2 ->
            // The n least (greatest) values that are not NULL, as a list.
            let v, n = bind binder call.Arguments.[0], most binder name call.Arguments.[1]
            if SqlTypes.isNull v.Type then nullOf LogicalTypes.Null
            else
                expectOrdered binder call.Arguments.[0].Span $"{name}()" v.Type
                let has = ScalarExpr.Unary(UnaryOp.IsNotNull, v.Expr)
                if not framed then firstOf n v (Some has) ({ Expr = v.Expr; Descending = (name = "max"); NullsLast = false }, v.Type)
                else
                    let t = LogicalType.ListOf v.Type
                    let fn (f: ScalarFunction) (args: ScalarExpr list) = ScalarExpr.Function(f, args, t)
                    let list = ScalarExpr.Aggregation(AggKind.List, Some(ScalarExpr.Function(ScalarFunction.Filter, [ v.Expr; has ], v.Type)), false)
                    let sorted = fn ScalarFunction.ListSort [ (if distinct then fn ScalarFunction.ListUnique [ list ] else list); lit (LiteralValue.Bool((name = "max"))) ]
                    value (ScalarExpr.Conditional(noValues v None, lit (LiteralValue.Null t), fn ScalarFunction.ListSlice [ sorted; lit (LiteralValue.Int64 0L); lit (LiteralValue.Int64(int64 n)) ])) t
        | "min"
        | "max" ->
            let v = single ()
            match SqlTypes.classify v.Type with
            | SqlTypeClass.Map _
            | SqlTypeClass.List _
            | SqlTypeClass.Struct _
            | SqlTypeClass.Other -> fail binder span $"{name}() cannot order values of type {SqlTypes.display v.Type}" None
            | _ -> value (agg (if name = "min" then AggKind.MinNanLargest else AggKind.MaxNanLargest) v.Expr) v.Type
        | "median" ->
            // The middle value, or the mean of the two in the middle: a DOUBLE.
            let v = single ()
            expectNumeric binder span "median()" v
            value (agg AggKind.Median (ScalarExpr.Cast(v.Expr, LogicalTypes.Float64, false))) LogicalTypes.Float64
        | "quantile_cont"
        | "quantile_disc" ->
            // The value at a fraction of the way through the ordered values: between two of them, a DOUBLE (cont), or
            // the first whose share of the values reaches the fraction, a value of the argument's type (disc).
            let v, written =
                match call.Arguments with
                | [ a; f ] -> bind binder a, f
                | args -> fail binder span $"{name}() takes a value and a fraction, not {args.Length} argument(s)" None
            expectNumeric binder span $"{name}()" v
            if name = "quantile_cont" then
                let numbers = ScalarExpr.Cast(v.Expr, LogicalTypes.Float64, false)
                forEach written v LogicalTypes.Float64 (fun fraction -> agg (AggKind.Quantile(fraction, QuantileMethod.Linear)) numbers)
            else forEach written v v.Type (discrete v)
        | "approx_quantile" ->
            // Exact: the value a fraction of the way through the finite ones in order, between two of them, as one of the argument's type (a half to the even neighbour).
            match call.Arguments with
            | [ a; f ] ->
                let v = bind binder a
                match SqlAggregateParts.onLine v with
                | Some(numbers, back) ->
                    let finite = ScalarExpr.Binary(BinaryOp.Lt, ScalarExpr.Unary(UnaryOp.Abs, numbers), lit (LiteralValue.Float64 Double.PositiveInfinity))
                    let numbers = if (SqlTypes.classify v.Type).IsFloating then ScalarExpr.Conditional(finite, numbers, lit (LiteralValue.Null LogicalTypes.Float64)) else numbers
                    forEach f (value numbers LogicalTypes.Float64) v.Type (fun fraction ->
                        back RoundMode.HalfToEven (agg (AggKind.Quantile(fraction, QuantileMethod.Linear)) numbers))
                | None when SqlTypes.isNull v.Type -> nullOf LogicalTypes.Null
                | None -> fail binder a.Span $"approx_quantile() needs numbers, dates or times, not {SqlTypes.display v.Type}" None
            | args -> fail binder span $"approx_quantile() takes a value and a fraction, not {args.Length} argument(s)" None
        | "reservoir_quantile" ->
            // Exact: one of the values, as quantile_disc(). How many a sample would have is looked at, and says nothing.
            let v, written =
                match call.Arguments with
                | [ a ] -> bind binder a, { Kind = SqlExprKind.Literal(SqlLiteral.Decimal "0.5"); Span = span }
                | [ a; f ] -> bind binder a, f
                | [ a; f; size ] ->
                    most binder name size |> ignore
                    bind binder a, f
                | args -> fail binder span $"reservoir_quantile() takes a value, a fraction and the size of a sample, not {args.Length} argument(s)" None
            expectNumeric binder span "reservoir_quantile()" v
            forEach written v v.Type (discrete v)
        | "mad" ->
            // The median of the distances from the median: a DOUBLE, of dates and timestamps an INTERVAL.
            let v = single ()
            let deviation (numbers: ScalarExpr) = agg AggKind.MedianDeviation numbers
            match SqlTypes.classify v.Type, SqlAggregateParts.onLine v with
            | SqlTypeClass.Null, _ -> nullOf LogicalTypes.Float64
            | (SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Time), Some(numbers, _) ->
                let by (n: float) = ScalarExpr.Binary(BinaryOp.Multiply, deviation numbers, lit (LiteralValue.Float64 n))
                let micros = if v.Type = LogicalTypes.Date then by 86_400_000_000.0 elif (SqlTypes.classify v.Type).IsTime then by 0.001 else deviation numbers
                value (ScalarExpr.Cast(ScalarExpr.Cast(micros, LogicalTypes.Int64, false), LogicalTypes.Duration, false)) LogicalTypes.Duration
            | _, Some(numbers, _) -> value (deviation numbers) LogicalTypes.Float64
            | _ -> fail binder span $"mad() needs numbers, dates or times, not {SqlTypes.display v.Type}" None
        | "entropy" ->
            let v = single ()
            let zero = lit (LiteralValue.Float64 0.0)
            if SqlTypes.isNull v.Type then value zero LogicalTypes.Float64
            else value (ScalarExpr.Coalesce [ agg (AggKind.Counts CountMeasure.Entropy) v.Expr; zero ]) LogicalTypes.Float64
        | "approx_top_k" ->
            // Exact: the values that come most often, of those as often the one whose first row comes first.
            match call.Arguments with
            | [ a; k ] ->
                let v, k = bind binder a, most binder name k
                if SqlTypes.isNull v.Type then fail binder span "approx_top_k() of NULL has no item type" (Some "Give it one: CAST(NULL AS INTEGER).")
                let t = LogicalType.ListOf v.Type
                value (agg (AggKind.Counts(CountMeasure.MostFrequent k)) v.Expr) t
            | args -> fail binder span $"approx_top_k() takes a value and how many to give, not {args.Length} argument(s)" None
        | "histogram"
        | "histogram_exact" ->
            // How often each value comes, as a map in the order of the values; with bounds how many lie up to each one and above the one before it (exact: on it), and behind them, by the
            // greatest value of the type, how many lie elsewhere, if any do.
            let counts (v: SqlValue) =
                match SqlTypes.mapOf v.Type LogicalTypes.UInt64 with
                | Some t when not (SqlTypes.isNull v.Type) -> agg (AggKind.Counts CountMeasure.Histogram) v.Expr, t
                | _ -> fail binder span $"{name}() of values of type {SqlTypes.display v.Type} is not supported" None
            match call.Arguments with
            | [ a ] when name = "histogram" ->
                let counts, t = counts (bind binder a)
                value counts t
            | [ a; bounds ] ->
                let items =
                    match bounds.Kind with
                    | SqlExprKind.ArrayLiteral items
                    | SqlExprKind.Cast({ Kind = SqlExprKind.ArrayLiteral items }, _, _) -> items |> List.collect itemsOf
                    | _ -> fail binder bounds.Span $"The bounds of {name}() are a list written out" (Some $"Write {name}(x, [10, 20, 30]).")
                let bound = bind binder a :: (items |> List.map (bind binder))
                let spans = a.Span :: (items |> List.map _.Span)
                let all, t = unifyAll binder spans "count by bounds" bound
                let all, t =
                    if not (SqlTypes.classify t).IsDecimal then all, t
                    else List.map2 (fun span v -> convert binder span v LogicalTypes.Float64) spans all, LogicalTypes.Float64
                let above =
                    match SqlAggregateParts.aboveAll t with
                    | Some above -> above
                    | None -> fail binder span $"{name}() with bounds is not supported for values of type {SqlTypes.display t}" None
                let x, ordered = all.Head.Expr, SqlAggregateParts.orderedBounds binder bounds.Span name all.Tail |> List.map (fun b -> ScalarExpr.Cast(b, t, true))
                // The bound each value is counted for, looked for from the middle on.
                let rec place (bounds: ScalarExpr list) (behind: ScalarExpr) =
                    match bounds with
                    | [] -> behind
                    | _ ->
                        let below, rest = bounds |> List.splitAt (bounds.Length / 2)
                        let isIn = ScalarExpr.Binary((if name = "histogram" then BinaryOp.LtEq else BinaryOp.Eq), x, rest.Head)
                        if name = "histogram" then ScalarExpr.Conditional(isIn, place below rest.Head, place rest.Tail behind)
                        else ScalarExpr.Conditional(isIn, rest.Head, ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.Lt, x, rest.Head), place below behind, place rest.Tail behind))
                let placed = ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, x), lit (LiteralValue.Null t), place ordered above)
                let counts, mapType = counts (value placed t)
                value (SqlAggregateParts.withEveryBound counts mapType ordered above) mapType
            | args -> fail binder span $"{name}() takes a value and a list of bounds, not {args.Length} argument(s)" None
        | "bool_and"
        | "bool_or"
        | "every" ->
            // Whether every value is true (bool_and, ISO's every) or one is (bool_or): nulls are skipped, no value is null.
            let v = expectBoolean binder span $"The argument of {name}()" (single ())
            value (agg (if name = "bool_or" then AggKind.MaxNanLargest else AggKind.MinNanLargest) v.Expr) LogicalTypes.Boolean
        | "bit_and"
        | "bit_or"
        | "bit_xor" ->
            let v = single ()
            match SqlTypes.classify v.Type with
            | SqlTypeClass.Null -> nullOf LogicalTypes.Null
            // (A value that comes again changes no bit that all or any have.)
            | SqlTypeClass.Integer _ when name = "bit_xor" -> value (agg AggKind.BitXor v.Expr) v.Type
            | SqlTypeClass.Integer _ -> value (ScalarExpr.Aggregation((if name = "bit_and" then AggKind.BitAnd else AggKind.BitOr), Some v.Expr, false)) v.Type
            | _ -> notOfBits binder call.Arguments.Head.Span $"{name}()" v
        | "string_agg"
        | "listagg"
        | "group_concat" ->
            // The group's texts that are not NULL, in the order of the rows or in the one written, with the separator (a
            // comma when not given) between them; none: NULL. With DISTINCT each text once; with FILTER those of the rows
            // its condition holds for.
            let v, separator =
                match call.Arguments with
                | [ a ] -> bind binder a, ","
                | [ a; s ] ->
                    match (bind binder s).Expr with
                    | ScalarExpr.Literal(LiteralValue.String separator) -> bind binder a, separator
                    | _ -> fail binder s.Span $"The separator of {name}() must be text written as a literal" None
                | args -> fail binder span $"{name}() takes a text and a separator, not {args.Length} argument(s)" None
            match SqlTypes.classify v.Type with
            | SqlTypeClass.String ->
                let kept = kept ()
                let joined = ScalarExpr.Function(ScalarFunction.ListJoin true, [ listOf v kept; lit (LiteralValue.String separator) ], LogicalTypes.String)
                value (ScalarExpr.Conditional(noValues v kept, lit (LiteralValue.Null LogicalTypes.String), joined)) LogicalTypes.String
            | SqlTypeClass.Null -> nullOf LogicalTypes.String
            | _ -> fail binder call.Arguments.Head.Span $"{name}() joins texts, not values of type {SqlTypes.display v.Type}" (Some "Convert them with CAST(... AS VARCHAR).")
        | "array_agg"
        | "list"
        | "json_group_array"
        | "json_group_object"
        | "json_group_structure" ->
            // The group's values as a list, nulls too, in the order of the rows or in the one written; over no rows NULL (the
            // IR's list has no item). With FILTER the rows its condition holds for are the group's; with DISTINCT each
            // value is there once, NULL too. JSON is made of such a list, its items' names and values side by side.
            let kept = kept ()
            let v =
                match name, call.Arguments with
                | "json_group_object", [ k; a ] ->
                    let key = castTo binder k.Span k.Span (bind binder k) LogicalTypes.String false
                    let required = ScalarExpr.Function(ScalarFunction.RequirePresent "json_group_object() is given a NULL as a name{}", [ key.Expr; lit (LiteralValue.String ""); ScalarExprOps.unguarded ], LogicalTypes.String)
                    let required = match kept with Some condition -> ScalarExpr.Conditional(condition, required, lit (LiteralValue.String "")) | None -> required
                    structValue [ "name", value required LogicalTypes.String; "value", bind binder a ]
                | "json_group_object", args -> fail binder span $"json_group_object() takes a name and a value, not {args.Length} argument(s)" None
                | ("json_group_array" | "json_group_structure"), [ a ] ->
                    let v = bind binder a
                    if SqlTypes.isNull v.Type then nullOf SqlTypes.Json else v
                | _ -> single ()
            match SqlTypes.classify v.Type with
            | SqlTypeClass.Null -> fail binder span $"{name}() of NULL has no item type" (Some "Give it one: CAST(NULL AS INTEGER).")
            | _ ->
                let t = LogicalType.ListOf v.Type
                let zero = lit (LiteralValue.Int64 0L)
                let noRows =
                    match kept with
                    | None -> ScalarExpr.Binary(BinaryOp.Eq, asBigint (ScalarExpr.Aggregation(AggKind.Len, None, false)), zero)
                    | Some condition ->
                        let counted = ScalarExpr.Conditional(condition, lit (LiteralValue.Int32 1), lit (LiteralValue.Null LogicalTypes.Int32))
                        ScalarExpr.Binary(BinaryOp.Eq, asBigint (ScalarExpr.Aggregation(AggKind.Count, Some counted, false)), zero)
                let list = value (ScalarExpr.Conditional(noRows, lit (LiteralValue.Null t), listOf v kept)) t
                let made (writing: JsonWriting) = value (ScalarExpr.Function(ScalarFunction.JsonMade(JsonMaking.Value, [ writing ], binder.Zone), [ list.Expr ], SqlTypes.Json)) SqlTypes.Json
                match name, SqlTypes.classify v.Type with
                | "json_group_array", _ -> made (jsonWriting binder call.Arguments.Head.Span t)
                | "json_group_object", SqlTypeClass.Struct [ _; _, item ] -> made (JsonWriting.Entries(jsonWriting binder call.Arguments.[1].Span item))
                | "json_group_structure", _ ->
                    let all = ScalarExpr.Function(ScalarFunction.JsonChanged JsonChange.Structure, [ (made (jsonWriting binder call.Arguments.Head.Span t)).Expr; ScalarExprOps.unguarded ], SqlTypes.Json)
                    SqlTexts.jsonRead binder $"{name}()" JsonReading.Json span (value all SqlTypes.Json) (Some(span, value (lit (LiteralValue.Int32 0)) LogicalTypes.Int32))
                | _ -> list
        | "mode" ->
            // The value that comes most often, NULLs passed over: of several that come as often the least, or the first in the order of the values
            // where one is written (`ORDER BY x DESC`: the greatest).
            let v = single ()
            let greatest =
                match orders with
                | [] -> false
                | [ (order, _), _ ] when order.Expr = v.Expr -> order.Descending
                | (_, item) :: _ -> fail binder item.Span "mode() is ordered by its own values alone: of several that come as often it is the first in that order" (Some "Write mode(x), mode(x ORDER BY x DESC) or mode() WITHIN GROUP (ORDER BY x).")
            if SqlTypes.isNull v.Type then nullOf LogicalTypes.Null
            // (Each value once: the least or the greatest of them, of values of any type.)
            elif distinct && not framed then value (ScalarExpr.Function(ScalarFunction.ListMode greatest, [ agg AggKind.List v.Expr ], v.Type)) v.Type
            else value (agg (AggKind.Mode greatest) v.Expr) v.Type
        | "any_value" ->
            // A value of the group that is not null: its first, in the order written inside the call where there is one.
            let v = single ()
            if orders.IsEmpty then value (ScalarExpr.Aggregation(AggKind.FirstNonNull, Some v.Expr, false)) v.Type // (of the values each once the first is the same)
            else
                if distinct then fail binder span "any_value(DISTINCT ...) with ORDER BY is not supported" (Some "Leave DISTINCT out: one value is taken.")
                value (ScalarExpr.Aggregation(AggKind.FirstNonNull, Some(ScalarExpr.SortBy(v.Expr, orders |> List.map (fun ((order, _), _) -> order))), false)) v.Type
        | "first"
        | "last" ->
            // The value of the group's first or last row, NULL or not: in the order of the rows, or in the one written inside the call; with FILTER of
            // the rows its condition holds for.
            if distinct then fail binder span $"{name}(DISTINCT ...) is not supported" (Some "Leave DISTINCT out: one value is taken.")
            let v = single ()
            let kept = kept ()
            let ofRows (e: ScalarExpr) (t: LogicalType) = match kept with Some condition -> ScalarExpr.Function(ScalarFunction.Filter, [ e; condition ], t) | None -> e
            let values = ofRows v.Expr v.Type
            let values = if orders.IsEmpty then values else ScalarExpr.SortBy(values, orders |> List.map (fun ((order, key), _) -> { order with Expr = ofRows order.Expr key.Type }))
            value (ScalarExpr.Aggregation((if name = "first" then AggKind.First else AggKind.Last), Some values, false)) v.Type
        | "corr"
        | "covar_pop"
        | "covar_samp"
        | "regr_count"
        | "regr_slope"
        | "regr_intercept"
        | "regr_r2"
        | "regr_avgx"
        | "regr_avgy"
        | "regr_sxx"
        | "regr_syy"
        | "regr_sxy" ->
            // Of pairs of numbers, y first: a row without either is passed over.
            if distinct then fail binder span $"{name}(DISTINCT ...) is not supported" (Some "Take each pair once in a subquery: SELECT DISTINCT y, x FROM ...")
            match call.Arguments with
            | [ y; x ] ->
                let number (a: SqlExpr) =
                    let v = bind binder a
                    expectNumeric binder a.Span $"{name}()" v
                    v
                let y, x = number y, number x
                if name = "regr_count" then
                    let has (v: SqlValue) = ScalarExpr.Unary(UnaryOp.IsNotNull, v.Expr)
                    let counted = ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.And, has y, has x), lit (LiteralValue.Int32 1), lit (LiteralValue.Null LogicalTypes.Int32))
                    value (asBigint (ScalarExpr.Aggregation(AggKind.Count, Some counted, false))) LogicalTypes.Int64
                else
                    let measure =
                        match name with
                        | "corr" -> PairMeasure.Correlation
                        | "covar_pop" -> PairMeasure.Covariance
                        | "covar_samp" -> PairMeasure.SampleCovariance
                        | "regr_slope" -> PairMeasure.Slope
                        | "regr_intercept" -> PairMeasure.Intercept
                        | "regr_r2" -> PairMeasure.Determination
                        | "regr_avgx" -> PairMeasure.MeanX
                        | "regr_avgy" -> PairMeasure.MeanY
                        | "regr_sxx" -> PairMeasure.SquaresX
                        | "regr_syy" -> PairMeasure.SquaresY
                        | _ -> PairMeasure.Products
                    let part (field: string) (v: SqlValue) = ScalarExpr.Alias(ScalarExpr.Cast(v.Expr, LogicalTypes.Float64, false), field)
                    let pair = ScalarExpr.Function(ScalarFunction.AsStruct, [ part "y" y; part "x" x ], LogicalType.Unknown)
                    value (ScalarExpr.Aggregation(AggKind.Regression measure, Some pair, false)) LogicalTypes.Float64
            | args -> fail binder span $"{name}() takes two arguments (y and x), not {args.Length}" None
        | "arg_min"
        | "min_by"
        | "arg_max"
        | "max_by"
        | "arg_min_null"
        | "arg_max_null"
        | "arg_min_nulls_last"
        | "arg_max_nulls_last" ->
            // The value of the row whose key is the least (the greatest), of the first such row: rows without a key or
            // without a value are passed over (DuckDB's rule); none left: NULL. A NaN key is the greatest.
            // With `_null` the row's value may be NULL, with `_nulls_last` its key too, which comes behind every other. With a number the values of so many rows, as a list.
            if distinct then fail binder span $"{name}(DISTINCT ...) is not supported" None
            match call.Arguments with
            | x :: k :: ([] | [ _ ] as n) ->
                let v = bind binder x
                let key = bind binder k
                let hasValue (v: SqlValue) = ScalarExpr.Unary(UnaryOp.IsNotNull, v.Expr)
                let both (a: ScalarExpr option) (b: ScalarExpr) = match a with Some a -> Some(ScalarExpr.Binary(BinaryOp.And, a, b)) | None -> Some b
                let takesNulls, takesNullKeys = name.EndsWith "_null", name.EndsWith "_nulls_last"
                // (The rows a FILTER leaves, where it did not make the others' values NULL.)
                let has = if takesNullKeys then kept () else both (kept ()) (hasValue key)
                let order = { Expr = key.Expr; Descending = (name.StartsWith "arg_max" || name = "max_by"); NullsLast = takesNullKeys }
                match n with
                | [ n ] ->
                    if takesNulls then fail binder n.Span $"{name}() gives one value" (Some $"Write {name}s_last(value, key, n).")
                    if framed then fail binder span $"{name}() of several rows over the rows up to each row, or over a frame, is not supported" (Some "Leave ORDER BY out of OVER: the value is that of the whole partition.")
                    expectOrdered binder k.Span $"{name}()" key.Type
                    firstOf (most binder name n) v (if takesNullKeys then has else both has (hasValue v)) (order, key.Type)
                | _ ->
                let kept (e: ScalarExpr) (t: LogicalType) = match has with Some has -> ScalarExpr.Function(ScalarFunction.Filter, [ e; has ], t) | None -> e
                let ordered = ScalarExpr.SortBy(kept v.Expr v.Type, [ { order with Expr = kept key.Expr key.Type } ])
                value (ScalarExpr.Aggregation((if takesNulls || takesNullKeys then AggKind.First else AggKind.FirstNonNull), Some ordered, false)) v.Type
            | args -> fail binder span $"{name}() takes two arguments (a value and the key to choose its row by), or three (how many rows), not {args.Length}" None
        | "count_if" ->
            if distinct then fail binder span "count_if(DISTINCT ...) is not supported" (Some "Write bool_or(...) to know whether a condition holds on some row.")
            let v = expectBoolean binder span "The argument of count_if()" (single ())
            let counted = ScalarExpr.Conditional(v.Expr, lit (LiteralValue.Int32 1), lit (LiteralValue.Null LogicalTypes.Int32))
            value (asBigint (ScalarExpr.Aggregation(AggKind.Count, Some counted, false))) LogicalTypes.Int64
        | _ ->
            // Standard deviation and variance, over the values as doubles.
            let v = single ()
            expectNumeric binder span $"{name}()" v
            let kind =
                match name with
                | "stddev"
                | "stddev_samp" -> AggKind.Std 1uy
                | "stddev_pop" -> AggKind.Std 0uy
                | "variance"
                | "var_samp" -> AggKind.Var 1uy
                | _ -> AggKind.Var 0uy
            value (agg kind (ScalarExpr.Cast(v.Expr, LogicalTypes.Float64, false))) LogicalTypes.Float64

    and private orderOf (binder: SqlBinder) (item: SqlOrderItem) : SortOrder * SqlValue =
        let v = bind binder item.Expr
        let descending = item.Direction = SqlSortDirection.Descending
        // NULL is the smallest value (Q3, as LINQ): first ascending, last descending, unless written.
        let nullsLast =
            match item.Nulls with
            | SqlNullOrder.First -> false
            | SqlNullOrder.Last -> true
            | SqlNullOrder.Default -> descending
        { Expr = v.Expr; Descending = descending; NullsLast = nullsLast }, v

    /// A window's frame, a RANGE offset in the units of its one order key. No frame: the whole partition without ORDER BY,
    /// else RANGE up to the current row.
    and private frameOf (binder: SqlBinder) (window: SqlWindow) (orders: (SortOrder * SqlValue) list) : WindowFrame =
        match window.Frame with
        | None -> if orders.IsEmpty then WindowFrame.Partition else WindowFrame.Between(FrameUnit.Range, None, Some 0L)
        | Some frame ->
            let offset (e: SqlExpr) : int64 =
                let whole (text: string) =
                    match Int64.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture) with
                    | true, n when n <= (1L <<< 40) -> n
                    | _ -> fail binder e.Span $"A frame offset must be a whole number up to {1L <<< 40}" None
                match frame.Unit, e.Kind with
                | (SqlFrameUnit.Rows | SqlFrameUnit.Groups), SqlExprKind.Literal(SqlLiteral.Integer text) -> whole text
                | SqlFrameUnit.Rows, _ -> fail binder e.Span "A ROWS offset must be a whole number written as a literal" None
                | SqlFrameUnit.Groups, _ -> fail binder e.Span "A GROUPS offset must be a whole number written as a literal" None
                | SqlFrameUnit.Range, _ ->
                    let key =
                        match orders with
                        | [ (_, key) ] -> key
                        | _ -> fail binder frame.Span "A RANGE frame with an offset needs exactly one ORDER BY key" None
                    match SqlTypes.classify key.Type, e.Kind with
                    | SqlTypeClass.Integer _, SqlExprKind.Literal(SqlLiteral.Integer text) -> whole text
                    | SqlTypeClass.Decimal(_, scale), SqlExprKind.Literal((SqlLiteral.Integer text | SqlLiteral.Decimal text)) ->
                        let units = Decimal.Parse(text, CultureInfo.InvariantCulture) * pown 10m scale
                        if units <> Decimal.Truncate units then fail binder e.Span $"The offset {text} has more decimals than the ORDER BY key's {scale}" None
                        whole (string (Decimal.Truncate units))
                    | (SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Instant) as kind, SqlExprKind.Literal(SqlLiteral.Interval(text, unit)) ->
                        // The interval in the units the key counts in: whole ones, and none below 0.
                        let shown = if unit = "" then text else $"{text} {unit.ToLowerInvariant()}"
                        let perUnit =
                            match kind, key.Type with
                            | SqlTypeClass.Date, t when t = LogicalTypes.Date -> TimeSpan.TicksPerDay
                            | _, LogicalType.Arrow(:? Apache.Arrow.Types.TimestampType as t) ->
                                match t.Unit with
                                | Apache.Arrow.Types.TimeUnit.Second -> TimeSpan.TicksPerSecond
                                | Apache.Arrow.Types.TimeUnit.Millisecond -> TimeSpan.TicksPerMillisecond
                                | Apache.Arrow.Types.TimeUnit.Microsecond -> TimeSpan.TicksPerMicrosecond
                                | _ -> 0L
                            // A date of milliseconds.
                            | _ -> TimeSpan.TicksPerMillisecond
                        match (intervalOf binder e.Span text unit).Expr with
                        | ScalarExpr.Literal(LiteralValue.TimeSpan by) when by < TimeSpan.Zero -> fail binder e.Span $"The offset of a frame cannot be negative: {shown}" None
                        | ScalarExpr.Literal(LiteralValue.TimeSpan by) when perUnit = 0L && by.Ticks <= Int64.MaxValue / 100L -> by.Ticks * 100L
                        | ScalarExpr.Literal(LiteralValue.TimeSpan by) when perUnit > 0L && by.Ticks % perUnit = 0L -> by.Ticks / perUnit
                        | _ -> fail binder e.Span $"A RANGE offset of {shown} over a {SqlTypes.display key.Type} is not supported" (Some "Days (and for timestamps hours, minutes, seconds) are.")
                    | (SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Instant), _ ->
                        fail binder e.Span "A RANGE offset over a date or a timestamp is an interval: INTERVAL '7' DAY" None
                    | (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _), _ -> fail binder e.Span "A RANGE offset must be a number written as a literal" None
                    | _ -> fail binder frame.Span $"A RANGE frame with an offset needs a number, a date or a timestamp to order by, not {SqlTypes.display key.Type}" None
            let bound (b: SqlFrameBound) (isStart: bool) =
                match b with
                | SqlFrameBound.UnboundedPreceding when isStart -> None
                | SqlFrameBound.UnboundedFollowing when not isStart -> None
                | SqlFrameBound.UnboundedPreceding
                | SqlFrameBound.UnboundedFollowing -> fail binder frame.Span "A frame starts at UNBOUNDED PRECEDING and ends at UNBOUNDED FOLLOWING, not the other way" None
                | SqlFrameBound.CurrentRow -> Some 0L
                | SqlFrameBound.Preceding e -> Some(-(offset e))
                | SqlFrameBound.Following e -> Some(offset e)
            let start = bound frame.Start true
            let finish = frame.End |> Option.map (fun e -> bound e false) |> Option.defaultValue (Some 0L)
            match start, finish with
            | Some s, Some f when s > f -> fail binder frame.Span "This frame starts after it ends, so it never holds a row" None
            | _ -> ()
            if frame.Unit = SqlFrameUnit.Range && orders.IsEmpty && (start, finish) <> (None, None) then
                fail binder frame.Span "A RANGE frame needs ORDER BY in its window" None
            if frame.Unit = SqlFrameUnit.Rows && orders.IsEmpty && (start, finish) <> (None, None) then
                fail binder frame.Span "A ROWS frame needs ORDER BY in its window" None
            let whole =
                match start, finish with
                | None, None -> WindowFrame.Partition
                | _ ->
                    let unit =
                        match frame.Unit with
                        | SqlFrameUnit.Rows -> FrameUnit.Rows
                        | SqlFrameUnit.Groups -> FrameUnit.Groups
                        | SqlFrameUnit.Range -> FrameUnit.Range
                    WindowFrame.Between(unit, start, finish)
            match frame.Exclude with
            | Some excluded -> WindowFrame.Excluding(whole, excluded)
            | None -> whole

    and private bindWindow (binder: SqlBinder) (span: SqlSpan) (name: string) (call: SqlFunctionCall) (window: SqlWindow) : SqlValue =
        // (A query's WINDOW clause is written into the windows naming it before they are bound.)
        match window.Base with
        | Some named -> fail binder named.Span $"No window named {named.Text} in this query" (Some "Name it in the query's WINDOW clause: WINDOW w AS (...).")
        | None -> ()
        let inWindow = { binder with WindowsRefused = Some "inside a window function" }
        let partition = window.PartitionBy |> List.map (fun p -> (bind inWindow p).Expr)
        let orders = window.OrderBy |> List.map (orderOf inWindow)
        let sorts = orders |> List.map fst
        let windowed (order: SortOrder list) (frame: WindowFrame) (e: ScalarExpr) =
            let window = ScalarExpr.Window(e, partition, order, frame)
            match binder.WindowRefusal window with
            | Some(reason, suggestion) -> fail binder span (name + reason) suggestion
            | None -> window
        let scan = binder.Catalog.FindFunction name |> Option.filter _.Scans
        if scan.IsSome then
            if orders.IsEmpty then fail binder span $"{name}() needs ORDER BY in its window" None
            match window.Frame with
            | Some frame -> fail binder frame.Span $"{name}() goes through the whole partition, from its first row to its last: its window has no frame" None
            | None -> ()
            if call.IgnoreNulls then fail binder span $"{name}() is given nulls as its parameters have it" (Some "Leave out IGNORE NULLS.")
            let called = catalogFunction inWindow span name scan.Value call.Arguments
            let rec placed (e: ScalarExpr) =
                match e with
                | ScalarExpr.Udf(_, _, _, UdfInvoker.Scan _) -> windowed sorts WindowFrame.Partition e
                // (What is made of its value: a UUID, an enum's name.)
                | ScalarExpr.Function(fn, list :: bodies, t) when ScalarExprOps.hasElementLambda fn -> ScalarExpr.Function(fn, placed list :: bodies, t)
                | _ -> ScalarExprOps.mapChildren placed e
            value (placed called.Expr) called.Type
        elif rankNames.Contains name then
            if not call.Arguments.IsEmpty then fail binder span $"{name}() takes no arguments" None
            if orders.IsEmpty then fail binder span $"{name}() needs ORDER BY in its window" None
            let method =
                match name with
                | "rank" -> RankMethod.Min
                | "dense_rank" -> RankMethod.Dense
                | _ -> RankMethod.Ordinal
            let rank = ScalarExpr.Function(ScalarFunction.Rank(method, None), [], LogicalType.Unknown)
            value (ScalarExpr.Cast(windowed sorts WindowFrame.Partition rank, LogicalTypes.Int64, false)) LogicalTypes.Int64
        elif distributionNames.Contains name then
            if orders.IsEmpty then fail binder span $"{name}() needs ORDER BY in its window" None
            let i64 (n: int64) = lit (LiteralValue.Int64 n)
            let wide (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
            let ranked (method: RankMethod) = wide (windowed sorts WindowFrame.Partition (ScalarExpr.Function(ScalarFunction.Rank(method, None), [], LogicalType.Unknown)))
            let rows = windowed [] WindowFrame.Partition (wide (ScalarExpr.Aggregation(AggKind.Len, None, false)))
            let bin (op: BinaryOp) (a: ScalarExpr) (b: ScalarExpr) = ScalarExpr.Binary(op, a, b)
            let asDouble (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Float64, false)
            match name with
            | "ntile" ->
                // The partition's rows in n buckets as even as they go, the larger ones first: with r rows over, the
                // first r buckets hold one row more.
                let n =
                    match call.Arguments |> List.map (bind inWindow) with
                    | [ { Expr = ScalarExpr.Literal(LiteralValue.Int32 n) } ] when n > 0 -> i64 (int64 n)
                    | _ -> fail binder span "ntile() takes the number of buckets, a whole number above 0 written as a literal" None
                let position = bin BinaryOp.Subtract (ranked RankMethod.Ordinal) (i64 1L)
                let small = bin BinaryOp.TruncatedDivide rows n
                let larger = bin BinaryOp.Modulo rows n
                let inLarger = bin BinaryOp.Multiply larger (bin BinaryOp.Add small (i64 1L))
                // (More buckets than rows: every row is in a larger bucket, and the size divided by is not 0.)
                let divisor = ScalarExpr.Conditional(bin BinaryOp.Eq small (i64 0L), i64 1L, small)
                let bucket =
                    ScalarExpr.Conditional(bin BinaryOp.Lt position inLarger,
                        bin BinaryOp.TruncatedDivide position (bin BinaryOp.Add small (i64 1L)),
                        bin BinaryOp.Add larger (bin BinaryOp.TruncatedDivide (bin BinaryOp.Subtract position inLarger) divisor))
                value (bin BinaryOp.Add bucket (i64 1L)) LogicalTypes.Int64
            | _ ->
                if not call.Arguments.IsEmpty then fail binder span $"{name}() takes no arguments" None
                if name = "percent_rank" then
                    // The share of the partition's other rows before the row: (rank - 1) / (rows - 1), 0 in a partition of one.
                    let before = asDouble (bin BinaryOp.Subtract (ranked RankMethod.Min) (i64 1L))
                    let others = asDouble (bin BinaryOp.Subtract rows (i64 1L))
                    value (ScalarExpr.Conditional(bin BinaryOp.Eq rows (i64 1L), lit (LiteralValue.Float64 0.0), bin BinaryOp.Divide before others)) LogicalTypes.Float64
                else
                    // The share of the partition's rows up to the row and its peers.
                    value (bin BinaryOp.Divide (asDouble (ranked RankMethod.Max)) (asDouble rows)) LogicalTypes.Float64
        elif name = "lag" || name = "lead" then
            if orders.IsEmpty then fail binder span $"{name}() needs ORDER BY in its window" None
            let args = call.Arguments |> List.map (bind inWindow)
            if args.IsEmpty || args.Length > 3 then fail binder span $"{name}() takes 1 to 3 arguments, not {args.Length}" None
            let n =
                if args.Length < 2 then 1L
                else
                    match args.[1].Expr with
                    | ScalarExpr.Literal(LiteralValue.Int32 n) when n >= 0 -> int64 n
                    | _ -> fail binder call.Arguments.[1].Span $"The offset of {name}() must be a whole number (0 or more) written as a literal" None
            let x, fallback, t =
                if args.Length < 3 then args.[0], None, args.[0].Type
                else
                    let a, b, t = unify binder span "combine" args.[0] args.[2]
                    a, Some b, t
            let moved (shift: ScalarFunction) (e: ScalarExpr) =
                ScalarExpr.Function(shift, [ e; lit (LiteralValue.Int64(if name = "lag" then n else -n)) ], LogicalType.Unknown)
            let result =
                match fallback with
                | _ when n = 0L -> x.Expr
                // The n-th value before or after the row that is not null; null without one, where the default goes.
                | _ when call.IgnoreNulls ->
                    let found = windowed sorts WindowFrame.Partition (moved ScalarFunction.ShiftNonNull x.Expr)
                    match fallback with
                    | Some d -> ScalarExpr.Coalesce [ found; d.Expr ]
                    | None -> found
                | None -> windowed sorts WindowFrame.Partition (moved ScalarFunction.Shift x.Expr)
                // The default only where the row is outside the partition (not where its value is null): a test that is
                // never null, moved alike, is null there.
                | Some d ->
                    let outside = ScalarExpr.Unary(UnaryOp.IsNull, moved ScalarFunction.Shift (ScalarExpr.Unary(UnaryOp.IsNull, x.Expr)))
                    windowed sorts WindowFrame.Partition (ScalarExpr.Conditional(outside, d.Expr, moved ScalarFunction.Shift x.Expr))
            value result t
        elif name = "fill" then
            if call.IgnoreNulls then fail binder span "fill() takes the values that are not NULL anyway" (Some "Leave out IGNORE NULLS.")
            match call.Arguments, orders with
            | [ a ], [ _, key ] ->
                let x = bind inWindow a
                match SqlAggregateParts.onLine x, SqlAggregateParts.onLine key with
                | Some(y, back), Some(place, _) ->
                    let at (offset: int) (e: ScalarExpr) = windowed sorts WindowFrame.Partition (ScalarExpr.Function(ScalarFunction.ShiftNonNull, [ e; lit (LiteralValue.Int64(int64 offset)) ], LogicalType.Unknown))
                    value (ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNotNull, x.Expr), x.Expr, back RoundMode.ToZero (SqlAggregateParts.onLineThrough at place y))) x.Type
                | None, _ -> fail binder a.Span $"fill() takes numbers, dates or times, not {SqlTypes.display x.Type}" None
                | _ -> fail binder window.OrderBy.Head.Expr.Span $"fill() goes by a number, a date or a time, not by {SqlTypes.display key.Type}" None
            | [ _ ], _ -> fail binder span "fill() needs one ORDER BY key in its window, by which the missing values lie between the others" None
            | args, _ -> fail binder span $"fill() takes one argument, not {args.Length}" None
        elif name = "first_value" || name = "last_value" then
            let x =
                match call.Arguments with
                | [ a ] -> bind inWindow a
                | args -> fail binder span $"{name}() takes one argument, not {args.Length}" None
            let kind =
                match name, call.IgnoreNulls with
                | "first_value", false -> AggKind.First
                | "first_value", true -> AggKind.FirstNonNull
                | _, false -> AggKind.Last
                | _, true -> AggKind.LastNonNull
            value (windowed sorts (frameOf binder window orders) (ScalarExpr.Aggregation(kind, Some x.Expr, false))) x.Type
        elif name = "nth_value" then
            let x, n =
                match call.Arguments with
                | [ a; n ] ->
                    match (bind inWindow n).Expr with
                    | ScalarExpr.Literal(LiteralValue.Int32 count) when count > 0 -> bind inWindow a, int64 count
                    | _ -> fail binder n.Span "nth_value() takes the number of the row in its frame, a whole number above 0 written as a literal" None
                | args -> fail binder span $"nth_value() takes two arguments (a value and the number of the row), not {args.Length}" None
            let missing = lit (LiteralValue.Null x.Type)
            let frame = frameOf binder window orders
            if n > 1L && frame.IsExcluding then
                fail binder span "nth_value() over a frame with EXCLUDE is not supported" (Some "first_value() and last_value() are.")
            // The rows of a frame lie together: its n-th is the one n - 1 behind its first, if it has as many (with IGNORE NULLS, of the rows with a
            // value). The value behind each row is a window of its own, which the query works out beneath this one.
            let behind (shift: ScalarFunction) = windowed sorts WindowFrame.Partition (ScalarExpr.Function(shift, [ x.Expr; lit (LiteralValue.Int64(1L - n)) ], LogicalType.Unknown))
            let nth =
                match n, call.IgnoreNulls with
                | 1L, _ -> x.Expr
                | _, false -> behind ScalarFunction.Shift
                | _, true -> ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, x.Expr), missing, behind ScalarFunction.ShiftNonNull)
            let first = windowed sorts frame (ScalarExpr.Aggregation((if call.IgnoreNulls then AggKind.FirstNonNull else AggKind.First), Some nth, false))
            if n = 1L || frame = WindowFrame.Partition then value first x.Type
            else
                let rows = if call.IgnoreNulls then ScalarExpr.Aggregation(AggKind.Count, Some x.Expr, false) else ScalarExpr.Aggregation(AggKind.Len, None, false)
                let count = windowed sorts frame (ScalarExpr.Cast(rows, LogicalTypes.Int64, false))
                value (ScalarExpr.Conditional(ScalarExpr.Binary(BinaryOp.GtEq, count, lit (LiteralValue.Int64 n)), first, missing)) x.Type
        elif name = "single" then fail binder span "single() over a window is not supported" (Some "Group the rows in a query of its own: SELECT k, single(x) AS x FROM t GROUP BY k, and join it.")
        elif aggregateNames.Contains name then
            // An aggregate with OVER computes over its window; its arguments bind where the window is, so over groups
            // in an aggregating query (`avg(sum(x)) OVER ()` averages the groups' sums).
            let frame = frameOf binder window orders
            let whole = (frame = WindowFrame.Partition)
            let ofARow = (name = "first" || name = "last")
            // Over the whole partition the window's order is that of the rows the call reads, behind its own.
            let call = if whole && (listNames.Contains name || ofARow) then { call with OrderBy = call.OrderBy @ window.OrderBy } else call
            let over = aggregate inWindow span name call (not whole)
            // Over the whole partition an aggregate reads no order.
            value (windowed (if frame = WindowFrame.Partition then [] else sorts) frame over.Expr) over.Type
        else fail binder span $"{name}() is not a window function" None

    /// Values that meet in one type: a list written without a value of a type (`[]`, `[NULL]`) is of the type the others say.
    and private bindTogether (binder: SqlBinder) (what: string) (values: SqlExpr list) : SqlValue list =
        let typedAs = typedAs (fun span t -> fail binder span $"Cannot {what} a list and {SqlTypes.display t}" None)
        // (Of no size: one without items is none of a fixed size.)
        let rec ofNoSize (t: LogicalType) =
            match SqlTypes.classify t with
            | SqlTypeClass.List item -> LogicalType.ListOf(ofNoSize item)
            | _ -> t
        let bound = values |> List.map (fun e -> if isUntyped e then None else Some(bind binder e))
        let said =
            bound
            |> List.choose id
            |> List.map (fun v -> v.Type)
            |> List.filter (SqlTypes.isNull >> not)
            |> function [] -> None | types -> types |> List.reduce (fun a b -> SqlTypes.common a b |> Option.defaultValue a) |> Some
        List.map2 (fun e v ->
            match v, said with
            | Some v, _ -> v
            | None, Some t -> typedAs (ofNoSize t) e
            | None, None -> bind binder e) values bound

    /// The body of a function of a list's items, which reads what `named` names of the item: these first, then the columns of the row the list is of (one of such a name is reached by its table's
    /// name alone).
    and private boundOfItem (binder: SqlBinder) (named: SqlColumn list) (names: SqlIdentifier list) (item: SqlIdentifier) (body: SqlExpr) (bodySpan: SqlSpan) : SqlValue =
        let around (c: SqlColumn) =
            { c with
                Internal = (match c.Internal with ScalarExprOps.Element out -> ScalarExprOps.elementName (out + 1) | name -> name)
                Unqualified = c.Unqualified && not (names |> List.exists (fun name -> SqlNames.matches name c.Name)) }
        let scope =
            { binder.Scope with
                Relations =
                    { Name = None; Columns = named; Within = []; IsItem = false }
                    :: (binder.Scope.Relations |> List.map (fun r -> { r with Columns = r.Columns |> List.map around })) }
        let inner =
            { binder with
                Scope = scope
                Aggregates = (match binder.Aggregates with SqlAggregates.Refused _ -> SqlAggregates.Refused "for each item of a list" | grouped -> grouped)
                WindowsRefused = Some "for each item of a list" }
        let made = bind inner body
        if LogicalPlanOps.subqueryReadsElement made.Expr then fail binder bodySpan $"A subquery that reads the item ({item.Text}) is not supported: it is another one for each item of a list" (Some "Unnest the list, and join.")
        made

    /// `list_reduce(list, (state, x) -> state, first)`: the state the items lead to, one after another, from `first` on; without it from the first item on, which is then the state the second one meets.
    /// The state is of the type that its first one and what is made of that meet in.
    and private reduced (binder: SqlBinder) (span: SqlSpan) (name: string) (call: SqlFunctionCall) : SqlValue =
        let written = $"{name}(list, (state, x) -> ...) or {name}(list, (state, x) -> ..., first)"
        let list, (state, item, number, body, bodySpan), first =
            let lambda (e: SqlExpr) =
                match e.Kind with
                | SqlExprKind.Lambda([ state; item ], body) -> state, item, None, body, e.Span
                | SqlExprKind.Lambda([ state; item; number ], body) -> state, item, Some number, body, e.Span
                | SqlExprKind.Lambda _ -> fail binder e.Span $"{name}() leads a state through the items of a list: its function names the state and the item, and may name the item's number" (Some "Write (state, x) -> ..., or (state, x, i) -> ...")
                | _ -> fail binder e.Span $"{name}() takes a list and what an item makes of the state before it" (Some $"Write {written}.")
            match call.Arguments with
            | [ list; next ] -> list, lambda next, None
            | [ list; next; first ] -> list, lambda next, Some first
            | arguments -> fail binder span $"{name}() takes 2 or 3 arguments, not {arguments.Length}" (Some $"Write {written}.")
        let l = ofAnySize (bind binder list)
        match SqlTypes.classify l.Type with
        | SqlTypeClass.Null -> nullOf LogicalTypes.Null
        | SqlTypeClass.List itemType ->
            let start = first |> Option.map (fun e -> e.Span, bind binder e)
            let column (name: SqlIdentifier) (field: string) (t: LogicalType) = { Name = name.Text; Internal = ""; Type = t; Field = Some field; Unqualified = true }
            let nextOf (stateType: LogicalType) =
                let named = [ column state ScalarExprOps.FoldState stateType; column item ScalarExprOps.FoldItem itemType ] @ [ for n in Option.toList number -> column n ScalarExprOps.FoldNumber LogicalTypes.Int64 ]
                boundOfItem binder named ([ state; item ] @ Option.toList number) item body bodySpan
            let begins = match start with Some(_, start) -> start.Type | None -> itemType
            let made = nextOf begins
            let stateType =
                match SqlTypes.common begins made.Type with
                | Some t -> t
                | None ->
                    fail binder body.Span $"The state of {name}() begins as {SqlTypes.display begins}, and what is made of it is {SqlTypes.display made.Type}"
                        (Some(if first.IsNone then "The first item is the first state: give another one as the third argument." else "The state has one type: convert one of them with CAST."))
            // (Once: what is made of the wider state may be wider still, as each product of decimals is, and is brought back to it.)
            let made = if stateType.Display = begins.Display then made else nextOf stateType
            let next = if SqlTypes.isNull made.Type then nullOf stateType elif (SqlTypes.common stateType made.Type).IsNone then made else castTo binder body.Span body.Span made stateType false
            let start, next =
                match start with
                | Some(at, start) -> Some(convert binder at start stateType), next.Expr
                | None when stateType.Display = itemType.Display -> None, next.Expr
                | None ->
                    // The first item is the first state, of a type its list has not: nothing is made of it.
                    let first = value (ScalarExpr.Function(ScalarFunction.ListGet, [ l.Expr; lit (LiteralValue.Int64 0L) ], itemType)) itemType
                    let isFirst = ScalarExpr.Binary(BinaryOp.Eq, ScalarExprOps.foldPart ScalarExprOps.FoldNumber LogicalTypes.Int64, lit (LiteralValue.Int64 1L))
                    Some(convert binder list.Span first stateType), ScalarExpr.Conditional(isFirst, ScalarExprOps.foldPart ScalarExprOps.FoldState stateType, next.Expr)
            // (Its type is the literal's own only once it is cast.)
            let typed (v: SqlValue) = match v.Expr with ScalarExpr.Literal _ -> ScalarExpr.Cast(v.Expr, v.Type, true) | e -> e
            let folded = ScalarExprOps.listFold l.Expr (start |> Option.map typed) stateType next
            match first with
            | Some _ -> value folded stateType
            | None ->
                let error = { Kind = QueryErrorKind.InvalidOperation; Message = $"{name}() of a list without items has no first state: give it one, {name}(list, (state, x) -> ..., first)" }
                let count = ScalarExpr.Coalesce [ ScalarExpr.Function(ScalarFunction.ListLen, [ l.Expr ], LogicalTypes.UInt32); lit (LiteralValue.UInt32 1u) ]
                value (ScalarExpr.Function(ScalarFunction.AssertCount { Min = 1L; Max = None; TooFew = error; TooMany = error }, [ count; folded; ScalarExprOps.unguarded ], stateType)) stateType
        | _ -> fail binder list.Span $"{name}() takes a list, not {SqlTypes.display l.Type}" None

    /// `list_transform(list, x -> value)`: the value of each item, in order; `list_filter(list, x -> condition)`: the items the
    /// condition is true for (not those it is false or NULL for). NULL for a NULL list. The body reads its item and the row's columns.
    and private ofItems (binder: SqlBinder) (span: SqlSpan) (name: string) (call: SqlFunctionCall) : SqlValue =
        let list, item, number, body, bodySpan =
            match call.Arguments with
            | [ list; { Kind = SqlExprKind.Lambda([ item ], body) } as lambda ] -> list, item, None, body, lambda.Span
            | [ list; { Kind = SqlExprKind.Lambda([ item; number ], body) } as lambda ] -> list, item, Some number, body, lambda.Span
            | [ _; { Kind = SqlExprKind.Lambda(_, _) } as lambda ] ->
                fail binder lambda.Span $"{name}() works out a value for each item, by its name and that of its number" (Some "Write x -> ..., or (x, i) -> ...")
            | [ _; other ] -> fail binder other.Span $"{name}() takes a list and what is worked out for each item of it" (Some $"Write {name}(list, x -> ...).")
            | arguments -> fail binder span $"{name}() takes 2 argument(s), not {arguments.Length}" (Some $"Write {name}(list, x -> ...).")
        let filters = name.EndsWith "filter"
        let l = ofAnySize (bind binder list)
        match SqlTypes.classify l.Type with
        | SqlTypeClass.Null -> nullOf LogicalTypes.Null
        | SqlTypeClass.List itemType ->
            // With a name for its number an item is the first field of a struct, the number the second.
            let named =
                match number with
                | None -> [ { Name = item.Text; Internal = ""; Type = itemType; Field = None; Unqualified = true } ]
                | Some number ->
                    [ { Name = item.Text; Internal = ""; Type = itemType; Field = Some ItemField; Unqualified = true }
                      { Name = number.Text; Internal = ""; Type = LogicalTypes.Int64; Field = Some NumberField; Unqualified = true } ]
            let items = if number.IsSome then (sideBySide [ ItemField, l.Expr, itemType ] (Some NumberField)).Expr else l.Expr
            let made = boundOfItem binder named (item :: Option.toList number) item body bodySpan
            if filters then
                match SqlTypes.classify made.Type with
                | SqlTypeClass.Boolean
                | SqlTypeClass.Null -> ()
                | _ -> fail binder body.Span $"{name}() takes a condition, not {SqlTypes.display made.Type}" None
                let kept = ScalarExpr.Function(ScalarFunction.ListFilter, [ items; ScalarExpr.Cast(made.Expr, LogicalTypes.Boolean, false) ], (if number.IsSome then LogicalType.Unknown else l.Type))
                value (if number.IsSome then ScalarExpr.Function(ScalarFunction.ListEval, [ kept; fieldOf (ScalarExpr.Column "") (ItemField, itemType) ], l.Type) else kept) l.Type
            elif SqlTypes.isNull made.Type then fail binder bodySpan "A list of NULLs has no item type" (Some $"Give the value one: CAST(NULL AS INTEGER).")
            else
                let t = LogicalType.ListOf made.Type
                value (ScalarExpr.Function(ScalarFunction.ListEval, [ items; made.Expr ], t)) t
        | _ -> fail binder list.Span $"{name}() takes a list, not {SqlTypes.display l.Type}" None

    /// What range or generate_series is given, as BIGINTs: refused where one is no whole number, or the step is 0 as it is written. Of dates, where one is a date
    /// or the step an interval. (`hold`: a value that is read more than once, by a name for it, as the column it is worked out in once.)
    and internal seriesNumbers (binder: SqlBinder) (series: SqlSeries) (hold: string -> ScalarExpr -> ScalarExpr) : SqlSeriesNumbers =
        let given = series.Arguments |> List.map (fun argument -> argument, bind binder argument)
        let isOfDates (v: SqlValue) = match SqlTypes.classify v.Type with SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Instant | SqlTypeClass.Interval -> true | _ -> false
        if given |> List.exists (snd >> isOfDates) then seriesDates binder series given hold
        else
            let numberType = seriesType binder series
            let number (argument: SqlExpr, v: SqlValue) =
                match v.Expr with
                | _ when SqlTypes.isNull v.Type -> lit (LiteralValue.Null LogicalTypes.Int64)
                | _ when not (SqlTypes.isInteger v.Type) ->
                    fail binder argument.Span $"{series.Name} takes whole numbers, or dates, not a value of type {SqlTypes.display v.Type}" (if SqlTypes.isNumeric v.Type then Some "Cast it: CAST(x AS BIGINT)." else None)
                | ScalarExpr.Literal(LiteralValue.Int32 n) -> lit (LiteralValue.Int64(int64 n))
                | _ -> (castTo binder argument.Span argument.Span v LogicalTypes.Int64 false).Expr
            let first, stop, step =
                match given |> List.map number with
                | [ stop ] -> lit (LiteralValue.Int64 0L), stop, lit (LiteralValue.Int64 1L)
                | [ first; stop ] -> first, stop, lit (LiteralValue.Int64 1L)
                | [ first; stop; step ] -> first, stop, step
                | _ -> failwith "[Samidare Bug] A series of no numbers."
            if step = lit (LiteralValue.Int64 0L) then
                fail binder (List.last series.Arguments).Span $"The step of {series.Name} is 0" (Some "Its numbers never come to the stop: a step is above 0, or below it to count down.")
            { IncludesStop = series.IncludesStop; First = first; Stop = stop; Step = step; Item = SqlSeriesItem.Number numberType }

    /// The dates of range(start, stop, INTERVAL ...) by their numbers: by days those from 1970-01-01, by months those from the start.
    and private seriesDates (binder: SqlBinder) (series: SqlSeries) (given: (SqlExpr * SqlValue) list) (hold: string -> ScalarExpr -> ScalarExpr) : SqlSeriesNumbers =
        let name = series.Name
        let written = $"{name}(DATE '2024-01-01', DATE '2024-12-31', INTERVAL 1 DAY)"
        match series.Type with
        | Some t -> fail binder t.Span $"The type := ... of {name} is that of whole numbers; of dates it gives dates" (Some "Leave it out, and cast the dates.")
        | None -> ()
        let first, stop, (stepExpr, step) =
            match given with
            | [ first; stop; step ] -> first, stop, step
            | _ -> fail binder (fst (List.last given)).Span $"{name} takes of dates a start, a stop and a step" (Some $"As in {written}.")
        let int64 (n: int64) = lit (LiteralValue.Int64 n)
        let noInt64 = lit (LiteralValue.Null LogicalTypes.Int64)
        // (A date that is known is a literal: the backend makes the rows of a series of those.)
        let date (what: string) (argument: SqlExpr, v: SqlValue) =
            match SqlTypes.classify v.Type with
            | SqlTypeClass.Null -> lit (LiteralValue.Null LogicalTypes.Date)
            | SqlTypeClass.Date -> (match constantDate v.Expr with Some known -> lit known | None -> hold what v.Expr)
            | SqlTypeClass.Instant
            | SqlTypeClass.Timestamp -> fail binder argument.Span $"{name} gives dates or whole numbers, no timestamps" (Some "Cast it: CAST(x AS DATE).")
            | _ -> fail binder argument.Span $"The {what} of {name} is a value of type {SqlTypes.display v.Type}, and beside it is a date or an interval" (Some $"As in {written}.")
        let first, stop = date "start" first, date "stop" stop
        let step, byMonths =
            match step.Expr with
            | _ when SqlTypes.isNull step.Type -> None, false
            | ScalarExpr.Literal(LiteralValue.TimeSpan by) when by.Ticks % TimeSpan.TicksPerDay = 0L -> Some(int64 (by.Ticks / TimeSpan.TicksPerDay)), false
            | ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ ScalarExpr.Literal(LiteralValue.Int32 n) ], _) -> Some(int64 (Operators.int64 n)), true
            | _ -> fail binder stepExpr.Span $"The step of {name} is an interval of days, months or years, written out" (Some "As in INTERVAL 1 MONTH, or INTERVAL '-7' DAY to count down.")
        if step = Some(int64 0L) then
            fail binder stepExpr.Span $"The step of {name} is 0" (Some "Its dates never come to the stop: a step is above 0, or below it to count down.")
        let wide (e: ScalarExpr) = ScalarExpr.Cast(e, LogicalTypes.Int64, false)
        let numbers = { IncludesStop = series.IncludesStop; First = noInt64; Stop = noInt64; Step = defaultArg step (int64 1L); Item = SqlSeriesItem.Day }
        let isDown = match step with Some(ScalarExpr.Literal(LiteralValue.Int64 n)) -> n < 0L | _ -> false
        match first, stop with
        | ScalarExpr.Literal(LiteralValue.Null _), _
        | _, ScalarExpr.Literal(LiteralValue.Null _) -> numbers
        | _ when step.IsNone -> numbers
        | _ when not byMonths ->
            let days (d: ScalarExpr) = match d with ScalarExpr.Literal(LiteralValue.Date d) -> int64 (Operators.int64 (d.DayNumber - Kaminari.Sazanami.Text.IsoTemporal.UnixEpochDayNumber)) | _ -> wide (SqlFunctions.daysOf d)
            { numbers with First = days first; Stop = days stop }
        | _ ->
            // The last number is that of the months between the two months, or one before it where the date so many months from the start is past the stop.
            let last =
                match first, stop with
                | ScalarExpr.Literal(LiteralValue.Date a), ScalarExpr.Literal(LiteralValue.Date b) ->
                    let months = 12 * (b.Year - a.Year) + b.Month - a.Month
                    let reached = a.AddMonths months
                    let isPast = (if isDown then reached < b else reached > b) || (not series.IncludesStop && reached = b)
                    int64 (Operators.int64 (if not isPast then months elif isDown then months + 1 else months - 1))
                | _ ->
                    let monthsOf (d: ScalarExpr) =
                        let part (f: ScalarFunction) = wide (SqlFunctions.datePart f d)
                        ScalarExpr.Binary(BinaryOp.Add, ScalarExpr.Binary(BinaryOp.Multiply, part ScalarFunction.DtYear, int64 12L), part ScalarFunction.DtMonth)
                    let months = hold "months" (ScalarExpr.Binary(BinaryOp.Subtract, monthsOf stop, monthsOf first))
                    let reached = ScalarExpr.Function(ScalarFunction.DtOffsetMonths, [ first; ScalarExpr.Cast(months, LogicalTypes.Int32, false) ], LogicalTypes.Date)
                    let past = match isDown, series.IncludesStop with | false, true -> BinaryOp.Gt | false, false -> BinaryOp.GtEq | true, true -> BinaryOp.Lt | true, false -> BinaryOp.LtEq
                    ScalarExpr.Conditional(ScalarExpr.Binary(past, reached, stop), ScalarExpr.Binary((if isDown then BinaryOp.Add else BinaryOp.Subtract), months, int64 1L), months)
            { numbers with IncludesStop = true; First = int64 0L; Stop = last; Item = SqlSeriesItem.MonthsFrom first }

    /// The type of the numbers of range or generate_series: an integer type.
    and private seriesType (binder: SqlBinder) (series: SqlSeries) : LogicalType =
        match series.Type with
        | None -> LogicalTypes.Int64
        | Some written ->
            match SqlTypes.ofTypeName written with
            | Some known when (SeriesSource.Bounds known).IsSome -> known
            | _ -> fail binder written.Span $"The numbers of {series.Name} are of an integer type" (Some "type := INTEGER, or TINYINT, SMALLINT, BIGINT and those without a sign.")

    /// `list_zip(a, b, ...)`, which the parser gives as a struct of the lists by their names: structs of their first items, of their second ones, ..., as many as
    /// the longest list has, or with TRUE behind them as the shortest. Lists that are all NULL give a list without items.
    and private zip (binder: SqlBinder) (call: SqlFunctionCall) : SqlValue =
        let lists, shortest =
            match call.Arguments with
            | [ { Kind = SqlExprKind.StructLiteral lists } ] -> lists, false
            | [ { Kind = SqlExprKind.StructLiteral lists }; { Kind = SqlExprKind.Literal(SqlLiteral.Boolean shortest) } ] -> lists, shortest
            | _ -> failwith "[Samidare Bug] list_zip() without its lists."
        let fields =
            lists
            |> List.map (fun (name, e) ->
                let v = ofAnySize (bind binder e)
                match SqlTypes.classify v.Type with
                | SqlTypeClass.List item when not (SqlTypes.isNull item) -> name.Text, v.Expr, item
                | SqlTypeClass.List _
                | SqlTypeClass.Null -> fail binder e.Span "list_zip() needs to know the type of each list's items" (Some "Give it one: CAST(NULL AS INTEGER[]), CAST([] AS INTEGER[]).")
                | _ -> fail binder e.Span $"list_zip() takes lists, not {SqlTypes.display v.Type}" (Some "Behind the lists it takes TRUE or FALSE, written out: whether it ends with the shortest list."))
        let zipped = zipped shortest fields
        let item = match SqlTypes.classify zipped.Type with SqlTypeClass.List item -> item | t -> failwith $"[Samidare Bug] list_zip() gives {t}."
        value (ScalarExpr.Coalesce [ zipped.Expr; lit (LiteralValue.EmptyList item) ]) zipped.Type

    /// What a function says of two lists of numbers taken as vectors: of FLOAT items both a FLOAT, else a DOUBLE. NULL for a NULL list; two lists of
    /// different lengths and a NULL item fail the query. `shown` is what is written, `measure` the function's name without what it is a function of.
    and private ofVectors (binder: SqlBinder) (shown: string) (measure: string) (arguments: SqlExpr list) : SqlValue =
        let vectors = bindTogether binder "measure" arguments
        let itemOf (e: SqlExpr) (v: SqlValue) =
            match SqlTypes.classify v.Type with
            | SqlTypeClass.Null -> None
            | SqlTypeClass.List item when SqlTypes.isNumeric item || SqlTypes.isNull item -> Some item
            | _ -> fail binder e.Span $"{shown} takes two lists of numbers, not {SqlTypes.display v.Type}" (if shown.StartsWith '<' then None else Some "A vector is a list of FLOAT or DOUBLE items: FLOAT[3], DOUBLE[].")
        let items = List.map2 itemOf arguments vectors
        let isFloat (item: LogicalType option) = match item |> Option.map SqlTypes.classify with None | Some(SqlTypeClass.Floating 32) -> true | _ -> false
        let t = if items |> List.exists Option.isSome && items |> List.forall isFloat then LogicalTypes.Float32 else LogicalTypes.Float64
        match vectors |> List.map (fun v -> SqlTypes.fixedSize v.Type) with
        | [ Some x; Some y ] when x <> y ->
            fail binder arguments.[1].Span $"{shown} takes two vectors of one length, not of {x} items and of {y}" None
        | _ -> ()
        if items |> List.exists Option.isNone then nullOf t
        else
            let lists = List.map2 (fun (e: SqlExpr) v -> (convert binder e.Span v (LogicalType.ListOf t)).Expr) arguments vectors
            let measured metric = ScalarExprOps.vectorDistance metric t ScalarExprOps.unguarded lists.[0] lists.[1]
            let expr =
                match measure with
                | "distance" -> measured VectorMetric.Euclidean
                | "cosine_similarity" -> measured VectorMetric.CosineSimilarity
                | "cosine_distance" ->
                    let one = lit (if t = LogicalTypes.Float32 then LiteralValue.Float32 1.0f else LiteralValue.Float64 1.0)
                    ScalarExpr.Binary(BinaryOp.Subtract, one, measured VectorMetric.CosineSimilarity)
                | "inner_product" | "dot_product" -> measured VectorMetric.InnerProduct
                | _ -> ScalarExpr.Unary(UnaryOp.Negate, measured VectorMetric.InnerProduct)
            value expr t

    /// A call of a function of the catalog.
    and private catalogFunction (binder: SqlBinder) (span: SqlSpan) (name: string) (called: SqlFunction) (arguments: SqlExpr list) : SqlValue =
        if arguments.Length <> called.Parameters.Length then
            fail binder span $"{name}() takes {called.Parameters.Length} argument(s), not {arguments.Length}" None
        // A list of the group's rows, `list(s)`, or of objects made there, as one of just what the parameter's objects have, by their names: no more of a row is held.
        let trimmed (parameter: SqlFunctionParameter) (argument: SqlExpr) =
            match argument.Kind, parameter.Type |> Option.map SqlTypes.classify with
            | SqlExprKind.Function({ Arguments = [ item ]; Distinct = false } as call), Some(SqlTypeClass.List t) when (match functionName call with Some("list" | "array_agg") -> true | _ -> false) ->
                let isRow, fields =
                    match rowFields { binder with Aggregates = SqlAggregates.Refused "" } item, item.Kind with
                    | Some row, _ -> true, row
                    | None, SqlExprKind.StructLiteral fields -> false, fields
                    | _ -> false, []
                match fields, SqlTypes.classify t with
                | _ :: _, SqlTypeClass.Struct members when isRow || fields.Length = members.Length ->
                    let read =
                        members
                        |> List.choose (fun (name, _) ->
                            SqlNames.fieldFor name (fields |> List.map (fun (f, _) -> f.Text))
                            |> Option.map (fun found -> let f, e = fields |> List.find (fun (f, _) -> f.Text = found) in { f with Text = name; Quoted = true }, e))
                    // (One that lacks a member is told of as it is written.)
                    if read.Length < members.Length then argument
                    else { argument with Kind = SqlExprKind.Function { call with Arguments = [ { item with Kind = SqlExprKind.StructLiteral read } ] } }
                | _ -> argument
            | _ -> argument
        let given (i: int) (parameter: SqlFunctionParameter) (argument: SqlExpr) =
            let argument = trimmed parameter argument
            match parameter.Type with
            | None -> let v = bind binder argument in v.Expr, v.Type
            | Some t ->
                let v = if isUntyped argument && (SqlTypes.classify t).IsList then typedAs (fun _ _ -> bind binder argument) t argument else bind binder argument
                let expr = givenTo binder argument.Span $"argument {i + 1} of {name}()" parameter.Names t v
                // (What was taken as it is may be another decimal, or lists of those.)
                expr, (if expr = v.Expr then v.Type else t)
        match called.Call(List.mapi2 given called.Parameters arguments) with
        | Ok(expr, t) -> value expr t
        | Error(reason, hint) -> fail binder span $"{name}() {reason}" hint

    /// A value as a parameter of the catalog's functions takes it: of the type `t`, or of one whose values that holds as SQL has it (an INTEGER for a DOUBLE), and
    /// a literal read as one (`'2024-01-31'` for a DATE). The items of a list alike, and the fields of a struct, which are found by their names. Another is not
    /// converted unasked. `what`: what it is, for the messages.
    and private givenTo (binder: SqlBinder) (span: SqlSpan) (what: string) (names: EnumMapping option) (t: LogicalType) (v: SqlValue) : ScalarExpr =
        let isLiteral = match v.Expr with ScalarExpr.Literal _ -> true | _ -> false
        let converted (t: LogicalType) = (convert binder span v t).Expr
        let sentence = $"{Char.ToUpperInvariant what.[0]}{what.Substring 1}"
        match SqlTypes.classify v.Type, SqlTypes.classify t with
        | SqlTypeClass.Null, _ -> lit (LiteralValue.Null t)
        | SqlTypeClass.List _, SqlTypeClass.List item ->
            let list = ofAnySize v
            let own = match SqlTypes.classify list.Type with SqlTypeClass.List own -> own | _ -> item
            match list.Expr, givenTo binder span $"an item of {what}" names item (value (ScalarExpr.Column "") own) with
            | ScalarExpr.Literal(LiteralValue.EmptyList _), _ -> lit (LiteralValue.EmptyList item)
            | list, ScalarExpr.Column "" -> list
            | list, each -> ScalarExpr.Function(ScalarFunction.ListEval, [ list; each ], LogicalType.ListOf item)
        | SqlTypeClass.Struct own, SqlTypeClass.Struct fields ->
            let found =
                fields
                |> List.map (fun (name, _) ->
                    match SqlNames.fieldFor name (List.map fst own) with
                    | Some field -> field
                    | None ->
                        let written = fields |> List.map (fun (n, _) -> $"'{n}': ...") |> String.concat ", "
                        fail binder span $"{sentence} has no field {name}" (Some $"It is made of its members: {{{written}}}."))
            let fieldOf (name: string) (t: LogicalType) (field: SqlValue) = givenTo binder span $"field {name} of {what}" None t field
            // (As it is, where it has just those fields, each of the type.)
            let isSame = List.map fst own = List.map fst fields && List.forall2 (fun (n, x) (_, y) -> fieldOf n y (value (ScalarExpr.Column n) x) = ScalarExpr.Column n) own fields
            if isSame then v.Expr
            else
                let source = List.zip (List.map fst fields) found |> dict
                structsAs own fields (fun read (name, t) -> fieldOf name t (read |> List.find (fun (n, _) -> n = source.[name]) |> snd)) v.Expr
        | SqlTypeClass.String, _ when names.IsSome -> ScalarExpr.EnumConvert(EnumConversion.ToValue, v.Expr, names.Value)
        | given, taken when given = taken -> v.Expr
        | SqlTypeClass.Decimal _, SqlTypeClass.Decimal _ -> v.Expr
        | SqlTypeClass.Integer(bits, signed), SqlTypeClass.Decimal _ -> converted (SqlTypes.decimal (SqlTypes.integerDecimal bits signed))
        | (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _), _ when (widenLiteral v.Expr t).IsSome -> converted t
        // (Which SQL has meet a REAL in a DOUBLE, for those it does not hold.)
        | SqlTypeClass.Integer(bits, _), SqlTypeClass.Floating 32 when bits <= 16 -> converted t
        | given, taken when (given <> SqlTypeClass.String || isLiteral) && (SqlTypes.common v.Type t |> Option.exists (fun t -> SqlTypes.classify t = taken)) -> converted t
        | given, taken ->
            let shown = if names.IsNone then SqlTypes.display t else $"{SqlTypes.display LogicalTypes.String} or {SqlTypes.display t}"
            let hint =
                match given, taken with
                | SqlTypeClass.List _, _ -> "It takes one value."
                | _, SqlTypeClass.List _ -> "The values of a group are list(...), in an order list(... ORDER BY ...)."
                | _, SqlTypeClass.Struct fields ->
                    let written = fields |> List.map (fun (n, _) -> $"'{n}': ...") |> String.concat ", "
                    $"An object is made of its members: {{{written}}}."
                | _ -> $"Convert it with CAST(... AS {SqlTypes.display (if names.IsSome then LogicalTypes.String else t)})."
            fail binder span $"{sentence} is of type {shown}, not {SqlTypes.display v.Type}" (Some hint)

    and private scalarFunction (binder: SqlBinder) (span: SqlSpan) (name: string) (call: SqlFunctionCall) : SqlValue =
        if call.Distinct then fail binder span $"DISTINCT is for aggregates, not {name}()" None
        if call.Star then fail binder span $"{name}(*) is not a function call; only count(*) is" None
        match binder.Catalog.FindFunction name with
        | Some called when called.Scans ->
            fail binder span $"{name}() goes from row to row, and needs a window to say which come after which" (Some $"Write {name}(...) OVER (PARTITION BY ... ORDER BY ...).")
        | Some called -> catalogFunction binder span name called call.Arguments
        | None ->
        if name.EndsWith "reduce" && itemNames.Contains name then reduced binder span name call
        elif itemNames.Contains name then ofItems binder span name call
        elif name = "list_zip" || name = "array_zip" then zip binder call
        elif name = "unnest" then
            let refuse (where: string) = fail binder span $"UNNEST is not allowed {where}" (Some "Unnest in FROM, or in the SELECT of a query in FROM, and read the column of the items.")
            match binder.WindowsRefused, binder.Unnests, call with
            | Some where, _, _
            | None, SqlUnnests.Refused where, _ -> refuse where
            | None, SqlUnnests.Items itemOf, Unnest(list, depth) ->
                let bound = ofAnySize (bind { binder with Unnests = SqlUnnests.Refused "inside another UNNEST" } list)
                let struct (lists, item, left) = unnestLevels bound.Type depth
                if left > 0 && (SqlTypes.classify item).IsStruct then
                    fail binder span "UNNEST of a struct gives a column for each field, and stands by itself" (Some "Write SELECT unnest(s), or read a field: s.a.")
                let bound = if SqlTypes.isNull bound.Type then nullOf (LogicalType.ListOf LogicalTypes.Int32) else bound // no rows
                unnestedItem binder list.Span bound |> ignore
                // (The lists within it as one list: a NULL among them, or one without items, has no rows.)
                let itemsOf (v: SqlValue) _ = let t = (LogicalTypes.tryItem v.Type).Value in value (ScalarExpr.Function(ScalarFunction.ListFlatten, [ v.Expr ], t)) t
                itemOf ([ 2 .. lists ] |> List.fold itemsOf bound |> ofAnySize)
            | _ -> fail binder span "UNNEST takes a list" None
        elif name = "array_value" then
            // A list of as many items as it is given, which its type says.
            let made = bindNode binder { Kind = SqlExprKind.ArrayLiteral call.Arguments; Span = span }
            let t = SqlTypes.listOfSize (LogicalTypes.tryItem made.Type).Value call.Arguments.Length
            value (ScalarExpr.Cast(made.Expr, t, true)) t
        elif vectorNames.Contains name then
            if call.Arguments.Length <> 2 then fail binder span $"{name}() takes 2 argument(s), not {call.Arguments.Length}" None
            ofVectors binder $"{name}()" (name.Substring(name.IndexOf '_' + 1)) call.Arguments
        else
        // (Values that only meet, or are asked for by a key or a number, keep their type; one without items takes the others'.)
        let args =
            match name with
            | "coalesce" | "ifnull" -> bindTogether binder $"combine {name}() arguments of" call.Arguments
            | "list_concat" | "array_concat" | "list_cat" | "array_cat" -> bindTogether binder "concatenate" call.Arguments
            | "list_intersect" | "array_intersect" | "list_has_any" | "array_has_any" | "list_has_all" | "array_has_all" -> bindTogether binder "compare the items of" call.Arguments
            | "nullif" | "map" | "typeof" -> call.Arguments |> List.map (bind binder)
            // (A list written without a value of a type is one of JSON there.)
            | "to_json" | "json_quote" | "array_to_json" | "json_array" | "json_object" ->
                let typedAs = typedAs (fun span t -> fail binder span $"A list is no {SqlTypes.display t}" None)
                call.Arguments |> List.map (fun e -> if isUntyped e then typedAs (LogicalType.ListOf SqlTypes.Json) e else bind binder e)
            // (`x -> x + 1` where no function of an item is taken reads as JSON of a column x.)
            | "json_extract" when call.Name.Head.Span.Length = 2 && call.Arguments.Head.Kind.IsColumn ->
                try call.Arguments |> List.map (bind binder)
                with :? SqlException as e when e.Span = call.Arguments.Head.Span ->
                    raise (SqlException(e.Reason, binder.Text, e.Span, Some "-> takes a value out of a JSON text. A function of each item (x -> ...) stands as the second argument of list_transform and list_filter alone."))
            | _ -> call.Arguments |> List.map (bind binder >> ofAnySize)
        let isList (v: SqlValue) = match SqlTypes.classify v.Type with SqlTypeClass.List _ -> true | _ -> false
        match name, args with
        // Of a list as of a text: how many there are, and one behind the other (a NULL list is none of them, as a NULL text is none of concat's).
        | "length", [ list ] when isList list -> SqlMapFunctions.bind (SqlScalarCall(binder, span, "len", call, args))
        | "len", [ text ] when SqlTypes.classify text.Type = SqlTypeClass.String -> SqlTextFunctions.bind (SqlScalarCall(binder, span, "length", call, args))
        | "concat", _ when args |> List.exists isList ->
            List.zip (call.Arguments |> List.map _.Span) (args |> List.map orEmpty)
            |> List.filter (fun (_, v) -> not (SqlTypes.isNull v.Type))
            |> listsConcatenated binder span
        | _ ->
        let f = SqlScalarCall(binder, span, name, call, args)
        match valueFunctions |> List.tryFind (fun (names, _) -> names.Contains name) with
        | Some(_, ofValues) -> ofValues f
        | None when name = "grouping" ->
            match binder.Aggregates with
            | SqlAggregates.Grouped grouping ->
                f.Arity [ 1 ]
                let ungrouped = { binder with Aggregates = SqlAggregates.Refused "" }
                let key = bindNode ungrouped call.Arguments.[0]
                match grouping.Keys |> List.tryFindIndex (fun (k, _) -> k = key.Expr) with
                | Some index ->
                    match grouping.GroupingOf index with
                    | Some v -> v
                    | None -> value (lit (LiteralValue.Int32 0)) LogicalTypes.Int32
                | None -> fail binder call.Arguments.[0].Span "The argument of grouping() must be a GROUP BY key" None
            | SqlAggregates.Refused where -> fail binder span $"grouping() is not allowed {where}" None
        | None when scalarNames.Contains name -> fail binder span $"{name}() takes another number of arguments than {args.Length}" None
        | None -> unknownFunction binder span name

    and private unknownFunction (binder: SqlBinder) (span: SqlSpan) (name: string) : SqlValue =
            let known = Set.toList ownNames @ binder.Catalog.FunctionNames
            let hint =
                match name with
                | "age" -> Some "date_sub('month', a, b) counts the whole months from a to b, date_sub('day', a, b) the days; b - a is the time between them."
                | "initcap" -> Some "Databases disagree on what a word is, and on one in capitals. The first letter alone: upper(left(x, 1)) || lower(substr(x, 2))."
                | _ -> SqlNames.suggest name known |> Option.map (fun n -> $"Did you mean {n}?")
            fail binder span $"Unknown function {name}()" hint

    /// A value as one of the type a function made in SQL says: what `givenTo` takes, a decimal rounded to the digits said.
    let internal typedValue (binder: SqlBinder) (span: SqlSpan) (what: string) (t: LogicalType) (v: SqlValue) : SqlValue =
        let expr = givenTo binder span what None t v
        castTo binder span span (value expr (if expr = v.Expr then v.Type else t)) t false

    /// Fails where the body of a function reads what no body may, whatever the arguments: a name that is none of its parameters, an unknown function, itself, groups,
    /// other rows, a query. `itself` is the function's name, `binder` has the parameters.
    let rec internal checkBody (itself: string) (binder: SqlBinder) (e: SqlExpr) : unit =
        let refuse (what: string) (hint: string) = fail binder e.Span $"{what} in the body of a function" (Some hint)
        let within (binder: SqlBinder) = children e |> List.iter (checkBody itself binder)
        match e.Kind with
        | SqlExprKind.Column name ->
            match SqlNames.reach binder.Scope name with
            | (SqlResolution.NotFound _ | SqlResolution.NoRelation _) when not (isClock name) ->
                let shown = name |> List.map _.Text |> String.concat "."
                let parameters = binder.Scope.Relations |> List.collect _.Columns |> List.map _.Name
                let hint = match SqlNames.suggest name.Head.Text parameters with Some near -> $"Did you mean {near}?" | None -> "The body reads the parameters alone: what else it needs is one more."
                fail binder e.Span $"{shown} is no parameter of {itself}()" (Some hint)
            | _ -> ()
        | SqlExprKind.Exists _
        | SqlExprKind.ScalarSubquery _
        | SqlExprKind.InSubquery _
        | SqlExprKind.Quantified _ -> refuse "Subqueries are not allowed" "Give the function what the query finds as an argument: f(x, (SELECT max(day) FROM sales))."
        | SqlExprKind.Function { Over = Some _ } -> refuse "Window functions are not allowed" "Give the function their value as an argument: f(sum(x) OVER (...))."
        | SqlExprKind.Function call when isAggregateCall call -> refuse "Aggregate functions are not allowed" "Give the function their value as an argument, f(sum(x)), or the group's values as a list: f(list(x))."
        | SqlExprKind.Lambda(items, _) ->
            let columns = items |> List.map (fun item -> { Name = item.Text; Internal = ""; Type = LogicalTypes.Null; Field = None; Unqualified = true })
            // (An item hides a parameter of its name.)
            let hidden (c: SqlColumn) = items |> List.exists (fun item -> SqlNames.matches item c.Name)
            let around = binder.Scope.Relations |> List.map (fun r -> { r with Columns = r.Columns |> List.filter (hidden >> not) })
            within { binder with Scope = { binder.Scope with Relations = { Name = None; Columns = columns; Within = []; IsItem = false } :: around } }
        | SqlExprKind.Function call ->
            match functionName call with
            | Some name when String.Equals(name, itself, StringComparison.OrdinalIgnoreCase) -> fail binder e.Span $"{itself}() calls itself" (Some "What repeats is WITH RECURSIVE in a query, or a function of the program's: catalog.AddFunction(name, function).")
            | Some "unnest" -> refuse "UNNEST is not allowed" "Give a list: FROM f(x) reads its items as rows."
            | Some name when not (isOwnName name) && (binder.Catalog.FindFunction name).IsNone -> unknownFunction binder e.Span name |> ignore
            | _ -> within binder
        | _ -> within binder
