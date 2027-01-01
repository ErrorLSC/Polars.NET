namespace Kaminari.Samidare

open System
open System.Collections.Generic
open System.Globalization
open System.Text
open Kaminari.Samidare.IR
open Kaminari.Samidare.Sql

/// What an engine says of a scan of a plan it bound: what the table is, the columns read (null: no one reads it), the filter the table applies as it is read (null: none), and
/// under a heading each the plans that the table itself is made by.
[<Sealed; AllowNullLiteral>]
type internal ScanText(table: string, title: string, columns: string array, filter: ScalarExpr option, plans: struct (string * string) array) =
    member _.Table = table
    member _.Title = title
    member _.Columns = columns
    member _.Filter = filter
    member _.Plans = plans

/// What an engine made of the nodes of a plan, which are told apart as objects.
type internal IPlanReads =
    /// Of a scan; null: nothing is known of it.
    abstract Scan: LogicalPlan -> ScanText
    /// What is left of a filter once the tables beneath apply their part.
    abstract Left: filter: LogicalPlan * predicate: ScalarExpr -> ScalarExpr option

/// A plan as people read it: expressions as SQL writes them, no step that only names columns anew, and of each table what is read of it. For reading alone: nothing may hang on the text.
module internal PlanText =

    let private invariant = CultureInfo.InvariantCulture

    /// The most items of a list that are written out.
    [<Literal>]
    let private MostItems = 20

    /// A step: its lines, and what it reads; or a text that is written already.
    [<NoEquality; NoComparison>]
    type private Step = { Lines: string list; Inputs: Step list; IsText: bool }

    let private listed (items: string seq) : string =
        let items = Array.ofSeq items
        if items.Length <= MostItems then String.Join(", ", items)
        else String.Join(", ", Array.take MostItems items) + $", … ({items.Length - MostItems} more)"

    /// A name without the number that tells it from its like (`city#4.6`), or the sign of one that no text can write.
    let private plain (name: string) : string =
        let at = name.LastIndexOf '#'
        let isNumber = at > 0 && name.AsSpan(at + 1).Length > 0 && name.AsSpan(at + 1).IndexOfAnyExcept("0123456789.".AsSpan()) < 0 && name.AsSpan(at + 1).Contains '.'
        (if isNumber then name.Substring(0, at) else name).TrimStart('\000', '\002')

    /// Names the front end gives to what has none of its own: what reads such a column says what it is.
    let private made = HashSet<string>([ "key"; "agg"; "value"; "window"; "sort"; "scalar"; "arg"; "col"; "group"; "item"; "number"; "rank" ], StringComparer.Ordinal)

    let private isOwn (name: string) = not (Object.ReferenceEquals(plain name, name)) && plain name <> name

    /// The name of a column in SQL, quoted where it must be.
    let private named (name: string) : string =
        let isWord = name.Length > 0 && not (Char.IsAsciiDigit name.[0]) && name |> Seq.forall (fun c -> Char.IsLetterOrDigit c || c = '_')
        if isWord then name else "\"" + name.Replace("\"", "\"\"") + "\""

    let private text (value: string) = "'" + value.Replace("'", "''") + "'"

    let private literal (value: LiteralValue) : string =
        match value with
        | LiteralValue.Null _ -> "NULL"
        | LiteralValue.Bool b -> if b then "TRUE" else "FALSE"
        | LiteralValue.String s -> text s
        | LiteralValue.Date d -> "DATE " + text (d.ToString("yyyy-MM-dd", invariant))
        | LiteralValue.DateTime t -> "TIMESTAMP " + text (t.ToString("yyyy-MM-dd HH:mm:ss.FFFFFFF", invariant))
        | LiteralValue.DateTimeOffset t -> "TIMESTAMPTZ " + text (t.ToString("yyyy-MM-dd HH:mm:ss.FFFFFFFzzz", invariant))
        | LiteralValue.TimeOnly t -> "TIME " + text (t.ToString("HH:mm:ss.FFFFFFF", invariant))
        | LiteralValue.TimeSpan t -> "INTERVAL " + text (t.ToString("c", invariant))
        | LiteralValue.Guid g
        | LiteralValue.Uuid g -> "UUID " + text (g.ToString())
        | LiteralValue.EmptyList _ -> "[]"
        | other -> Convert.ToString(other.BoxedValue, invariant)

    /// Whether a cast only gives a number more room, which no one wrote.
    let private widens (source: LogicalType) (target: LogicalType) : bool =
        let digits width = match width with 8 -> 3 | 16 -> 5 | 32 -> 10 | _ -> 20
        match SqlTypes.classify source, SqlTypes.classify target with
        | SqlTypeClass.Integer(a, signed), SqlTypeClass.Integer(b, signed') -> if signed = signed' then b >= a else signed' && b > a
        | SqlTypeClass.Integer(a, _), SqlTypeClass.Decimal(p, s) -> p - s >= digits a || p = 38
        | SqlTypeClass.Integer _, SqlTypeClass.Floating 64 -> true
        | SqlTypeClass.Decimal(p, s), SqlTypeClass.Decimal(p', s') -> s' >= s && (p' - s' >= p - s || p' = 38)
        | SqlTypeClass.Floating a, SqlTypeClass.Floating b -> b >= a
        | _ -> false

    let private isNumber (t: LogicalType) =
        match SqlTypes.classify t with
        | SqlTypeClass.Integer _
        | SqlTypeClass.Decimal _
        | SqlTypeClass.Floating _ -> true
        | _ -> false

    let private pairMeasure (measure: PairMeasure) =
        match measure with
        | PairMeasure.Covariance -> "covar_pop"
        | PairMeasure.SampleCovariance -> "covar_samp"
        | PairMeasure.Correlation -> "corr"
        | PairMeasure.Slope -> "regr_slope"
        | PairMeasure.Intercept -> "regr_intercept"
        | PairMeasure.Determination -> "regr_r2"
        | PairMeasure.MeanX -> "regr_avgx"
        | PairMeasure.MeanY -> "regr_avgy"
        | PairMeasure.SquaresX -> "regr_sxx"
        | PairMeasure.SquaresY -> "regr_syy"
        | PairMeasure.Products -> "regr_sxy"

    let private numberMeasure (measure: NumberMeasure) =
        match measure with
        | NumberMeasure.Skewness -> "skewness"
        | NumberMeasure.Kurtosis -> "kurtosis"
        | NumberMeasure.PopulationKurtosis -> "kurtosis_pop"
        | NumberMeasure.CarefulSum -> "fsum"
        | NumberMeasure.CarefulMean -> "favg"
        | NumberMeasure.Product -> "product"

    /// How tightly an operator binds what is beside it: parts that bind less are put in parentheses.
    let private tightness (op: BinaryOp) =
        match op with
        | BinaryOp.Or -> 1
        | BinaryOp.And -> 2
        | BinaryOp.Add
        | BinaryOp.Subtract
        | BinaryOp.StringConcat -> 5
        | BinaryOp.Multiply
        | BinaryOp.Divide
        | BinaryOp.Modulo
        | BinaryOp.TruncatedDivide
        | BinaryOp.FloorDivide -> 6
        | _ -> 4

    /// An expression over columns of `schema`, each written by `column`.
    let private expression (schema: LogicalSchema) (column: string -> string) (expr: ScalarExpr) : string =
        let inferred (e: ScalarExpr) = SchemaInference.inferScalarType schema e
        let rec write (least: int) (e: ScalarExpr) : string =
            Depth.check ()
            let within own (written: string) = if own < least then "(" + written + ")" else written
            let all (items: ScalarExpr list) = items |> List.map (write 0) |> listed
            match e with
            | ScalarExpr.Column name -> column name
            | ScalarExpr.OuterColumn(_, name, _) -> named (plain name)
            | ScalarExpr.Literal value -> literal value
            | ScalarExpr.Alias(inner, _)
            | ScalarExpr.EnumConvert(_, inner, _) -> write least inner
            | ScalarExpr.Cast(ScalarExpr.Literal value as inner, target, _) when isNumber (inferred inner) && isNumber target -> literal value
            | ScalarExpr.Cast(inner, target, _) when widens (inferred inner) target -> write least inner
            | ScalarExpr.Cast(inner, target, _) -> $"CAST({write 0 inner} AS {SqlTypes.display target})"
            | ScalarExpr.Binary(op, left, right) ->
                let own = tightness op
                let infix (sign: string) = within own (write (if own = 4 then 5 else own) left + " " + sign + " " + write (match op with BinaryOp.And | BinaryOp.Or -> own | _ -> own + 1) right)
                match op with
                | BinaryOp.Eq -> infix "="
                | BinaryOp.NotEq -> infix "<>"
                | BinaryOp.EqMissing -> infix "IS NOT DISTINCT FROM"
                | BinaryOp.NotEqMissing -> infix "IS DISTINCT FROM"
                | BinaryOp.Lt -> infix "<"
                | BinaryOp.LtEq -> infix "<="
                | BinaryOp.Gt -> infix ">"
                | BinaryOp.GtEq -> infix ">="
                | BinaryOp.And -> infix "AND"
                | BinaryOp.Or -> infix "OR"
                | BinaryOp.BitAnd -> infix "&"
                | BinaryOp.BitOr -> infix "|"
                | BinaryOp.Add -> infix "+"
                | BinaryOp.Subtract -> infix "-"
                | BinaryOp.Multiply -> infix "*"
                | BinaryOp.Divide -> infix "/"
                | BinaryOp.Modulo -> infix "%"
                | BinaryOp.TruncatedDivide
                | BinaryOp.FloorDivide -> infix "//"
                | BinaryOp.StringConcat -> infix "||"
                | BinaryOp.Like -> infix "LIKE"
                | BinaryOp.Xor -> $"xor({all [ left; right ]})"
                | BinaryOp.Power -> $"pow({all [ left; right ]})"
                | BinaryOp.Contains -> $"contains({all [ left; right ]})"
                | BinaryOp.StartsWith -> $"starts_with({all [ left; right ]})"
                | BinaryOp.EndsWith -> $"ends_with({all [ left; right ]})"
                | BinaryOp.RegexMatch -> $"regexp_matches({all [ left; right ]})"
            | ScalarExpr.Unary(op, inner) ->
                match op with
                | UnaryOp.Not -> within 3 ("NOT " + write 3 inner)
                | UnaryOp.Negate -> "-" + write 7 inner
                | UnaryOp.IsNull -> within 4 (write 5 inner + " IS NULL")
                | UnaryOp.IsNotNull -> within 4 (write 5 inner + " IS NOT NULL")
                | UnaryOp.IsNan -> $"isnan({write 0 inner})"
                | UnaryOp.Abs -> $"abs({write 0 inner})"
            | ScalarExpr.Function(ScalarFunction.Rank(method, _), [], _) ->
                match method with
                | RankMethod.Ordinal -> "row_number()"
                | RankMethod.Dense -> "dense_rank()"
                | _ -> "rank()"
            | ScalarExpr.Function(called, arguments, _) -> $"{called.Name}({all arguments})"
            | ScalarExpr.Udf(name, arguments, _, _) -> $"{name}({all arguments})"
            | ScalarExpr.Aggregation(kind, of', isDistinct) ->
                let inner = match of' with Some inner -> (if isDistinct then "DISTINCT " else "") + write 0 inner | None -> "*"
                match kind with
                | AggKind.Len -> "count(*)"
                | AggKind.Count -> $"count({inner})"
                | AggKind.Sum
                | AggKind.SumOrNull -> $"sum({inner})"
                | AggKind.Mean -> $"avg({inner})"
                | AggKind.Min
                | AggKind.MinNanLargest -> $"min({inner})"
                | AggKind.Max
                | AggKind.MaxNanLargest -> $"max({inner})"
                | AggKind.First -> $"first({inner})"
                | AggKind.Last -> $"last({inner})"
                | AggKind.FirstNonNull -> $"first({inner} IGNORE NULLS)"
                | AggKind.LastNonNull -> $"last({inner} IGNORE NULLS)"
                | AggKind.Median -> $"median({inner})"
                | AggKind.Std 0uy -> $"stddev_pop({inner})"
                | AggKind.Std _ -> $"stddev_samp({inner})"
                | AggKind.Var 0uy -> $"var_pop({inner})"
                | AggKind.Var _ -> $"var_samp({inner})"
                | AggKind.Quantile(part, _) -> $"quantile({inner}, {part.ToString invariant})"
                | AggKind.Regression measure -> $"{pairMeasure measure}({inner})"
                | AggKind.Numbers measure -> $"{numberMeasure measure}({inner})"
                | AggKind.MedianDeviation -> $"mad({inner})"
                | AggKind.Counts CountMeasure.Entropy -> $"entropy({inner})"
                | AggKind.Counts CountMeasure.Histogram -> $"histogram({inner})"
                | AggKind.Counts(CountMeasure.MostFrequent most) -> $"approx_top_k({inner}, {most})"
                | AggKind.BitAnd -> $"bit_and({inner})"
                | AggKind.BitOr -> $"bit_or({inner})"
                | AggKind.BitXor -> $"bit_xor({inner})"
                | AggKind.Mode _ -> $"mode({inner})"
                | AggKind.List -> $"list({inner})"
            | ScalarExpr.Window(of', partition, order, frame) ->
                let parts =
                    [ if not partition.IsEmpty then "PARTITION BY " + all partition
                      if not order.IsEmpty then "ORDER BY " + sorted order
                      match (LogicalPlanOps.formatFrame frame).Trim() with
                      | "" -> ()
                      | frame -> frame ]
                $"""{write 0 of'} OVER ({String.Join(" ", parts)})"""
            | ScalarExpr.SortBy(of', order) -> $"{write 0 of'} ORDER BY {sorted order}"
            | ScalarExpr.Conditional(ScalarExpr.Literal(LiteralValue.Bool true), whenTrue, _) -> write least whenTrue
            | ScalarExpr.Conditional _ ->
                let written = StringBuilder("CASE")
                let rec branches (e: ScalarExpr) =
                    match e with
                    | ScalarExpr.Conditional(test, whenTrue, whenFalse) ->
                        written.Append(" WHEN ").Append(write 0 test).Append(" THEN ").Append(write 0 whenTrue) |> ignore
                        branches whenFalse
                    | ScalarExpr.Literal(LiteralValue.Null _) -> ()
                    | other -> written.Append(" ELSE ").Append(write 0 other) |> ignore
                branches e
                written.Append(" END").ToString()
            | ScalarExpr.Coalesce items -> $"coalesce({all items})"
            | ScalarExpr.Slice(of', offset, length) -> $"slice({write 0 of'}, {offset}, {length})"
            | ScalarExpr.Subquery(_, _, kind) ->
                match kind with
                | SubqueryKind.Scalar -> "(subquery)"
                | SubqueryKind.Exists -> "EXISTS (subquery)"
                | SubqueryKind.In(target, _) -> within 4 (write 5 target + " IN (subquery)")
            | ScalarExpr.InList(target, source, negated, _) ->
                let items =
                    match source with
                    | InListSource.Literals items -> items |> List.map literal |> listed
                    | InListSource.Collection _ -> "…"
                within 4 (write 5 target + (if negated then " NOT IN (" else " IN (") + items + ")")
        and sorted (order: SortOrder list) : string =
            order |> List.map (fun o -> write 0 o.Expr + (if o.Descending then " DESC" else "")) |> listed
        write 0 expr

    /// Items that only name columns.
    let private (|OnlyColumns|_|) (items: (string * ScalarExpr) list) =
        if items |> List.forall (fun (_, value) -> match value with ScalarExpr.Column _ -> true | _ -> false) then Some() else None

    /// Rows that were given one key all, for a join of each with each.
    let private (|OfOne|_|) (plan: LogicalPlan) =
        match plan with
        | LogicalPlan.WithColumns(input, [ name, ScalarExpr.Literal _ ]) -> Some(input, name)
        | _ -> None

    /// The text of `plan`, whose nodes `reads` knows, beneath the lines `above`, if there are some.
    let format (above: string) (plan: LogicalPlan) (reads: IPlanReads) : string =
        // A name of the front end's that stands for another's values goes by that one's.
        let links = Dictionary<string, string>(StringComparer.Ordinal)
        let rec first (name: string) = match links.TryGetValue name with | true, other -> first other | _ -> name
        let projections (plan: LogicalPlan) =
            match plan with
            | LogicalPlan.Project(_, items)
            | LogicalPlan.WithColumns(_, items)
            | LogicalPlan.GroupBy(_, _, items, _, _) -> items
            | _ -> []
        let bottomUp visitNode =
            plan
            |> LogicalPlanOps.sharedOnce (fun visit plan ->
                LogicalPlanOps.getInputs plan |> List.iter visit
                visitNode plan)
        let namesOf (plan: LogicalPlan) = (SchemaInference.inferPlanSchema plan).ColumnNames
        bottomUp (fun plan ->
            for name, value in projections plan do
                match value with
                | ScalarExpr.Column read when isOwn name && isOwn read && not (links.ContainsKey name) && first read <> name -> links.[name] <- read
                | _ -> ()
            // (Rows worked out once and joined with themselves: each side's are values of their own.)
            match plan with
            | LogicalPlan.Join(left, right, _, _, _, _, _, _, _)
            | LogicalPlan.JoinAsOf(left, right, _) ->
                let left, right = List.filter isOwn (namesOf left), List.filter isOwn (namesOf right)
                let both = HashSet<string>(left |> List.map first, StringComparer.Ordinal)
                both.IntersectWith(right |> List.map first)
                if both.Count > 0 then
                    for name in left @ right |> List.filter (fun name -> both.Contains(first name)) do links.Remove name |> ignore
            | _ -> ())

        // What has no name of its own goes by the one it is given further on.
        let wanted = Dictionary<string, string>(StringComparer.Ordinal)
        plan
        |> LogicalPlanOps.sharedOnce (fun visit plan ->
            for name, value in projections plan do
                match value with
                | ScalarExpr.Column read when isOwn read ->
                    let read = first read
                    if made.Contains(plain read) && not (made.Contains(plain name)) then wanted.TryAdd(read, plain name) |> ignore
                | _ -> ()
            LogicalPlanOps.getInputs plan |> List.iter visit)
        let shown name =
            let name = if isOwn name then first name else name
            match wanted.TryGetValue name with | true, other -> other | _ -> plain name

        // The table each comes from.
        let tables = Dictionary<string, string>(StringComparer.Ordinal)
        let rec tableOf (plan: LogicalPlan) : string option =
            match plan with
            | LogicalPlan.Scan _ -> reads.Scan plan |> Option.ofObj |> Option.map _.Table
            | LogicalPlan.Filter(input, _)
            | LogicalPlan.Limit(input, _, _)
            | LogicalPlan.WithRowIndex(input, _, _)
            | LogicalPlan.Shared(_, input)
            | LogicalPlan.Sort(input, _) -> tableOf input
            | _ -> None
        bottomUp (fun plan ->
            let from = lazy (match LogicalPlanOps.getInputs plan with [ input ] -> tableOf input | _ -> None)
            for name, value in projections plan do
                match value with
                | ScalarExpr.Column read when isOwn name ->
                    match (if isOwn read then (match tables.TryGetValue read with | true, table -> Some table | _ -> None) else from.Value) with
                    | Some table -> tables.[name] <- table
                    | None -> ()
                | _ -> ())
        let tableOfName name = match tables.TryGetValue name with | true, table -> table | _ -> ""

        // Of several that are read side by side by one name, and not told apart by their tables, each has a number, wherever it stands.
        let numbers = Dictionary<string, int>(StringComparer.Ordinal)
        let given = Dictionary<string, int>(StringComparer.OrdinalIgnoreCase)
        let alike (names: string list) =
            names
            |> List.distinctBy (fun name -> if isOwn name then first name else name)
            |> List.groupBy (fun name -> (shown name).ToUpperInvariant())
            |> List.choose (fun (_, several) -> match several with _ :: _ :: _ -> Some several | _ -> None)
        let areTold (several: string list) = (several |> List.map tableOfName |> List.distinct).Length = several.Length && not (several |> List.exists (fun name -> tableOfName name = ""))
        let number (names: string list) =
            for several in alike names do
                if not (areTold several) then
                    for name in several |> List.filter isOwn |> List.map first do
                        if not (numbers.ContainsKey name) then
                            let next = (match given.TryGetValue(shown name) with | true, n -> n | _ -> 0) + 1
                            given.[shown name] <- next
                            numbers.[name] <- next
        bottomUp (fun plan ->
            number (LogicalPlanOps.getInputs plan |> List.collect namesOf)
            number (projections plan |> List.map fst))
        // What is read by more than a name.
        let used = HashSet<string>(StringComparer.Ordinal)
        plan
        |> LogicalPlanOps.sharedOnce (fun visit plan ->
            let isItem = HashSet<ScalarExpr>(HashIdentity.Reference)
            for name, value in projections plan do
                match value with
                | ScalarExpr.Column read ->
                    isItem.Add value |> ignore
                    if used.Contains(first name) then used.Add(first read) |> ignore
                | _ -> ()
            for e in LogicalPlanOps.expressionsOf plan do
                if not (isItem.Contains e) then
                    for read in ScalarExprOps.collectColumns e do used.Add(first read) |> ignore
            LogicalPlanOps.getInputs plan |> List.iter visit)
        let isNumbered (name: string) = isOwn name && numbers.ContainsKey(first name)
        let called (name: string) : string = if isNumbered name then $"{named (shown name)}#{numbers.[first name]}" else named (shown name)

        /// What writes the columns of these: by its name, with its table where there are others of the name.
        let columnsOf (schemas: LogicalSchema list) : string -> string =
            let withTable = HashSet<string>(schemas |> List.collect _.ColumnNames |> alike |> List.filter areTold |> List.concat |> List.map shown, StringComparer.OrdinalIgnoreCase)
            fun name -> if not (isNumbered name) && withTable.Contains(shown name) && tableOfName name <> "" then named (tableOfName name) + "." + named (shown name) else called name

        let shares = Dictionary<int, int>()
        let readers = Dictionary<int, int>()
        let rec count (plan: LogicalPlan) =
            let isFirst =
                match plan with
                | LogicalPlan.Shared(id, _) ->
                    let n = match readers.TryGetValue id with | true, n -> n | _ -> 0
                    readers.[id] <- n + 1
                    n = 0
                | _ -> true
            if isFirst then LogicalPlanOps.getInputs plan |> List.iter count
        count plan

        let rec step (plan: LogicalPlan) : Step =
            Depth.check ()
            let inputs () = LogicalPlanOps.getInputs plan
            let schemas = lazy (inputs () |> List.map SchemaInference.inferPlanSchema)
            let column = lazy (columnsOf schemas.Value)
            let schema = lazy (match schemas.Value with [ one ] -> one | all -> { Fields = all |> List.collect _.Fields })
            let write e = expression schema.Value column.Value e
            let ofSide i e = expression schemas.Value.[i] (columnsOf [ schemas.Value.[i] ]) e
            let item (name: string, value: ScalarExpr) =
                let name = called name
                let value = write value
                if value = name then name else name + " = " + value
            let node line = { Lines = [ line ]; Inputs = inputs () |> List.map step; IsText = false }
            let leaf line = { Lines = [ line ]; Inputs = []; IsText = false }
            let sorted (order: SortOrder list) = order |> List.map (fun o -> write o.Expr + (if o.Descending then " DESC" else "")) |> listed
            let pairs (left: ScalarExpr list) (right: ScalarExpr list) (sign: string) = List.map2 (fun l r -> ofSide 0 l + sign + ofSide 1 r) left right |> fun all -> String.Join(" AND ", all)
            match plan with
            | LogicalPlan.Scan(source, _) ->
                match reads.Scan plan with
                | null -> leaf (match source with LogicalPlanSource.Empty -> "One row" | _ -> "A table that is not read")
                | read ->
                    let columns = if isNull read.Columns then "not read" elif read.Columns.Length = 0 then "no column, its rows are counted" else read.Columns |> Seq.map (fun c -> named (plain c)) |> listed
                    let filter =
                        match read.Filter with
                        | Some filter -> [ "filtered as it is read: " + expression (match plan with LogicalPlan.Scan(_, schema) -> schema | _ -> LogicalSchema.Empty) (plain >> named) filter ]
                        | None -> []
                    { IsText = false
                      Lines = $"Scan {read.Title}: {columns}" :: filter
                      Inputs = [ for struct (heading, text) in read.Plans -> { IsText = false; Lines = [ heading ]; Inputs = [ { Lines = List.ofArray (text.Split '\n'); Inputs = []; IsText = true } ] } ] }
            | LogicalPlan.Filter(input, predicate) ->
                match reads.Left(plan, predicate) with
                | None -> step input
                | Some left -> node ("Filter: " + write left)
            | LogicalPlan.Project(LogicalPlan.Empty _, [ _, ScalarExpr.Aggregation(AggKind.Len, _, _) ]) -> leaf "One row"
            | LogicalPlan.Project(input, (OnlyColumns as items))
            | LogicalPlan.WithColumns(input, (OnlyColumns as items)) ->
                // (Where a number is first given, what of.)
                let numbered = items |> List.filter (fun (name, _) -> isNumbered name && not (links.ContainsKey name) && used.Contains name)
                match numbered |> List.map (fun (name, value) -> called name, item (name, value)) |> List.filter (fun (name, text) -> text <> name) with
                | [] -> step input
                | numbered -> node ("Names: " + (numbered |> List.map snd |> listed))
            | LogicalPlan.Project(input, items) ->
                // (A cast that only gives room is not written, and may leave a name alone.)
                let written = items |> List.map item
                if List.forall2 (fun (name, _) text -> text = called name) items written then step input else node ("Columns: " + listed written)
            | LogicalPlan.WithColumns(_, items) -> node ("Add: " + (items |> List.map item |> listed))
            | LogicalPlan.Rename(input, _, _) -> step input
            | LogicalPlan.Join(_, _, [], _, JoinKind.Cross, _, _, _, _) -> node "Cross join"
            | LogicalPlan.Join(OfOne(left, key), OfOne(right, key'), [ ScalarExpr.Column l ], [ ScalarExpr.Column r ], how, _, _, _, _) when l = key && r = key' ->
                let kind = if how = JoinKind.Left then "Left join" else "Join"
                { leaf (kind + " of each row with each") with Inputs = [ step left; step right ] }
            | LogicalPlan.Join(_, _, left, right, how, _, _, nullsEqual, _) ->
                let kind =
                    match how with
                    | JoinKind.Inner -> "Inner join"
                    | JoinKind.Left -> "Left join"
                    | JoinKind.Full -> "Full join"
                    | JoinKind.Cross -> "Cross join"
                    | JoinKind.Semi -> "Semi join"
                    | JoinKind.Anti -> "Anti join"
                node (if left.IsEmpty then kind else kind + " on " + pairs left right (if nullsEqual then " IS NOT DISTINCT FROM " else " = "))
            | LogicalPlan.JoinAsOf(_, _, spec) ->
                let kind =
                    match spec.How with
                    | AsofKind.Inner -> "Inner"
                    | AsofKind.Left -> "Left"
                    | AsofKind.Right -> "Right"
                    | AsofKind.Full -> "Full"
                    | AsofKind.Semi -> "Semi"
                    | AsofKind.Anti -> "Anti"
                let sign =
                    match spec.Strategy, spec.AllowEq with
                    | AsofStrategy.Backward, true -> " >= "
                    | AsofStrategy.Backward, false -> " > "
                    | AsofStrategy.Forward, true -> " <= "
                    | AsofStrategy.Forward, false -> " < "
                    | AsofStrategy.Nearest, _ -> " nearest to "
                let by = if spec.LeftBy.IsEmpty then "" else pairs spec.LeftBy spec.RightBy " = " + " AND "
                node (kind + " as-of join on " + by + pairs [ spec.LeftOn ] [ spec.RightOn ] sign)
            | LogicalPlan.Lateral _ -> node "Join with the rows of a query for each row"
            | LogicalPlan.GroupBy(_, keys, aggregates, having, _) ->
                let names = (SchemaInference.inferPlanSchema plan).ColumnNames
                let keys = List.zip (names |> List.take keys.Length) keys |> List.map (fun (name, key) -> item (name, (match key with ScalarExpr.Alias(inner, _) -> inner | _ -> key)))
                let of' = if keys.IsEmpty then "Aggregate" else "Group by " + listed keys
                let aggregates = if aggregates.IsEmpty then "" else ": " + (aggregates |> List.map item |> listed)
                let having = match having with Some having -> [ "having " + write having ] | None -> []
                { node (of' + aggregates) with Lines = of' + aggregates :: having }
            | LogicalPlan.GroupingSets(_, spec) ->
                let keys = spec.KeyAliases |> List.map (fst >> called) |> Array.ofList
                let sets = spec.Levels |> List.map (fun (level, _) -> "(" + listed (level |> List.map (fun i -> keys.[i])) + ")") |> listed
                node ("Group by grouping sets (" + sets + "): " + (spec.Aggs |> List.map item |> listed))
            | LogicalPlan.Sort(_, order) -> node ("Sort by " + sorted order)
            | LogicalPlan.Limit(_, offset, count) ->
                node (match offset, count with
                      | 0L, _ -> $"Limit {count}"
                      | _, UInt32.MaxValue -> $"Offset {offset}"
                      | _ -> $"Limit {count} offset {offset}")
            | LogicalPlan.Distinct(_, None, _, _) -> node "Distinct rows"
            | LogicalPlan.Distinct(_, Some columns, keep, _) ->
                let kept = match keep with DistinctKeep.None -> "Rows alone with their " | DistinctKeep.Last -> "The last row for each " | _ -> "One row for each "
                node (kept + (columns |> List.map column.Value |> listed))
            | LogicalPlan.Explode(_, columns, _, _) -> node ("Unnest " + (columns |> List.map column.Value |> listed))
            | LogicalPlan.Unpivot(_, _, cells) -> node ("Unpivot into " + (cells |> List.map (fst >> called) |> listed))
            | LogicalPlan.Union(_, _, isAll) ->
                let rec parts (plan: LogicalPlan) (after: LogicalPlan list) =
                    match plan with
                    | LogicalPlan.Union(left, right, isAll')
                    | LogicalPlan.Project(LogicalPlan.Union(left, right, isAll'), OnlyColumns) when isAll' = isAll -> parts left (parts right after)
                    | other -> other :: after
                { leaf (if isAll then "Union all" else "Union") with Inputs = parts plan [] |> List.map step }
            | LogicalPlan.WithRowIndex(_, name, _) -> node ("Number the rows: " + called name)
            | LogicalPlan.Reverse _ -> node "From the last row to the first"
            | LogicalPlan.SkipLast(_, count) -> node $"All but the last {count}"
            | LogicalPlan.HorizontalConcat _ -> node "Side by side"
            | LogicalPlan.Empty _ -> leaf "No rows"
            | LogicalPlan.Shared(id, input) when readers.[id] = 1 -> step input
            | LogicalPlan.Shared(id, input) ->
                match shares.TryGetValue id with
                | true, number -> leaf $"The rows of step {number} again"
                | _ ->
                    let number = shares.Count + 1
                    shares.[id] <- number
                    node $"Step {number}, worked out once"

        let written = StringBuilder()
        let rec write (first: string) (rest: string) (step: Step) =
            step.Lines |> List.iteri (fun i line ->
                // (What a step says further stands beside what it reads.)
                let indent = if i = 0 then first elif step.IsText then rest elif step.Inputs.IsEmpty then rest + "  " else rest + "│ "
                written.Append(indent).Append(line).Append('\n') |> ignore)
            let last = step.Inputs.Length - 1
            step.Inputs |> List.iteri (fun i input ->
                if i = last then write (rest + "└── ") (rest + "    ") input else write (rest + "├── ") (rest + "│   ") input)
        let root = step plan
        write "" "" (if String.IsNullOrEmpty above then root else { Lines = [ above ]; Inputs = [ root ]; IsText = false })
        written.ToString().TrimEnd '\n'

    /// The plan with each scan and filter an object of its own, which what is found of it can be kept by.
    let distinctNodes (plan: LogicalPlan) : LogicalPlan =
        plan
        |> LogicalPlanOps.sharedOnce (fun visit plan ->
            match LogicalPlanOps.mapInputs visit plan with
            | LogicalPlan.Scan(source, schema) -> LogicalPlan.Scan(source, schema)
            | LogicalPlan.Filter(input, predicate) -> LogicalPlan.Filter(input, predicate)
            | other -> other)
