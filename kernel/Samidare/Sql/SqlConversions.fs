namespace Kaminari.Samidare.Sql

open System
open System.Globalization
open System.Text
open Kaminari.Samidare.IR
open Kaminari.Sazanami.Text

/// Values as those of another type: literals read as dates and numbers, types met halfway, CAST.
module internal SqlConversions =
    open SqlBinding

    /// A string literal read as a date or a timestamp, for an implicit cast (`d_date > '2000-01-01'`).
    /// A date or a timestamp literal read by the ISO 8601 forms, as a cast of text reads it (ScalarFunction.StrIsoTemporal):
    /// a date, or a date and a time after `T` or a space, seconds and their fraction optional; a date is the date of
    /// such text. A time of day is one alone. An instant has an offset, or is what the clocks of `zone` show. So is a UUID read, as a cast of text reads it. None when the text is neither.
    let tryParseTemporal (zone: string) (text: string) (target: LogicalType) : LiteralValue option =
        // (By the reader of the engine's casts, so that a text written in the query and one of a row say the same.)
        let bytes = Encoding.UTF8.GetBytes(text.Trim())
        if SqlTypes.classify target = SqlTypeClass.Instant then
            match IsoTemporal.TryReadInstant(ReadOnlySpan bytes, TimeZoneOffsets.For zone) with
            | true, nanos ->
                let ticks: int64 = Int128.op_Explicit (nanos / Int128.op_Implicit TimeSpan.NanosecondsPerTick)
                let ticks = DateTime.UnixEpoch.Ticks + ticks
                if ticks < 0L || ticks > DateTime.MaxValue.Ticks then None else Some(LiteralValue.DateTimeOffset(DateTimeOffset(ticks, TimeSpan.Zero)))
            | _ -> None
        elif SqlTypes.classify target = SqlTypeClass.Uuid then
            match Kaminari.Sazanami.Blocks.TextBlocks.TryReadUuid(ReadOnlySpan bytes) with
            | true, uuid -> Some(LiteralValue.Uuid uuid)
            | _ -> None
        elif SqlTypes.classify target = SqlTypeClass.Time then
            match IsoTemporal.TryReadClock(ReadOnlySpan bytes) with
            | true, nanos -> Some(LiteralValue.TimeOnly(TimeOnly(nanos / TimeSpan.NanosecondsPerTick)))
            | _ -> None
        else
        match IsoTemporal.TryReadMoment(ReadOnlySpan bytes) with
        | true, nanos ->
            let ticks: int64 = Int128.op_Explicit (nanos / Int128.op_Implicit TimeSpan.NanosecondsPerTick)
            let d = DateTime.SpecifyKind(DateTime.UnixEpoch.AddTicks ticks, DateTimeKind.Unspecified)
            if SqlTypes.classify target = SqlTypeClass.Date then Some(LiteralValue.Date(DateOnly.FromDateTime d)) else Some(LiteralValue.DateTime d)
        | _ -> None

    let parseTemporal (binder: SqlBinder) (span: SqlSpan) (text: string) (target: LogicalType) : LiteralValue =
        match tryParseTemporal binder.Zone text target, SqlTypes.classify target with
        | Some value, _ -> value
        | None, SqlTypeClass.Date -> fail binder span $"'{text}' is not a date" (Some "Write dates as 'YYYY-MM-DD' (a time after it is dropped); strptime(text, format) reads other forms.")
        | None, SqlTypeClass.Time -> fail binder span $"'{text}' is not a time of day" (Some "Write times as 'HH:MM' or 'HH:MM:SS.ffffff', from 00:00 to before 24:00.")
        | None, SqlTypeClass.Uuid -> fail binder span $"'{text}' is not a UUID" (Some "A UUID is 32 hexadecimal digits, as '47183823-2574-4bfd-b411-99ed177d3e43'.")
        | None, SqlTypeClass.Instant -> fail binder span $"'{text}' is not an instant" (Some "Write them as 'YYYY-MM-DD HH:MM:SS+HH:MM'; without an offset they are in the time zone of the query.")
        | None, _ when (tryParseTemporal binder.Zone text LogicalTypes.DatetimeUtc).IsSome ->
            fail binder span $"'{text}' has an offset, and a TIMESTAMP has no time zone" (Some $"Write TIMESTAMPTZ '{text}' for the instant.")
        | None, _ -> fail binder span $"'{text}' is not a timestamp" (Some "Write timestamps as 'YYYY-MM-DD HH:MM:SS'; strptime(text, format) reads other forms.")

    /// Text without its leading and trailing white space, as SQL reads a number or a date from it.
    let trimmed (text: ScalarExpr) =
        ScalarExpr.Function(ScalarFunction.Strip, [ text; lit (LiteralValue.Null LogicalTypes.String) ], LogicalTypes.String)

    /// Whether every value of the integer type `from` is one of `target`.
    let holds (target: int * bool) (from: int * bool) =
        match target, from with
        | (bits, true), (b, true) -> bits >= b
        | (bits, true), (b, false) -> bits > b
        | (bits, false), (b, false) -> bits >= b
        | _ -> false

    /// A numeric literal as a literal of a wider type (an integer literal compared with a BIGINT column is a BIGINT, so
    /// an IN list stays a list of literals), or None.
    let widenLiteral (expr: ScalarExpr) (target: LogicalType) : ScalarExpr option =
        let integer =
            match expr with
            | ScalarExpr.Literal(LiteralValue.Int16 v) -> Some(int64 v)
            | ScalarExpr.Literal(LiteralValue.Int32 v) -> Some(int64 v)
            | ScalarExpr.Literal(LiteralValue.Int64 v) -> Some v
            | _ -> None
        let exact =
            match expr, integer with
            | _, Some v -> Some(decimal v)
            | ScalarExpr.Cast(ScalarExpr.Literal(LiteralValue.Decimal m), _, _), _ -> Some m
            | _ -> None
        match SqlTypes.classify target, integer, exact with
        | SqlTypeClass.Integer(8, true), Some v, _ when v >= int64 SByte.MinValue && v <= int64 SByte.MaxValue -> Some(lit (LiteralValue.Int8(sbyte v)))
        | SqlTypeClass.Integer(8, false), Some v, _ when v >= 0L && v <= int64 Byte.MaxValue -> Some(lit (LiteralValue.UInt8(byte v)))
        | SqlTypeClass.Integer(16, false), Some v, _ when v >= 0L && v <= int64 UInt16.MaxValue -> Some(lit (LiteralValue.UInt16(uint16 v)))
        | SqlTypeClass.Integer(32, false), Some v, _ when v >= 0L && v <= int64 UInt32.MaxValue -> Some(lit (LiteralValue.UInt32(uint32 v)))
        | SqlTypeClass.Integer(64, false), _, Some m when m >= 0m && m <= decimal UInt64.MaxValue && Decimal.Truncate m = m -> Some(lit (LiteralValue.UInt64(uint64 m)))
        | SqlTypeClass.Integer(16, true), Some v, _ when v >= int64 Int16.MinValue && v <= int64 Int16.MaxValue -> Some(lit (LiteralValue.Int16(int16 v)))
        | SqlTypeClass.Integer(32, true), Some v, _ when v >= int64 Int32.MinValue && v <= int64 Int32.MaxValue -> Some(lit (LiteralValue.Int32(int v)))
        | SqlTypeClass.Integer(64, true), Some v, _ -> Some(lit (LiteralValue.Int64 v))
        | SqlTypeClass.Decimal _, _, Some m -> Some(ScalarExpr.Cast(lit (LiteralValue.Decimal m), target, false))
        | SqlTypeClass.Floating 64, _, Some m -> Some(lit (LiteralValue.Float64(float m)))
        | SqlTypeClass.Floating 32, _, Some m -> Some(lit (LiteralValue.Float32(float32 m)))
        | _ -> None

    /// The mean of decimals of `p` digits and `s` places by their total and how many they are (0: NULL): a decimal (Spark: p + 4, s + 4). The
    /// IR's Mean of decimals is LINQ's.
    let decimalMean (p: int, s: int) (total: ScalarExpr) (count: ScalarExpr) : SqlValue =
        let p', s' = SqlTypes.fitDecimal (p + 4) (s + 4)
        let result = SqlTypes.decimal (p', s')
        let wide = SqlTypes.decimal (SqlTypes.maxPrecision, s')
        // No values: the count is made null rather than 0 (the engine raises on a decimal division by zero).
        let none = ScalarExpr.Binary(BinaryOp.Eq, ScalarExpr.Cast(count, LogicalTypes.Int64, false), lit (LiteralValue.Int64 0L))
        let divisor = ScalarExpr.Conditional(none, lit (LiteralValue.Null wide), ScalarExpr.Cast(count, wide, false))
        value (ScalarExpr.Cast(ScalarExpr.Binary(BinaryOp.Divide, ScalarExpr.Cast(total, wide, false), divisor), result, false)) result

    /// Lists of one type as lists of another: their items by `item`, where they are of two types, and lists a type says no
    /// size of as ones of a fixed size by `sized`.
    let listsAs (item: ScalarExpr -> ScalarExpr) (sized: ScalarExpr -> ScalarExpr) (from: LogicalType, fromItem: LogicalType) (target: LogicalType, targetItem: LogicalType) (e: ScalarExpr) =
        match e, SqlTypes.fixedSize target with
        | ScalarExpr.Literal(LiteralValue.EmptyList _), None -> lit (LiteralValue.EmptyList targetItem)
        | _, size ->
            let any = LogicalType.ListOf targetItem
            let same = fromItem.Display = targetItem.Display || SqlTypes.sameNested fromItem targetItem
            let items = if same then e else ScalarExpr.Function(ScalarFunction.ListEval, [ e; item (ScalarExpr.Column "") ], any)
            match (if same then SqlTypes.fixedSize from else None), size with
            | has, wanted when has = wanted -> items
            | Some _, None -> ScalarExpr.Cast(items, any, true)
            | _ -> sized items

    /// A field of a struct.
    let fieldOf (whole: ScalarExpr) (name: string, t: LogicalType) : ScalarExpr =
        ScalarExpr.Function(ScalarFunction.StructFieldByName, [ whole; lit (LiteralValue.String name) ], t)

    /// A struct of these fields.
    let structValue (fields: (string * SqlValue) list) : SqlValue =
        let t = SqlTypes.structOf (fields |> List.map (fun (name, v) -> name, v.Type))
        // (Each value as its type: a literal's own may not be settled in the engine.)
        let typed (v: SqlValue) = match v.Expr with ScalarExpr.Literal _ when not (SqlTypes.isNull v.Type) -> ScalarExpr.Cast(v.Expr, v.Type, true) | e -> e
        value (ScalarExpr.Function(ScalarFunction.AsStruct, fields |> List.map (fun (name, v) -> ScalarExpr.Alias(typed v, name)), t)) t

    /// The fields of an item with its number.
    [<Literal>]
    let ItemField = "item"

    [<Literal>]
    let NumberField = "number"

    /// Lists side by side, as one of structs with a field for each.
    let zipped (shortest: bool) (fields: (string * ScalarExpr * LogicalType) list) : SqlValue =
        let t = LogicalType.ListOf(SqlTypes.structOf (fields |> List.map (fun (name, _, item) -> name, item)))
        value (ScalarExpr.Function(ScalarFunction.ListZip shortest, fields |> List.map (fun (name, list, _) -> ScalarExpr.Alias(list, name)), t)) t

    /// The type of the items UNNEST gives of a list.
    let unnestedItem (binder: SqlBinder) (span: SqlSpan) (list: SqlValue) : LogicalType =
        match SqlTypes.classify list.Type with
        | SqlTypeClass.List itemType -> itemType
        | other ->
            let hint =
                match other with
                | SqlTypeClass.Struct _ -> Some "The fields of a struct s are s.*."
                | SqlTypeClass.Map _ -> Some "The entries of a map m are map_entries(m)."
                | _ -> None
            fail binder span $"UNNEST takes a list, not a value of type {SqlTypes.display list.Type}" hint

    /// What UNNEST of so many levels takes apart of a type: how many lists within one another, what is in them, and the levels left for its fields.
    let unnestLevels (t: LogicalType) (depth: int) : struct (int * LogicalType * int) =
        let rec go (lists: int) (t: LogicalType) (left: int) =
            match SqlTypes.classify t with
            | SqlTypeClass.List item when left > 0 -> go (lists + 1) item (left - 1)
            | _ -> struct (lists, t, left)
        go 0 t depth

    /// Lists as one of structs, the item of each list in its field and, with `number`, the items' number from 1 in that field: as long as the longest.
    let sideBySide (lists: (string * ScalarExpr * LogicalType) list) (number: string option) : SqlValue =
        match number with
        | None -> zipped false lists
        | Some number ->
            let longest = match lists with [ (_, list, _) ] -> list | _ -> (zipped false lists).Expr
            zipped false (lists @ [ number, ScalarExpr.Function(ScalarFunction.ListNumbers, [ longest ], LogicalType.ListOf LogicalTypes.Int64), LogicalTypes.Int64 ])

    /// Structs of one type as structs of another, each field of it made by `field` of the fields the struct has (its values by name): written out
    /// field by field, as no engine pairs fields so in a cast. A NULL struct stays NULL.
    let structsAs (from: (string * LogicalType) list) (target: (string * LogicalType) list) (field: (string * SqlValue) list -> string * LogicalType -> ScalarExpr) (e: ScalarExpr) =
        let made (read: (string * SqlValue) list) = (structValue (target |> List.map (fun (name, t) -> name, value (field read (name, t)) t))).Expr
        match e with
        // (A struct made here: its values as they are, none worked out twice.)
        | ScalarExpr.Function(ScalarFunction.AsStruct, items, _) when items.Length = from.Length && items |> List.forall (function ScalarExpr.Alias _ -> true | _ -> false) ->
            made (List.map2 (fun item (name, t) -> name, value (match item with ScalarExpr.Alias(v, _) -> v | v -> v) t) items from)
        | _ ->
            let read = from |> List.map (fun (name, t) -> name, value (fieldOf e (name, t)) t)
            ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, e), lit (LiteralValue.Null(SqlTypes.structOf target)), made read)

    /// Structs as ones whose fields they meet in, in order: each by `field`.
    let structsMeeting (field: LogicalType -> LogicalType -> ScalarExpr -> ScalarExpr) (from: (string * LogicalType) list) (target: (string * LogicalType) list) (e: ScalarExpr) =
        let place (name: string) = target |> List.findIndex (fun (n, _) -> n = name)
        structsAs from target (fun read (name, t) -> let _, v = read.[place name] in field v.Type t v.Expr) e

    /// Instants as what the clocks of `zone` show, without a time zone.
    let inZone (zone: string) (e: ScalarExpr) : ScalarExpr =
        let made = ScalarExpr.Function(ScalarFunction.DtInZone zone, [ e ], LogicalTypes.Datetime)
        KnownTimes.tryFold made |> Option.defaultValue made

    /// Dates and timestamps without a time zone as the instants the clocks of `zone` show them at.
    let fromZone (zone: string) (from: LogicalType) (e: ScalarExpr) : ScalarExpr =
        let time = if from = LogicalTypes.Datetime then e else ScalarExpr.Cast(e, LogicalTypes.Datetime, false)
        let made = ScalarExpr.Function(ScalarFunction.DtFromZone zone, [ KnownTimes.tryFold time |> Option.defaultValue time ], LogicalTypes.DatetimeUtc)
        KnownTimes.tryFold made |> Option.defaultValue made

    /// A value as type `target`, that of an instant, where it is a date or a timestamp without a time zone; else a cast.
    let castInZone (zone: string) (from: LogicalType) (target: LogicalType) (e: ScalarExpr) : ScalarExpr =
        match SqlTypes.classify from, SqlTypes.classify target with
        | (SqlTypeClass.Date | SqlTypeClass.Timestamp), SqlTypeClass.Instant ->
            let instant = fromZone zone from e
            if target = LogicalTypes.DatetimeUtc then instant else ScalarExpr.Cast(instant, target, false)
        | _ -> ScalarExpr.Cast(e, target, false)

    /// An instant as a timestamp of the query's clocks; another value as it is.
    let local (binder: SqlBinder) (v: SqlValue) : SqlValue =
        if SqlTypes.classify v.Type = SqlTypeClass.Instant then value (inZone binder.Zone v.Expr) LogicalTypes.Datetime else v

    /// An instant as a timestamp of UTC's clocks, whose count since 1970 is the instant's; another value as it is.
    let utcClock (v: SqlValue) : SqlValue =
        if SqlTypes.classify v.Type = SqlTypeClass.Instant then value (inZone "UTC" v.Expr) LogicalTypes.Datetime else v

    /// A value of type `from` as the type `target` it meets another in, where a cast does it (numeric widening, of the
    /// items of lists too); times without a zone are read in `zone` where they meet instants.
    let rec widen (zone: string) (from: LogicalType) (target: LogicalType) (e: ScalarExpr) : ScalarExpr =
        if from.Display = target.Display || SqlTypes.sameNested from target then e
        else
            match SqlTypes.classify from, SqlTypes.classify target with
            | SqlTypeClass.List x, SqlTypeClass.List y -> listsAs (widen zone x y) (fun lists -> ScalarExpr.Cast(lists, target, true)) (from, x) (target, y) e
            | SqlTypeClass.Struct xs, SqlTypeClass.Struct ys -> structsMeeting (widen zone) xs ys e
            | _ -> castInZone zone from target e

    /// Lists of a fixed size as lists of any, which the functions of lists take and give; another value as it is.
    let ofAnySize (v: SqlValue) : SqlValue =
        match SqlTypes.fixedSize v.Type, SqlTypes.classify v.Type with
        | Some _, SqlTypeClass.List item -> value (ScalarExpr.Cast(v.Expr, LogicalType.ListOf item, true)) (LogicalType.ListOf item)
        | _ -> v

    /// A list, one without items where it is NULL.
    let orEmpty (v: SqlValue) : SqlValue =
        match SqlTypes.classify v.Type with
        | SqlTypeClass.List item -> { v with Expr = ScalarExpr.Coalesce [ v.Expr; lit (LiteralValue.EmptyList item) ] }
        | _ -> v

    /// How many items a list has.
    let itemCount (list: ScalarExpr) : ScalarExpr = ScalarExpr.Cast(ScalarExpr.Function(ScalarFunction.ListLen, [ list ], LogicalTypes.UInt32), LogicalTypes.Int64, false)

    /// Texts as instants: with an offset, or what the clocks of the query show. One that is none fails (`checks`), or is NULL.
    let instantOfText (binder: SqlBinder) (checks: bool) (text: ScalarExpr) (target: LogicalType) : ScalarExpr =
        let inZone = LogicalType.Arrow(Apache.Arrow.Types.TimestampType(Apache.Arrow.Types.TimeUnit.Microsecond, binder.Zone))
        let read = if checks then ScalarExprOps.checkedCast inZone ScalarExprOps.unguarded (trimmed text) else ScalarExpr.Cast(trimmed text, inZone, false)
        if inZone = target then read else ScalarExpr.Cast(read, target, false)

    /// A text as JSON, which it is looked at to be: one that is none fails the query, or with TRY_CAST is NULL.
    let jsonOfText (isTry: bool) (text: ScalarExpr) : SqlValue =
        let isValid = ScalarExpr.Function(ScalarFunction.JsonValid, [ text ], LogicalTypes.Boolean)
        let json = ScalarExpr.Conditional(isValid, text, lit (LiteralValue.Null SqlTypes.Json))
        value (if isTry then json else ScalarExpr.Function(ScalarFunction.RequirePresent "'{}' is no JSON (TRY_CAST gives NULL instead)", [ json; text; ScalarExprOps.unguarded ], SqlTypes.Json)) SqlTypes.Json

    /// A value of type NULL as one of type `t`: what is worked out, as error('...') is, stays and is no literal.
    let rec nullAs (t: LogicalType) (v: ScalarExpr) : ScalarExpr =
        match v with
        | ScalarExpr.Literal _ -> lit (LiteralValue.Null t)
        | ScalarExpr.Function(ScalarFunction.RequirePresent message, _ :: shown, _) ->
            let none = LogicalTypes.tryArrow t |> Option.map LogicalType.Arrow |> Option.defaultValue t
            ScalarExpr.Function(ScalarFunction.RequirePresent message, lit (LiteralValue.Null none) :: shown, t)
        | ScalarExpr.Conditional(test, a, b) -> ScalarExpr.Conditional(test, nullAs t a, nullAs t b)
        | ScalarExpr.Coalesce values -> ScalarExpr.Coalesce(values |> List.map (nullAs t))
        | _ -> ScalarExpr.Cast(v, t, false)

    /// How values of type `t` are written as JSON, where their types do not say it: what of them is JSON. One JSON has no text of is refused.
    let rec jsonWriting (binder: SqlBinder) (span: SqlSpan) (t: LogicalType) : JsonWriting =
        Depth.check ()
        let hasText (key: LogicalType) =
            match SqlTypes.classify key with
            | SqlTypeClass.List _ | SqlTypeClass.Struct _ | SqlTypeClass.Map _ | SqlTypeClass.Blob | SqlTypeClass.Interval | SqlTypeClass.Other -> false
            | _ -> true
        match SqlTypes.classify t with
        | SqlTypeClass.String when SqlTypes.isJson t -> JsonWriting.Json
        | SqlTypeClass.List item ->
            match jsonWriting binder span item with
            | JsonWriting.ByType -> JsonWriting.ByType
            | item -> JsonWriting.Items item
        | SqlTypeClass.Struct fields ->
            let fields = fields |> List.map (fun (_, t) -> jsonWriting binder span t)
            if fields |> List.forall _.IsByType then JsonWriting.ByType else JsonWriting.Fields fields
        | SqlTypeClass.Map(key, item) when hasText key ->
            match jsonWriting binder span item with
            | JsonWriting.ByType -> JsonWriting.ByType
            | item -> JsonWriting.Entries item
        | SqlTypeClass.Map(key, _) -> fail binder span $"A map with keys of type {SqlTypes.display key} is not written as JSON, where a name is a text" (Some "Its entries are: to_json(map_entries(m)).")
        | SqlTypeClass.Interval -> fail binder span "An INTERVAL is not written as JSON: it has no text here" (Some "Its seconds are a number: EXTRACT(EPOCH FROM x).")
        | SqlTypeClass.Other -> fail binder span $"A value of type {SqlTypes.display t} is not written as JSON" None
        | _ -> JsonWriting.ByType

    /// JSON of values beside each other.
    let jsonOf (binder: SqlBinder) (making: JsonMaking) (values: (SqlSpan * SqlValue) list) : SqlValue =
        // (A literal's own type may not be settled in the engine.)
        let typed (v: SqlValue) = match v.Expr with ScalarExpr.Literal _ when not (SqlTypes.isNull v.Type) -> ScalarExpr.Cast(v.Expr, v.Type, true) | e -> e
        let writings = values |> List.map (fun (span, v) -> jsonWriting binder span v.Type)
        value (ScalarExpr.Function(ScalarFunction.JsonMade(making, writings, binder.Zone), values |> List.map (snd >> typed), SqlTypes.Json)) SqlTypes.Json

    /// `to_json(v)`: JSON as it is, another value as the JSON that says it; NULL for NULL.
    let toJson (binder: SqlBinder) (span: SqlSpan) (v: SqlValue) : SqlValue =
        if SqlTypes.isJson v.Type then v
        elif SqlTypes.isNull v.Type then nullOf SqlTypes.Json
        else jsonOf binder JsonMaking.Value [ span, v ]

    /// A value as type `target`, for an implicit conversion: a NULL literal typed, a numeric literal widened, a string
    /// literal read as a date, otherwise a cast (numeric widening, which cannot fail).
    let rec convert (binder: SqlBinder) (span: SqlSpan) (v: SqlValue) (target: LogicalType) : SqlValue =
        if SqlTypes.isJson target && not (SqlTypes.isJson v.Type || SqlTypes.isNull v.Type) then jsonOfText false v.Expr
        elif v.Type.Display = target.Display || SqlTypes.sameNested v.Type target then v
        else
            match v.Expr, SqlTypes.classify target with
            | ScalarExpr.Literal(LiteralValue.Null _), _ -> nullOf target
            | worked, _ when SqlTypes.isNull v.Type -> value (nullAs target worked) target
            | literal, _ when (widenLiteral literal target).IsSome -> value (widenLiteral literal target).Value target
            | ScalarExpr.Literal(LiteralValue.String text), (SqlTypeClass.Date | SqlTypeClass.Time | SqlTypeClass.Timestamp | SqlTypeClass.Instant | SqlTypeClass.Uuid) ->
                let literal = lit (parseTemporal binder span text target)
                // (The literal of a timestamp counts microseconds.)
                value (match SqlTypes.classify target with
                       | SqlTypeClass.Timestamp when target <> LogicalTypes.Datetime -> ScalarExpr.Cast(literal, target, false)
                       | SqlTypeClass.Instant when target <> LogicalTypes.DatetimeUtc -> ScalarExpr.Cast(literal, target, false)
                       | _ -> literal) target
            | _, SqlTypeClass.Instant when SqlTypes.classify v.Type = SqlTypeClass.String -> value (instantOfText binder true v.Expr target) target
            | _, (SqlTypeClass.Date | SqlTypeClass.Time | SqlTypeClass.Timestamp | SqlTypeClass.Uuid) when SqlTypes.classify v.Type = SqlTypeClass.String ->
                value (ScalarExprOps.checkedCast target ScalarExprOps.unguarded (trimmed v.Expr)) target
            | _, SqlTypeClass.List y when (match SqlTypes.classify v.Type with SqlTypeClass.List _ -> true | _ -> false) ->
                let x = match SqlTypes.classify v.Type with SqlTypeClass.List x -> x | _ -> y
                value (listsAs (fun item -> (convert binder span (value item x) y).Expr) (fun lists -> ScalarExpr.Cast(lists, target, true)) (v.Type, x) (target, y) v.Expr) target
            | _, SqlTypeClass.Struct ys when (match SqlTypes.classify v.Type with SqlTypeClass.Struct _ -> true | _ -> false) ->
                let xs = match SqlTypes.classify v.Type with SqlTypeClass.Struct xs -> xs | _ -> ys
                value (structsMeeting (fun x y field -> (convert binder span (value field x) y).Expr) xs ys v.Expr) target
            | _ -> value (castInZone binder.Zone v.Type target v.Expr) target

    /// Values that meet, the whole numbers written out among them in the type of the unsigned integers beside them where it holds them (`u = 5`
    /// compares UINTEGERs, `CASE ... THEN u ELSE 0 END` is one).
    let literalsBeside (values: SqlValue list) : SqlValue list =
        match values |> List.map (fun v -> v.Type) |> List.filter SqlTypes.isUnsigned with
        | [] -> values
        | unsigned ->
            let t = unsigned |> List.reduce (fun a b -> SqlTypes.commonNumeric a b |> Option.defaultValue a)
            values
            |> List.map (fun v ->
                match SqlTypes.classify v.Type with
                | SqlTypeClass.Integer _
                | SqlTypeClass.Decimal(_, 0) -> widenLiteral v.Expr t |> Option.map (fun e -> value e t) |> Option.defaultValue v
                | _ -> v)

    /// Values to be compared, of which some are JSON and others texts: texts all of them, as JSON is compared by its text.
    let private textsCompared (what: string) (values: SqlValue list) : SqlValue list =
        let isText (v: SqlValue) = SqlTypes.classify v.Type = SqlTypeClass.String && not (SqlTypes.isJson v.Type)
        if what.StartsWith("compare", StringComparison.Ordinal) && List.exists isText values && values |> List.exists (fun v -> SqlTypes.isJson v.Type) then
            values |> List.map (fun v -> if SqlTypes.isJson v.Type then { v with Type = LogicalTypes.String } else v)
        else values

    /// Two values in the type they meet in, or a failure naming both types.
    let unify (binder: SqlBinder) (span: SqlSpan) (what: string) (a: SqlValue) (b: SqlValue) =
        let a, b = match textsCompared what (literalsBeside [ a; b ]) with [ x; y ] -> x, y | _ -> a, b
        // A known instant beside a column without a time zone, compared: the time UTC's clocks show then, and the column stays as it is, for readers to skip files by.
        let clocked (x: SqlValue) (beside: SqlValue) =
            match x.Expr, SqlTypes.classify beside.Type with
            | ScalarExpr.Literal(LiteralValue.DateTimeOffset _), (SqlTypeClass.Timestamp | SqlTypeClass.Date) when what = "compare" && binder.Zone = "UTC" -> utcClock x
            | _ -> x
        let a, b = clocked a b, clocked b a
        match SqlTypes.common a.Type b.Type with
        | Some t -> convert binder span a t, convert binder span b t, t
        | None -> fail binder span $"Cannot {what} {SqlTypes.display a.Type} and {SqlTypes.display b.Type}" (SqlTypes.nestedAdvice a.Type b.Type)

    /// Values in the one type they all meet in.
    let unifyAll (binder: SqlBinder) (spans: SqlSpan list) (what: string) (values: SqlValue list) =
        let values = textsCompared what (literalsBeside values)
        let t =
            values
            |> List.map (fun v -> v.Type)
            |> List.reduce (fun a b ->
                match SqlTypes.common a b with
                | Some t -> t
                | None -> fail binder spans.Head $"Cannot {what} {SqlTypes.display a} and {SqlTypes.display b}" (SqlTypes.nestedAdvice a b))
        List.map2 (fun v span -> convert binder span v t) values spans, t

    /// The type and IR literal of a numeric literal as written.
    let numberLiteral (binder: SqlBinder) (span: SqlSpan) (literal: SqlLiteral) : SqlValue =
        match literal with
        | SqlLiteral.Integer text ->
            match Int32.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture) with
            | true, v -> value (lit (LiteralValue.Int32 v)) LogicalTypes.Int32
            | _ ->
                match Int64.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture) with
                | true, v -> value (lit (LiteralValue.Int64 v)) LogicalTypes.Int64
                | _ ->
                    match Decimal.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture) with
                    | true, v ->
                        let t = SqlTypes.decimal (max 1 (text.TrimStart('0').Length), 0)
                        value (ScalarExpr.Cast(lit (LiteralValue.Decimal v), t, false)) t
                    | _ -> fail binder span $"The number {text} is too large" (Some "Write it as a floating value, with an exponent (1e30).")
        | SqlLiteral.Decimal text ->
            let point = text.IndexOf '.'
            let integral = text.Substring(0, point).TrimStart('0').Length
            let scale = text.Length - point - 1
            let precision = max 1 (integral + scale)
            match Decimal.TryParse(text, NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture) with
            | true, v when precision <= SqlTypes.maxPrecision ->
                let t = SqlTypes.decimal (precision, scale)
                value (ScalarExpr.Cast(lit (LiteralValue.Decimal v), t, false)) t
            | _ -> fail binder span $"The number {text} has more digits than a decimal holds" (Some "Write it as a floating value, with an exponent.")
        | SqlLiteral.Float text -> value (lit (LiteralValue.Float64(Double.Parse(text, CultureInfo.InvariantCulture)))) LogicalTypes.Float64
        | _ -> invalidOp "not a number"

    let expectBoolean (binder: SqlBinder) (span: SqlSpan) (where: string) (v: SqlValue) =
        match SqlTypes.classify v.Type with
        | SqlTypeClass.Boolean -> v
        | SqlTypeClass.Null -> value (nullAs LogicalTypes.Boolean v.Expr) LogicalTypes.Boolean
        | _ -> fail binder span $"{where} must be a condition, not a value of type {SqlTypes.display v.Type}" None

    /// Structs are equal or not, and sorted; which is the lesser no comparison says (engines differ in where a NULL field stands).
    let expectOrdered (binder: SqlBinder) (span: SqlSpan) (what: string) (t: LogicalType) =
        if SqlTypes.holdsStruct t then
            fail binder span $"{what} cannot order values of type {SqlTypes.display t}" (Some "Structs are compared by = and <>, and sorted by ORDER BY: compare their fields.")

    let expectNumeric (binder: SqlBinder) (span: SqlSpan) (what: string) (v: SqlValue) =
        if not (SqlTypes.isNumeric v.Type || SqlTypes.isNull v.Type) then
            fail binder span $"{what} needs a number, not a value of type {SqlTypes.display v.Type}" None

    let noFieldInCommon (binder: SqlBinder) (span: SqlSpan) (from: string list) (target: string list) : unit =
        let shown (names: string list) = String.Join(", ", names)
        fail binder span $"A cast pairs the fields of two structs by name, and these have none in common: {shown from} and {shown target}" None

    /// The type `from_json` reads values as: one of SQL's by its name, or as DuckDB writes it in JSON: `{"a": "INTEGER", "b": ["VARCHAR"]}`.
    let jsonShape (binder: SqlBinder) (span: SqlSpan) (shape: string) : LogicalType =
        let example = Some "Write STRUCT(id INTEGER, tags VARCHAR[]), or {\"id\": \"INTEGER\", \"tags\": [\"VARCHAR\"]}."
        let named (name: string) =
            let read = try SqlParser.parseType name with :? SqlException as e -> fail binder span $"'{name}' is no type: {e.Reason}" example
            match SqlTypes.ofTypeName read with
            | Some t -> t
            | None -> fail binder span $"'{name}' is no type" (Some $"Types: {SqlTypes.names}.")
        let rec ofElement (e: System.Text.Json.JsonElement) : LogicalType =
            Depth.check ()
            match e.ValueKind with
            | System.Text.Json.JsonValueKind.String -> named (e.GetString())
            | System.Text.Json.JsonValueKind.Array when e.GetArrayLength() = 1 -> LogicalType.ListOf(ofElement e.[0])
            | System.Text.Json.JsonValueKind.Object when e.EnumerateObject() |> Seq.isEmpty |> not ->
                let fields = e.EnumerateObject() |> Seq.map (fun p -> p.Name, ofElement p.Value) |> List.ofSeq
                match fields |> List.countBy (fun (name, _) -> name.ToUpperInvariant()) |> List.tryFind (fun (_, count) -> count > 1) with
                | Some(name, _) -> fail binder span $"The type has two fields named {name}, case aside" None
                | None -> SqlTypes.structOf fields
            | _ -> fail binder span $"{e.GetRawText()} says no type" example
        match shape.TrimStart() with
        | s when s.StartsWith '{' || s.StartsWith '[' || s.StartsWith '"' ->
            use document = try System.Text.Json.JsonDocument.Parse shape with :? System.Text.Json.JsonException as e -> fail binder span $"The type is no JSON: {e.Message}" example
            ofElement document.RootElement
        | _ -> named shape

    /// A whole number as a BIGINT, or a refusal.
    let whole (binder: SqlBinder) (span: SqlSpan) (what: string) (v: SqlValue) : ScalarExpr =
        match v.Expr, SqlTypes.classify v.Type with
        | ScalarExpr.Literal(LiteralValue.Int32 n), _ -> lit (LiteralValue.Int64(int64 n))
        | _, SqlTypeClass.Integer(64, true) -> v.Expr
        | _, SqlTypeClass.Integer _ -> ScalarExpr.Cast(v.Expr, LogicalTypes.Int64, false)
        | _, SqlTypeClass.Null -> lit (LiteralValue.Null LogicalTypes.Int64)
        | _ -> fail binder span $"{what} is a whole number, not a value of type {SqlTypes.display v.Type}" None

    /// What becomes of a JSON value that is none of the type it is read as.
    [<RequireQualifiedAccess>]
    type JsonFit =
        /// NULL stands for it, and for a member that is not there (from_json, TRY_CAST).
        | Lenient
        /// It fails the query, and a member that is not there does; one the type does not name is passed over (from_json_strict).
        | Strict
        /// The same, and the members are those of the type alone (CAST).
        | Exact

    /// `CAST(v AS target)`, `TRY_CAST(v AS target)`.
    let rec castTo (binder: SqlBinder) (span: SqlSpan) (operandSpan: SqlSpan) (v: SqlValue) (target: LogicalType) (isTry: bool) : SqlValue =
        // A conversion that cannot fail is a strict Cast; one that may is checked (CheckedNarrow, CheckedRescale,
        // CheckedCast: it fails only on rows the expression reaches), or null where TRY_CAST does not convert.
        let exact = value (ScalarExpr.Cast(v.Expr, target, true)) target
        let lenient (e: ScalarExpr) = value (ScalarExpr.Cast(e, target, false)) target
        let narrowed (whole: ScalarExpr) =
            if isTry then value (ScalarExpr.Function(ScalarFunction.NarrowOrNull, [ whole ], target)) target
            else value (ScalarExprOps.checkedNarrow target ScalarExprOps.unguarded whole) target
        let converted (e: ScalarExpr) = if isTry then lenient e else value (ScalarExprOps.checkedCast target ScalarExprOps.unguarded e) target
        match v.Expr, SqlTypes.classify v.Type, SqlTypes.classify target with
        | _, from, _ when SqlTypes.isJson target && not (SqlTypes.isJson v.Type) ->
            match from with
            | SqlTypeClass.String -> jsonOfText isTry v.Expr
            | SqlTypeClass.Null -> nullOf target
            | _ -> toJson binder span v
        | _, _, other when SqlTypes.isJson v.Type && not (SqlTypes.isJson target) ->
            match other with
            | SqlTypeClass.String -> value v.Expr target
            | SqlTypeClass.List _ | SqlTypeClass.Struct _ | SqlTypeClass.Map _ -> jsonAs (if isTry then JsonFit.Lenient else JsonFit.Exact) binder span v.Expr "$" target
            | _ ->
                // Of a JSON value the text it says: '"2024-01-31"' is a date, 'null' NULL.
                let said = ScalarExpr.Function(ScalarFunction.JsonRead(JsonReading.Text, "$"), [ v.Expr; ScalarExprOps.unguarded ], LogicalTypes.String)
                castTo binder span operandSpan (value said LogicalTypes.String) target isTry
        | ScalarExpr.Literal(LiteralValue.String text), _, (SqlTypeClass.Date | SqlTypeClass.Time | SqlTypeClass.Timestamp | SqlTypeClass.Instant | SqlTypeClass.Uuid) when isTry ->
            value (lit (tryParseTemporal binder.Zone text target |> Option.defaultValue (LiteralValue.Null target))) target
        | ScalarExpr.Literal(LiteralValue.String text), _, (SqlTypeClass.Date | SqlTypeClass.Time | SqlTypeClass.Timestamp | SqlTypeClass.Instant | SqlTypeClass.Uuid) ->
            value (lit (parseTemporal binder operandSpan text target)) target
        | _ when v.Type.Display = target.Display || SqlTypes.sameNested v.Type target -> v
        | ScalarExpr.Literal _, SqlTypeClass.Null, SqlTypeClass.Struct _ -> nullOf target
        | ScalarExpr.Literal _, SqlTypeClass.Null, _ -> exact
        | worked, SqlTypeClass.Null, _ -> value (nullAs target worked) target
        // A map casts to a map (keys and values converted; TRY_CAST: null where a value does not convert).
        | _, SqlTypeClass.Map _, SqlTypeClass.Map _ -> if isTry then lenient v.Expr else exact
        | _, SqlTypeClass.Blob, SqlTypeClass.Blob -> v
        | _, SqlTypeClass.String, SqlTypeClass.Blob ->
            fail binder span "Cannot cast VARCHAR to BLOB: a text says bytes in more ways than one" (Some "encode(x) gives the bytes of the text itself, unhex(x) and from_base64(x) those it says.")
        | _, SqlTypeClass.Blob, SqlTypeClass.String ->
            fail binder span "Cannot cast BLOB to VARCHAR: there is more than one text of bytes" (Some "decode(x) gives the text they are in UTF-8, hex(x) and to_base64(x) one of any bytes.")
        | _, SqlTypeClass.Blob, _
        | _, _, SqlTypeClass.Blob -> fail binder span $"Cannot cast {SqlTypes.display v.Type} to {SqlTypes.display target}" None
        | _, SqlTypeClass.Map _, _
        | _, _, SqlTypeClass.Map _ ->
            fail binder span $"Cannot cast {SqlTypes.display v.Type} to {SqlTypes.display target}: a map casts only to a map" None
        // A list casts to a list, item by item; to one of a fixed size it fails where it has another number of items (TRY_CAST: NULL).
        | _, SqlTypeClass.List x, SqlTypeClass.List y ->
            let sized (lists: ScalarExpr) = if isTry then ScalarExpr.Cast(lists, target, false) else ScalarExprOps.checkedCast target ScalarExprOps.unguarded lists
            value (listsAs (fun item -> (castTo binder span operandSpan (value item x) y isTry).Expr) sized (v.Type, x) (target, y) v.Expr) target
        | _, SqlTypeClass.List _, _
        | _, _, SqlTypeClass.List _ ->
            fail binder span $"Cannot cast {SqlTypes.display v.Type} to {SqlTypes.display target}: a list casts only to a list" None
        // A struct casts to a struct, its fields paired by name (case aside): one it lacks is NULL, one the type lacks is dropped.
        | _, SqlTypeClass.Struct xs, SqlTypeClass.Struct ys ->
            let same (a: string) (b: string, _) = String.Equals(a, b, StringComparison.OrdinalIgnoreCase)
            if not (ys |> List.exists (fun (n, _) -> xs |> List.exists (same n))) then noFieldInCommon binder span (List.map fst xs) (List.map fst ys)
            let field (read: (string * SqlValue) list) (name: string, t: LogicalType) =
                match read |> List.filter (fun (n, _) -> n = name), read |> List.filter (same name) with
                | [ _, v ], _
                | [], [ _, v ] -> (castTo binder span operandSpan v t isTry).Expr
                | [], [] -> lit (LiteralValue.Null t)
                | _ -> fail binder span $"The struct has more than one field named {name}, case aside" (Some "Make the struct of the fields one by one: {'a': s.\"a\"}.")
            value (structsAs xs ys field v.Expr) target
        | _, SqlTypeClass.Struct _, _
        | _, _, SqlTypeClass.Struct _ ->
            fail binder span $"Cannot cast {SqlTypes.display v.Type} to {SqlTypes.display target}: a struct casts only to a struct" None
        // SQL rounds to the nearest integer, halves away from zero (the IR's cast truncates); beyond the type fails.
        | _, SqlTypeClass.Floating _, SqlTypeClass.Integer _ ->
            narrowed (ScalarExpr.Function(ScalarFunction.Round RoundMode.HalfAwayFromZero, [ v.Expr; lit (LiteralValue.Int32 0) ], v.Type))
        | _, SqlTypeClass.Decimal(p, s), SqlTypeClass.Integer _ ->
            // Rounded as a decimal one digit wider (the rounding may carry), then narrowed.
            let whole = if s = 0 then v.Expr else ScalarExprOps.checkedRescale (SqlTypes.decimal (min SqlTypes.maxPrecision (p - s + 1), 0)) ScalarExprOps.unguarded v.Expr
            narrowed whole
        | _, SqlTypeClass.Integer(fromBits, fromSigned), SqlTypeClass.Integer(bits, signed) ->
            if holds (bits, signed) (fromBits, fromSigned) then exact else narrowed v.Expr
        | _, (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _), SqlTypeClass.Decimal(p, s) ->
            let p1, s1 = (SqlTypes.asDecimal v.Type).Value
            if p1 - s1 <= p - s && s1 <= s then exact
            elif isTry && s1 <= s then lenient v.Expr
            elif isTry then value (ScalarExpr.Function(ScalarFunction.RescaleOrNull, [ v.Expr ], target)) target
            else value (ScalarExprOps.checkedRescale target ScalarExprOps.unguarded (ScalarExpr.Cast(v.Expr, SqlTypes.decimal (p1, s1), true))) target
        | _, SqlTypeClass.Floating _, SqlTypeClass.Decimal _ when isTry -> value (ScalarExpr.Function(ScalarFunction.RescaleOrNull, [ v.Expr ], target)) target
        | _, SqlTypeClass.String, SqlTypeClass.Instant -> value (instantOfText binder (not isTry) v.Expr target) target
        | _, SqlTypeClass.String, _ -> converted (trimmed v.Expr)
        // Instants are shown, and read, by the query's clocks; as text with the offset they have there.
        | _, SqlTypeClass.Instant, SqlTypeClass.Instant -> exact
        | _, SqlTypeClass.Instant, SqlTypeClass.String ->
            let shown = LogicalType.Arrow(Apache.Arrow.Types.TimestampType(Apache.Arrow.Types.TimeUnit.Microsecond, binder.Zone))
            value (ScalarExpr.Cast((if shown = v.Type then v.Expr else ScalarExpr.Cast(v.Expr, shown, false)), target, true)) target
        | _, SqlTypeClass.Instant, (SqlTypeClass.Date | SqlTypeClass.Time | SqlTypeClass.Timestamp) -> castTo binder span operandSpan (local binder v) target isTry
        | _, (SqlTypeClass.Date | SqlTypeClass.Timestamp), SqlTypeClass.Instant -> value (castInZone binder.Zone v.Type target v.Expr) target
        | _, SqlTypeClass.Instant, _ ->
            fail binder span $"Cannot cast TIMESTAMPTZ to {SqlTypes.display target}" (Some "Its seconds since 1970 are EXTRACT(EPOCH FROM ts), its milliseconds epoch_ms(ts).")
        | _, _, SqlTypeClass.Instant -> fail binder span $"Cannot cast {SqlTypes.display v.Type} to TIMESTAMPTZ" (Some "Seconds since 1970 are made one by to_timestamp(s).")
        | _, SqlTypeClass.Timestamp, SqlTypeClass.Time -> value (ScalarExpr.Function(ScalarFunction.DtTime, [ v.Expr ], LogicalTypes.Time)) LogicalTypes.Time
        | _, SqlTypeClass.Time, SqlTypeClass.Time -> exact
        | _, SqlTypeClass.Time, _ when SqlTypes.classify target <> SqlTypeClass.String ->
            fail binder span $"Cannot cast TIME to {SqlTypes.display target}" (Some "Its seconds since midnight are EXTRACT(EPOCH FROM t); a date and a time of day are a timestamp: d + t.")
        | _, SqlTypeClass.Uuid, _ when SqlTypes.classify target <> SqlTypeClass.String -> fail binder span $"Cannot cast UUID to {SqlTypes.display target}" (Some "It is cast to VARCHAR.")
        | _, _, SqlTypeClass.Uuid -> fail binder span $"Cannot cast {SqlTypes.display v.Type} to UUID" (Some "Texts are cast to one; gen_random_uuid() makes one.")
        | _, _, SqlTypeClass.Time ->
            fail binder span $"Cannot cast {SqlTypes.display v.Type} to TIME" (Some "Texts ('10:30:00') and timestamps are cast to a time of day; make_time(h, m, s) makes one of numbers.")
        | _, (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _ | SqlTypeClass.Floating _ | SqlTypeClass.Boolean), (SqlTypeClass.Date | SqlTypeClass.Timestamp) ->
            fail binder span $"Cannot cast {SqlTypes.display v.Type} to {SqlTypes.display target}" (Some "A date is a text, '2024-01-31', or so many days from another: DATE '1970-01-01' + n. Seconds since 1970 are made an instant by to_timestamp(s).")
        | _, (SqlTypeClass.Date | SqlTypeClass.Timestamp | SqlTypeClass.Interval), (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _ | SqlTypeClass.Floating _ | SqlTypeClass.Boolean) ->
            fail binder span $"Cannot cast {SqlTypes.display v.Type} to {SqlTypes.display target}" (Some "Its seconds are EXTRACT(EPOCH FROM x), a part of a date EXTRACT(YEAR FROM x), and the days between two dates a - b.")
        | _, _, SqlTypeClass.String
        | _, (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _ | SqlTypeClass.Floating _ | SqlTypeClass.Boolean), SqlTypeClass.Floating _
        | _, (SqlTypeClass.Integer _ | SqlTypeClass.Floating _), SqlTypeClass.Boolean
        | _, SqlTypeClass.Boolean, (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _)
        | _, (SqlTypeClass.Date | SqlTypeClass.Timestamp), (SqlTypeClass.Date | SqlTypeClass.Timestamp) -> exact
        | _ -> converted v.Expr

    /// The value at `path` of a JSON text as `t`: a struct of its members, a list of its items, a map of its names and values, anything else a cast of its text. A null is NULL; what is
    /// none of its type, or is not there, is what `fit` says.
    and jsonAs (fit: JsonFit) (binder: SqlBinder) (span: SqlSpan) (json: ScalarExpr) (path: string) (t: LogicalType) : SqlValue =
        Depth.check ()
        let read (reading: JsonReading) = ScalarExpr.Function(ScalarFunction.JsonRead(reading, path), [ json; ScalarExprOps.unguarded ], LogicalTypes.String)
        let readAll (reading: JsonReading) (steps: string) = ScalarExpr.Function(ScalarFunction.JsonReadAll(reading, path + steps), [ json; ScalarExprOps.unguarded ], LogicalType.ListOf LogicalTypes.String)
        let both (a: ScalarExpr) (b: ScalarExpr) = ScalarExpr.Binary(BinaryOp.And, a, b)
        let isA (kind: string) = ScalarExpr.Binary(BinaryOp.Eq, read JsonReading.Type, lit (LiteralValue.String kind))
        // The value where `fits` holds, else NULL or a failure (not of a null: there is no text to show then).
        let fitting (what: string) (fits: ScalarExpr) (made: ScalarExpr) =
            let made = ScalarExpr.Conditional(fits, made, lit (LiteralValue.Null t))
            value (if fit.IsLenient then made else ScalarExpr.Function(ScalarFunction.RequirePresent $"The JSON value {{}} is no {SqlTypes.display t}: {what} (TRY_CAST gives NULL instead)", [ made; read JsonReading.Text; ScalarExprOps.unguarded ], t)) t
        // The texts of a list's items or a map's values, each as `item`.
        let isText (item: LogicalType) = SqlTypes.classify item = SqlTypeClass.String && not (SqlTypes.isJson item)
        let textsFor (item: LogicalType) (steps: string) = readAll (if isText item then JsonReading.Text else JsonReading.Json) steps
        let itemOf (item: LogicalType) (text: ScalarExpr) = if isText item || SqlTypes.isJson item then text else (jsonAs fit binder span text "$" item).Expr
        match SqlTypes.classify t, SqlTypes.fixedSize t with
        | SqlTypeClass.Struct fields, _ ->
            let steps (name: string) = Kaminari.Sazanami.Json.JsonPath.OfName(name).Substring 1
            let made = structValue (fields |> List.map (fun (name, t) -> name, jsonAs fit binder span json (path + steps name) t))
            if fit.IsLenient then value (ScalarExpr.Conditional(ScalarExpr.Unary(UnaryOp.IsNull, read JsonReading.Text), lit (LiteralValue.Null t), made.Expr)) t
            else
                let isThere (name: string, _) = ScalarExpr.Function(ScalarFunction.JsonRead(JsonReading.Exists, path + steps name), [ json; ScalarExprOps.unguarded ], LogicalTypes.Boolean)
                let named = ScalarExpr.Function(ScalarFunction.JsonRead(JsonReading.Names, path), [ json; ScalarExprOps.unguarded ], LogicalType.ListOf LogicalTypes.String)
                let areAll = fields |> List.map isThere |> List.fold both (isA "OBJECT")
                let fits = if fit.IsStrict then areAll else both areAll (ScalarExpr.Binary(BinaryOp.Eq, itemCount named, lit (LiteralValue.Int64(int64 fields.Length))))
                fitting (if fit.IsStrict then "it is an object with a member of each of these names" else "it is an object of members with these names, each once") fits made.Expr
        | SqlTypeClass.List item, Some _ -> castTo binder span span (jsonAs fit binder span json path (LogicalType.ListOf item)) t fit.IsLenient
        | SqlTypeClass.List item, _ ->
            let items = textsFor item "[*]"
            let converted = if isText item || SqlTypes.isJson item then items else ScalarExpr.Function(ScalarFunction.ListEval, [ items; itemOf item (ScalarExpr.Column "") ], t)
            fitting "it is an array" (isA "ARRAY") converted
        | SqlTypeClass.Map(key, item), _ ->
            let keyType = LogicalType.ListOf key
            let names = ScalarExpr.Function(ScalarFunction.JsonRead(JsonReading.Names, path), [ json; ScalarExprOps.unguarded ], LogicalType.ListOf LogicalTypes.String)
            let keys =
                if isText key then names
                else ScalarExpr.Function(ScalarFunction.ListEval, [ names; (castTo binder span span (value (ScalarExpr.Column "") LogicalTypes.String) key fit.IsLenient).Expr ], keyType)
            let values =
                let texts = textsFor item ".*"
                if isText item || SqlTypes.isJson item then texts else ScalarExpr.Function(ScalarFunction.ListEval, [ texts; itemOf item (ScalarExpr.Column "") ], LogicalType.ListOf item)
            let entries = zipped true [ "key", keys, key; "value", values, item ]
            let isEachOnce = ScalarExpr.Binary(BinaryOp.Eq, itemCount keys, itemCount (ScalarExpr.Function(ScalarFunction.ListUnique, [ keys ], keyType)))
            let areKeys = ScalarExpr.Function(ScalarFunction.ListAll, [ keys; ScalarExpr.Unary(UnaryOp.IsNotNull, ScalarExpr.Column "") ], LogicalTypes.Boolean)
            fitting "it is an object with each name once" (both (isA "OBJECT") (both areKeys isEachOnce)) (ScalarExpr.Function(ScalarFunction.MapOfEntries, [ entries.Expr; ScalarExprOps.unguarded ], t))
        | (SqlTypeClass.Blob | SqlTypeClass.Interval | SqlTypeClass.Null | SqlTypeClass.Other), _ -> fail binder span $"JSON is read as no {SqlTypes.display t}" None
        | SqlTypeClass.String, _ -> value (read (if SqlTypes.isJson t then JsonReading.Json else JsonReading.Text)) t
        | _ -> castTo binder span span (value (read JsonReading.Text) LogicalTypes.String) t fit.IsLenient

    /// Whether an expression is a list written without a value of a type: `[]`, `[NULL]`.
    let rec isUntyped (e: SqlExpr) : bool =
        match e.Kind with
        | SqlExprKind.ArrayLiteral items -> items |> List.forall (fun i -> (match i.Kind with SqlExprKind.Literal SqlLiteral.Null -> true | _ -> isUntyped i))
        | _ -> false

    /// A list of the items (each already of the item type), in order; no item: the empty list of that type.
    let listValue (items: ScalarExpr list) (itemType: LogicalType) : SqlValue =
        let t = LogicalType.ListOf itemType
        match items, SqlTypes.classify itemType with
        | [], _ -> value (lit (LiteralValue.EmptyList itemType)) t
        | _, (SqlTypeClass.List _ | SqlTypeClass.Map _ | SqlTypeClass.Struct _ | SqlTypeClass.Blob | SqlTypeClass.Other) -> value (ScalarExpr.Function(ScalarFunction.ListOf, items, t)) t
        // (Each item as the item type: a literal's own type may not be settled in the engine.)
        | _ -> value (ScalarExpr.Function(ScalarFunction.ListOf, items |> List.map (fun e -> ScalarExpr.Cast(e, itemType, true)), t)) t

    /// Such a list as one of the type `t`; `refusal` where that is none of lists.
    let rec typedAs (refusal: SqlSpan -> LogicalType -> SqlValue) (t: LogicalType) (e: SqlExpr) : SqlValue =
        match e.Kind, SqlTypes.classify t with
        | SqlExprKind.ArrayLiteral items, SqlTypeClass.List item -> listValue (items |> List.map (fun i -> (typedAs refusal item i).Expr)) item
        | SqlExprKind.ArrayLiteral _, _ -> refusal e.Span t
        | _ -> nullOf t

    /// `e - n`, computed here for a literal.
    let less (e: ScalarExpr) (n: int64) : ScalarExpr =
        match e with
        | ScalarExpr.Literal(LiteralValue.Int64 v) when v > Int64.MinValue + n -> lit (LiteralValue.Int64(v - n))
        | _ -> ScalarExpr.Binary(BinaryOp.Subtract, e, lit (LiteralValue.Int64 n))
