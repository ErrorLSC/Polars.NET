namespace Kaminari.Samidare.Sql

open Apache.Arrow.Types
open Kaminari.Samidare.IR

/// What SQL sees of an IR type: its family, and a decimal's precision and scale.
[<RequireQualifiedAccess>]
type internal SqlTypeClass =
    | Null
    | Boolean
    /// A signed or unsigned integer of this many bits.
    | Integer of bits: int * signed: bool
    | Decimal of precision: int * scale: int
    | Floating of bits: int
    | String
    | Date
    /// A time of day.
    | Time
    | Timestamp
    /// An instant: a timestamp with a time zone (TIMESTAMPTZ).
    | Instant
    /// A length of time (what lies between two timestamps, `INTERVAL '2 hours'`): no calendar's months.
    | Interval
    | Uuid
    /// Bytes, any number of them.
    | Blob
    /// A map of these key and value types.
    | Map of key: LogicalType * value: LogicalType
    /// A list of items of this type, of any number of them or of a fixed one (SqlTypes.fixedSize).
    | List of item: LogicalType
    /// A struct of these fields, in order.
    | Struct of fields: (string * LogicalType) list
    | Other

/// SQL's type rules over IR types (sql-frontend design, Q4): numeric promotion, decimal results as Spark computes them,
/// and the types CAST names.
module internal SqlTypes =

    /// The widest decimal.
    let maxPrecision = 38

    let rec classify (t: LogicalType) : SqlTypeClass =
        match t with
        | LogicalType.Arrow arrow ->
            match arrow with
            | :? NullType -> SqlTypeClass.Null
            | :? BooleanType -> SqlTypeClass.Boolean
            | :? Int8Type -> SqlTypeClass.Integer(8, true)
            | :? Int16Type -> SqlTypeClass.Integer(16, true)
            | :? Int32Type -> SqlTypeClass.Integer(32, true)
            | :? Int64Type -> SqlTypeClass.Integer(64, true)
            | :? UInt8Type -> SqlTypeClass.Integer(8, false)
            | :? UInt16Type -> SqlTypeClass.Integer(16, false)
            | :? UInt32Type -> SqlTypeClass.Integer(32, false)
            | :? UInt64Type -> SqlTypeClass.Integer(64, false)
            | :? Decimal128Type as d -> SqlTypeClass.Decimal(d.Precision, d.Scale)
            | :? Decimal256Type as d -> SqlTypeClass.Decimal(d.Precision, d.Scale)
            | :? HalfFloatType -> SqlTypeClass.Floating 16
            | :? FloatType -> SqlTypeClass.Floating 32
            | :? DoubleType -> SqlTypeClass.Floating 64
            | :? StringType
            | :? StringViewType
            | :? LargeStringType -> SqlTypeClass.String
            | :? Date32Type
            | :? Date64Type -> SqlTypeClass.Date
            | :? Time32Type
            | :? Time64Type -> SqlTypeClass.Time
            | :? TimestampType as t -> if System.String.IsNullOrEmpty t.Timezone then SqlTypeClass.Timestamp else SqlTypeClass.Instant
            | :? DurationType -> SqlTypeClass.Interval
            | :? FixedSizeBinaryType as t when Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.IsUuid t -> SqlTypeClass.Uuid
            | :? BinaryType
            | :? BinaryViewType
            | :? LargeBinaryType -> SqlTypeClass.Blob
            | :? MapType as m -> SqlTypeClass.Map(LogicalType.Arrow m.KeyField.DataType, LogicalType.Arrow m.ValueField.DataType)
            | :? ListType as l -> SqlTypeClass.List(LogicalType.Arrow l.ValueDataType)
            | :? LargeListType as l -> SqlTypeClass.List(LogicalType.Arrow l.ValueDataType)
            | :? FixedSizeListType as l -> SqlTypeClass.List(LogicalType.Arrow l.ValueDataType)
            | :? StructType as s -> SqlTypeClass.Struct [ for f in s.Fields -> f.Name, LogicalType.Arrow f.DataType ]
            // (Values written once each, as the names of an enum are: they are values all the same.)
            | :? DictionaryType as d -> classify (LogicalType.Arrow d.ValueType)
            | _ -> SqlTypeClass.Other
        | LogicalType.ListOf item -> SqlTypeClass.List item
        | LogicalType.StructOf fields -> SqlTypeClass.Struct fields
        | _ -> SqlTypeClass.Other

    /// The type of texts known to be JSON, told by being this object: a text type like every other to whoever reads, compares or stores values.
    let private jsonText = StringViewType()

    /// A text that is JSON: VARCHAR to all but typeof, casts and the functions of JSON, which ask `isJson`.
    let Json = LogicalType.Arrow jsonText

    let isJson (t: LogicalType) =
        match t with
        | LogicalType.Arrow arrow -> obj.ReferenceEquals(arrow, jsonText)
        | _ -> false

    let isNumeric (t: LogicalType) =
        match classify t with
        | SqlTypeClass.Integer _
        | SqlTypeClass.Decimal _
        | SqlTypeClass.Floating _ -> true
        | _ -> false

    let isInteger (t: LogicalType) =
        match classify t with
        | SqlTypeClass.Integer _ -> true
        | _ -> false

    let isNull (t: LogicalType) = classify t = SqlTypeClass.Null

    /// How many items each list of a type has, where the type says so (`FLOAT[3]`).
    let fixedSize (t: LogicalType) : int option =
        match t with
        | LogicalType.Arrow(:? FixedSizeListType as l) -> Some l.ListSize
        | _ -> None

    /// The type of lists of so many items each; of any number where the items have no Arrow type (an Enum).
    let listOfSize (item: LogicalType) (size: int) : LogicalType =
        match LogicalTypes.tryArrow item with
        | Some t -> LogicalType.Arrow(FixedSizeListType(Apache.Arrow.Field("item", t, true), size))
        | None -> LogicalType.ListOf item

    /// The struct type of these fields (Arrow's, unless a field has no Arrow type: an Enum).
    let structOf (fields: (string * LogicalType) list) : LogicalType =
        let t = LogicalType.StructOf fields
        LogicalTypes.tryArrow t |> Option.map LogicalType.Arrow |> Option.defaultValue t

    /// The SQL name of a type, for messages.
    let rec display (t: LogicalType) =
        match classify t with
        | SqlTypeClass.Null -> "NULL"
        | SqlTypeClass.Boolean -> "BOOLEAN"
        | SqlTypeClass.Integer(8, true) -> "TINYINT"
        | SqlTypeClass.Integer(16, true) -> "SMALLINT"
        | SqlTypeClass.Integer(32, true) -> "INTEGER"
        | SqlTypeClass.Integer(64, true) -> "BIGINT"
        | SqlTypeClass.Integer(8, false) -> "UTINYINT"
        | SqlTypeClass.Integer(16, false) -> "USMALLINT"
        | SqlTypeClass.Integer(32, false) -> "UINTEGER"
        | SqlTypeClass.Integer _ -> "UBIGINT"
        | SqlTypeClass.Decimal(p, s) -> $"DECIMAL({p}, {s})"
        | SqlTypeClass.Floating 32 -> "REAL"
        | SqlTypeClass.Floating 16 -> "HALF"
        | SqlTypeClass.Floating _ -> "DOUBLE"
        | SqlTypeClass.String -> if isJson t then "JSON" else "VARCHAR"
        | SqlTypeClass.Date -> "DATE"
        | SqlTypeClass.Time -> "TIME"
        | SqlTypeClass.Timestamp -> "TIMESTAMP"
        | SqlTypeClass.Instant -> "TIMESTAMPTZ"
        | SqlTypeClass.Interval -> "INTERVAL"
        | SqlTypeClass.Uuid -> "UUID"
        | SqlTypeClass.Blob -> "BLOB"
        | SqlTypeClass.Map(key, value) -> $"MAP({display key}, {display value})"
        | SqlTypeClass.List item ->
            match fixedSize t with
            | Some size -> $"{display item}[{size}]"
            | None -> $"{display item}[]"
        | SqlTypeClass.Struct fields ->
            let shown = fields |> List.map (fun (name, field) -> $"{name} {display field}") |> String.concat ", "
            $"STRUCT({shown})"
        | SqlTypeClass.Other -> t.Display

    /// The name typeof() gives a type, as DuckDB writes it.
    let rec nameOf (t: LogicalType) : string =
        match classify t with
        | SqlTypeClass.Null -> "\"NULL\""
        | SqlTypeClass.Floating 32 -> "FLOAT"
        | SqlTypeClass.Decimal(p, s) -> $"DECIMAL({p},{s})"
        | SqlTypeClass.Instant -> "TIMESTAMP WITH TIME ZONE"
        | SqlTypeClass.Map(key, value) -> $"MAP({nameOf key}, {nameOf value})"
        | SqlTypeClass.List item -> $"{nameOf item}[{fixedSize t |> Option.map string |> Option.defaultValue System.String.Empty}]"
        | SqlTypeClass.Struct fields ->
            let shown = fields |> List.map (fun (name, field) -> $"{name} {nameOf field}") |> String.concat ", "
            $"STRUCT({shown})"
        | _ -> display t

    /// The map type of these key and value types (keys never null).
    let mapOf (key: LogicalType) (value: LogicalType) : LogicalType option =
        match LogicalTypes.tryArrow key, LogicalTypes.tryArrow value with
        | Some k, Some v -> Some(LogicalType.Arrow(MapType(Apache.Arrow.Field("key", k, false), Apache.Arrow.Field("value", v, true))))
        | _ -> None

    /// The decimal holding every value of an integer type.
    let integerDecimal (bits: int) (signed: bool) =
        match bits, signed with
        | 8, _ -> 3, 0
        | 16, _ -> 5, 0
        | 32, _ -> 10, 0
        | 64, true -> 19, 0
        | _ -> 20, 0

    let private integerOf (bits: int) =
        match bits with
        | 8 -> LogicalTypes.Int8
        | 16 -> LogicalTypes.Int16
        | 32 -> LogicalTypes.Int32
        | _ -> LogicalTypes.Int64

    /// A decimal of more than 38 digits made to fit, as Spark does: the integral digits kept, the scale cut to what
    /// is left but never below min(scale, 6).
    let fitDecimal (precision: int) (scale: int) =
        if precision <= maxPrecision then precision, scale
        else
            let integral = precision - scale
            let minimumScale = min scale 6
            maxPrecision, max (maxPrecision - integral) minimumScale

    let decimal (precision: int, scale: int) = LogicalTypes.decimalOf precision scale

    /// A numeric type as a decimal (integers exactly; a decimal as itself).
    let asDecimal (t: LogicalType) =
        match classify t with
        | SqlTypeClass.Decimal(p, s) -> Some(p, s)
        | SqlTypeClass.Integer(bits, signed) -> Some(integerDecimal bits signed)
        | _ -> None

    let private unsignedOf (bits: int) =
        match bits with
        | 8 -> LogicalTypes.UInt8
        | 16 -> LogicalTypes.UInt16
        | 32 -> LogicalTypes.UInt32
        | _ -> LogicalTypes.UInt64

    /// The type two numeric values meet in, which holds every value of both: the wider integer; a decimal; a floating value as soon as one
    /// is floating. None when one is not numeric.
    let commonNumeric (a: LogicalType) (b: LogicalType) : LogicalType option =
        match classify a, classify b with
        | SqlTypeClass.Floating x, SqlTypeClass.Floating y -> Some(if max x y <= 32 then LogicalTypes.Float32 else LogicalTypes.Float64)
        | SqlTypeClass.Floating _, (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _)
        | (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _), SqlTypeClass.Floating _ -> Some LogicalTypes.Float64
        | SqlTypeClass.Integer(x, true), SqlTypeClass.Integer(y, true) -> Some(integerOf (max x y))
        | SqlTypeClass.Integer(x, false), SqlTypeClass.Integer(y, false) -> Some(unsignedOf (max x y))
        // An unsigned integer beside a signed one takes a signed type twice as wide; of 64 bits, a decimal.
        | SqlTypeClass.Integer(unsigned, false), SqlTypeClass.Integer(signed, true)
        | SqlTypeClass.Integer(signed, true), SqlTypeClass.Integer(unsigned, false) when unsigned < 64 -> Some(integerOf (max signed (2 * unsigned)))
        | (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _), (SqlTypeClass.Integer _ | SqlTypeClass.Decimal _) ->
            let p1, s1 = (asDecimal a).Value
            let p2, s2 = (asDecimal b).Value
            let scale = max s1 s2
            Some(decimal (fitDecimal (max (p1 - s1) (p2 - s2) + scale) scale))
        | _ -> None

    /// The type of arithmetic of two numbers before a decimal's own rules: the one they meet in, but with unsigned integers a signed one with
    /// room for a difference below zero and a product of small ones (a decimal for those of 64 bits).
    let arithmeticType (a: LogicalType) (b: LogicalType) : LogicalType option =
        match classify a, classify b with
        | SqlTypeClass.Integer(64, false), SqlTypeClass.Integer _
        | SqlTypeClass.Integer _, SqlTypeClass.Integer(64, false) -> Some(decimal (integerDecimal 64 false))
        | SqlTypeClass.Integer(x, false), SqlTypeClass.Integer(y, _)
        | SqlTypeClass.Integer(x, _), SqlTypeClass.Integer(y, false) -> Some(if max x y = 8 then LogicalTypes.Int32 else LogicalTypes.Int64)
        | _ -> commonNumeric a b

    /// Whether a type is an integer without a sign.
    let isUnsigned (t: LogicalType) =
        match classify t with
        | SqlTypeClass.Integer(_, false) -> true
        | _ -> false

    /// The names of the types a cast takes, for messages.
    let names = "BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, the same without a sign (UTINYINT, USMALLINT, UINTEGER, UBIGINT), DECIMAL(p, s), REAL, DOUBLE, VARCHAR, JSON, DATE, TIME, TIMESTAMP, TIMESTAMPTZ, UUID, BLOB, MAP(key, value), STRUCT(name type, ...)"

    /// Whether a type is a struct or holds one, whose values have an order to sort by and none that `<` tells.
    let rec holdsStruct (t: LogicalType) : bool =
        match classify t with
        | SqlTypeClass.Struct _ -> true
        | SqlTypeClass.List item -> holdsStruct item
        | SqlTypeClass.Map(key, value) -> holdsStruct key || holdsStruct value
        | _ -> false

    /// Whether two types are lists of the same items, of any number or of the same fixed one, however an engine lays a list out (offsets of 32 or 64 bits),
    /// or structs of the same fields under the same names.
    let rec sameNested (a: LogicalType) (b: LogicalType) : bool =
        match classify a, classify b with
        | SqlTypeClass.List x, SqlTypeClass.List y -> fixedSize a = fixedSize b && (x = y || sameNested x y)
        | SqlTypeClass.Struct xs, SqlTypeClass.Struct ys -> xs.Length = ys.Length && List.forall2 (fun (n, x) (m, y) -> n = m && (x = y || sameNested x y)) xs ys
        | _ -> false

    /// Whether two names are one to SQL, which ignores the case of a name that is not quoted.
    let private sameName (a: string) (b: string) = System.String.Equals(a, b, System.StringComparison.OrdinalIgnoreCase)

    /// What to do about two types that do not meet, where both are structs (or lists of them); None for other types.
    let rec nestedAdvice (a: LogicalType) (b: LogicalType) : string option =
        match classify a, classify b with
        | SqlTypeClass.List x, SqlTypeClass.List y -> nestedAdvice x y
        | SqlTypeClass.Struct xs, SqlTypeClass.Struct ys ->
            let sameNames = xs.Length = ys.Length && List.forall2 (fun (n, _) (m, _) -> sameName n m) xs ys
            if sameNames then List.map2 (fun (_, x) (_, y) -> nestedAdvice x y) xs ys |> List.tryPick id
            else Some $"Structs meet only where they have the same fields in the same order. CAST(... AS {display a}) pairs the fields by name: one the struct lacks is NULL, one the type lacks is dropped."
        | _ -> None

    /// Of two types of times, both of day, without a zone or of instants, the one of the finer unit, which holds the values of both.
    let private finerTime (a: LogicalType) (b: LogicalType) : LogicalType =
        let perSecond (t: LogicalType) =
            match t with
            | LogicalType.Arrow(:? TimeType as time) -> Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.UnitsPerSecond time.Unit
            | LogicalType.Arrow(:? TimestampType as time) -> Kaminari.Sazanami.Arrow.TypeSystem.ArrowTypes.UnitsPerSecond time.Unit
            | _ -> 0L
        if perSecond b > perSecond a then b else a

    /// The type of the same instants in UTC.
    let inUtc (t: LogicalType) : LogicalType =
        match t with
        | LogicalType.Arrow(:? TimestampType as time) when time.Timezone <> "UTC" -> LogicalType.Arrow(TimestampType(time.Unit, "UTC"))
        | _ -> t

    /// The type two values compare, combine (CASE, COALESCE, UNION) or are tested for equality in: equal families,
    /// numeric promotion, a string meeting a date, a time, a timestamp or a UUID as that (its text read as one), NULL meeting anything.
    let rec common (a: LogicalType) (b: LogicalType) : LogicalType option =
        match classify a, classify b with
        | SqlTypeClass.Null, _ -> Some b
        | _, SqlTypeClass.Null -> Some a
        | SqlTypeClass.Boolean, SqlTypeClass.Boolean -> Some a
        | SqlTypeClass.String, SqlTypeClass.String -> Some(if isJson a || isJson b then Json else LogicalTypes.String)
        | SqlTypeClass.Date, SqlTypeClass.Date -> Some a
        | SqlTypeClass.Time, SqlTypeClass.Time -> Some(finerTime a b)
        | SqlTypeClass.Timestamp, SqlTypeClass.Timestamp -> Some(finerTime a b)
        // Instants of two zones are compared as they are, and given in UTC. (Times without a zone are read in the queries' own where they meet one.)
        | SqlTypeClass.Instant, SqlTypeClass.Instant -> Some(if a = b then a else finerTime (inUtc a) (inUtc b))
        | SqlTypeClass.Instant, (SqlTypeClass.Timestamp | SqlTypeClass.Date | SqlTypeClass.String) -> Some(finerTime (inUtc a) LogicalTypes.DatetimeUtc)
        | (SqlTypeClass.Timestamp | SqlTypeClass.Date | SqlTypeClass.String), SqlTypeClass.Instant -> Some(finerTime (inUtc b) LogicalTypes.DatetimeUtc)
        | SqlTypeClass.Interval, SqlTypeClass.Interval
        | SqlTypeClass.Blob, SqlTypeClass.Blob -> Some a
        | SqlTypeClass.Date, SqlTypeClass.Timestamp
        | SqlTypeClass.Timestamp, SqlTypeClass.Date -> Some LogicalTypes.Datetime
        | SqlTypeClass.String, SqlTypeClass.Date -> Some b
        | SqlTypeClass.Date, SqlTypeClass.String -> Some a
        | SqlTypeClass.String, SqlTypeClass.Timestamp -> Some(finerTime b LogicalTypes.Datetime)
        | SqlTypeClass.Timestamp, SqlTypeClass.String -> Some(finerTime a LogicalTypes.Datetime)
        // (Of the type TIME names, whatever the column's unit: the text may be finer.)
        | SqlTypeClass.String, SqlTypeClass.Time
        | SqlTypeClass.Time, SqlTypeClass.String -> Some LogicalTypes.Time
        | SqlTypeClass.Uuid, (SqlTypeClass.Uuid | SqlTypeClass.String)
        | SqlTypeClass.String, SqlTypeClass.Uuid -> Some LogicalTypes.Uuid
        // Maps meet only maps of the same types (compared entry by entry, in entry order).
        | SqlTypeClass.Map _, SqlTypeClass.Map _ -> if display a = display b then Some a else None
        // Lists meet where their items do: of one fixed size they keep it, else they are lists of any number of items.
        | SqlTypeClass.List _, SqlTypeClass.List _ when sameNested a b -> Some a
        | SqlTypeClass.List x, SqlTypeClass.List y ->
            common x y
            |> Option.map (fun item ->
                match fixedSize a with
                | Some size when fixedSize b = Some size -> listOfSize item size
                | _ -> LogicalType.ListOf item)
        // Structs meet where they have the same fields in the same order, each pair of fields meeting: never by name, where a name mistyped
        // would give other rows.
        | SqlTypeClass.Struct _, SqlTypeClass.Struct _ when sameNested a b -> Some a
        | SqlTypeClass.Struct xs, SqlTypeClass.Struct ys when xs.Length = ys.Length && List.forall2 (fun (n, _) (m, _) -> sameName n m) xs ys ->
            let met = List.map2 (fun (name, x) (_, y) -> common x y |> Option.map (fun t -> name, t)) xs ys
            if met |> List.forall Option.isSome then Some(structOf (met |> List.map Option.get)) else None
        | _ -> commonNumeric a b

    /// The result of `a op b` over two decimals (integers taken as decimals), as Spark types it.
    let decimalResult (op: SqlBinaryOp) (p1: int, s1: int) (p2: int, s2: int) : int * int =
        match op with
        | SqlBinaryOp.Add
        | SqlBinaryOp.Subtract ->
            let scale = max s1 s2
            fitDecimal (max (p1 - s1) (p2 - s2) + scale + 1) scale
        | SqlBinaryOp.Multiply -> fitDecimal (p1 + p2 + 1) (s1 + s2)
        | SqlBinaryOp.Divide ->
            let scale = max 6 (s1 + p2 + 1)
            fitDecimal (p1 - s1 + s2 + scale) scale
        | SqlBinaryOp.Modulo ->
            let scale = max s1 s2
            fitDecimal (min (p1 - s1) (p2 - s2) + scale) scale
        | _ -> invalidOp $"No decimal rule for {op}"

    /// The type `CAST(x AS name(parameters))` names, or None for a name SQL does not know.
    let rec ofTypeName (t: SqlTypeName) : LogicalType option =
        match t.Name, t.Parameters with
        | "MAP", [] ->
            match t.Arguments |> List.map ofTypeName with
            | [ Some key; Some value ] -> mapOf key value
            | _ -> None
        | "ARRAY", ([] | [ _ ]) ->
            match t.Arguments |> List.map ofTypeName, t.Parameters with
            | [ Some item ], [] -> Some(LogicalType.ListOf item)
            | [ Some item ], [ size ] when size > 0 -> Some(listOfSize item size)
            | _ -> None
        | "STRUCT", [] when not t.Fields.IsEmpty ->
            let types = t.Arguments |> List.map ofTypeName
            if types |> List.forall Option.isSome then Some(structOf (List.map2 (fun (f: SqlIdentifier) (field: LogicalType option) -> f.Text, field.Value) t.Fields types)) else None
        | ("BOOLEAN" | "BOOL"), [] -> Some LogicalTypes.Boolean
        | "TINYINT", [] -> Some LogicalTypes.Int8
        | ("SMALLINT" | "INT2"), [] -> Some LogicalTypes.Int16
        | ("INTEGER" | "INT" | "INT4"), [] -> Some LogicalTypes.Int32
        | ("BIGINT" | "INT8"), [] -> Some LogicalTypes.Int64
        // DuckDB's names (its UINT8 is of 8 bits, as Arrow's, though its INT8 is a BIGINT, as PostgreSQL's).
        | ("UTINYINT" | "UINT8"), [] -> Some LogicalTypes.UInt8
        | ("USMALLINT" | "UINT16"), [] -> Some LogicalTypes.UInt16
        | ("UINTEGER" | "UINT32"), [] -> Some LogicalTypes.UInt32
        | ("UBIGINT" | "UINT64"), [] -> Some LogicalTypes.UInt64
        | ("DECIMAL" | "NUMERIC" | "DEC"), [] -> Some(decimal (18, 3))
        | ("DECIMAL" | "NUMERIC" | "DEC"), [ p ] when p >= 1 && p <= maxPrecision -> Some(decimal (p, 0))
        | ("DECIMAL" | "NUMERIC" | "DEC"), [ p; s ] when p >= 1 && p <= maxPrecision && s >= 0 && s <= p -> Some(decimal (p, s))
        // FLOAT is of 32 bits, as DuckDB's and Spark's (PostgreSQL's and SQL Server's is a DOUBLE); FLOAT(n) has n bits of precision at least, as theirs.
        | ("REAL" | "FLOAT" | "FLOAT4"), [] -> Some LogicalTypes.Float32
        | "FLOAT", [ bits ] when bits >= 1 && bits <= 24 -> Some LogicalTypes.Float32
        | "FLOAT", [ bits ] when bits >= 25 && bits <= 53 -> Some LogicalTypes.Float64
        | ("DOUBLE" | "DOUBLE PRECISION" | "FLOAT8"), [] -> Some LogicalTypes.Float64
        | ("VARCHAR" | "CHAR" | "CHARACTER" | "CHARACTER VARYING" | "TEXT" | "STRING"), ([] | [ _ ]) -> Some LogicalTypes.String
        | "JSON", [] -> Some Json
        | "DATE", [] -> Some LogicalTypes.Date
        | ("TIME" | "TIME WITHOUT TIME ZONE"), [] -> Some LogicalTypes.Time
        | ("UUID" | "GUID"), [] -> Some LogicalTypes.Uuid
        | ("BLOB" | "BYTEA" | "VARBINARY" | "BINARY"), [] -> Some LogicalTypes.Binary
        | ("TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE"), [] -> Some LogicalTypes.DatetimeUtc
        | ("TIMESTAMP" | "TIMESTAMP WITHOUT TIME ZONE"), [] -> Some LogicalTypes.Datetime
        | _ -> None

    /// The name in a type as written that SQL does not know: the type's own, or that of an item, a field, a key or a value in it.
    let rec unknownName (t: SqlTypeName) : SqlTypeName =
        t.Arguments |> List.tryFind (fun part -> (ofTypeName part).IsNone) |> Option.map unknownName |> Option.defaultValue t
