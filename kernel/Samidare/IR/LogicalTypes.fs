namespace Kaminari.Samidare.IR

open System
open Apache.Arrow.Types
open Kaminari.Sazanami.Arrow.TypeSystem
open Kaminari.Sazanami.Marshalling

/// Structural identity of Apache Arrow types. Arrow type objects use reference equality, so two
/// separately constructed Decimal128Type(38, 18) instances are not Equal; the IR compares by this key instead.
module internal ArrowTypeKey =

    let private unitKey (unit: TimeUnit) : string =
        match unit with
        | TimeUnit.Second -> "s"
        | TimeUnit.Millisecond -> "ms"
        | TimeUnit.Microsecond -> "us"
        | TimeUnit.Nanosecond -> "ns"
        | other -> string other

    let rec ofArrow (t: IArrowType) : string =
        match t with
        | :? TimestampType as ts ->
            if String.IsNullOrEmpty ts.Timezone then $"Timestamp({unitKey ts.Unit})"
            else $"Timestamp({unitKey ts.Unit}, {ts.Timezone})"
        | :? Time32Type as x -> $"Time32({unitKey x.Unit})"
        | :? Time64Type as x -> $"Time64({unitKey x.Unit})"
        | :? DurationType as d -> $"Duration({unitKey d.Unit})"
        | :? Decimal128Type as d -> $"Decimal128({d.Precision}, {d.Scale})"
        | :? Decimal256Type as d -> $"Decimal256({d.Precision}, {d.Scale})"
        | :? Decimal32Type as d -> $"Decimal32({d.Precision}, {d.Scale})"
        | :? Decimal64Type as d -> $"Decimal64({d.Precision}, {d.Scale})"
        | :? FixedSizeBinaryType as f -> $"FixedSizeBinary({f.ByteWidth})"
        | :? MapType as m -> $"Map<{ofArrow m.KeyField.DataType}, {ofArrow m.ValueField.DataType}>"
        | :? ListType as l -> $"List<{ofArrow l.ValueDataType}>"
        | :? LargeListType as l -> $"LargeList<{ofArrow l.ValueDataType}>"
        | :? FixedSizeListType as l -> $"FixedSizeList<{ofArrow l.ValueDataType}, {l.ListSize}>"
        | :? StructType as s ->
            let fields = s.Fields |> Seq.map (fun f -> $"{f.Name}: {ofArrow f.DataType}") |> String.concat ", "
            $"Struct<{fields}>"
        | :? DictionaryType as d -> $"Dictionary<{ofArrow d.IndexType}, {ofArrow d.ValueType}>"
        | other -> string other.TypeId

    let private zone (timezone: string) = if isNull timezone then "" else timezone

    /// Whether two types have the same key (`ofArrow`), compared without building it.
    let rec equal (a: IArrowType) (b: IArrowType) : bool =
        obj.ReferenceEquals(a, b)
        || a.TypeId = b.TypeId
           && match a, b with
              | (:? TimestampType as x), (:? TimestampType as y) -> x.Unit = y.Unit && String.Equals(zone x.Timezone, zone y.Timezone, StringComparison.Ordinal)
              | (:? Time32Type as x), (:? Time32Type as y) -> x.Unit = y.Unit
              | (:? Time64Type as x), (:? Time64Type as y) -> x.Unit = y.Unit
              | (:? DurationType as x), (:? DurationType as y) -> x.Unit = y.Unit
              | (:? Decimal32Type as x), (:? Decimal32Type as y) -> x.Precision = y.Precision && x.Scale = y.Scale
              | (:? Decimal64Type as x), (:? Decimal64Type as y) -> x.Precision = y.Precision && x.Scale = y.Scale
              | (:? Decimal128Type as x), (:? Decimal128Type as y) -> x.Precision = y.Precision && x.Scale = y.Scale
              | (:? Decimal256Type as x), (:? Decimal256Type as y) -> x.Precision = y.Precision && x.Scale = y.Scale
              | (:? FixedSizeBinaryType as x), (:? FixedSizeBinaryType as y) -> x.ByteWidth = y.ByteWidth
              | (:? MapType as x), (:? MapType as y) -> equal x.KeyField.DataType y.KeyField.DataType && equal x.ValueField.DataType y.ValueField.DataType
              | (:? ListType as x), (:? ListType as y) -> equal x.ValueDataType y.ValueDataType
              | (:? LargeListType as x), (:? LargeListType as y) -> equal x.ValueDataType y.ValueDataType
              | (:? FixedSizeListType as x), (:? FixedSizeListType as y) -> x.ListSize = y.ListSize && equal x.ValueDataType y.ValueDataType
              | (:? StructType as x), (:? StructType as y) ->
                  x.Fields.Count = y.Fields.Count
                  && Seq.forall2
                      (fun (f: Apache.Arrow.Field) (g: Apache.Arrow.Field) -> String.Equals(f.Name, g.Name, StringComparison.Ordinal) && equal f.DataType g.DataType)
                      x.Fields
                      y.Fields
              | (:? DictionaryType as x), (:? DictionaryType as y) -> equal x.IndexType y.IndexType && equal x.ValueType y.ValueType
              | _ -> true

    /// A hash agreeing with `equal`: a list's is its elements' over ArrowTypeId.List (LogicalType.ListOf hashes alike).
    let rec hash (t: IArrowType) : int =
        match t with
        | :? TimestampType as x -> HashCode.Combine(x.TypeId, x.Unit, String.GetHashCode(zone x.Timezone, StringComparison.Ordinal))
        | :? Time32Type as x -> HashCode.Combine(x.TypeId, x.Unit)
        | :? Time64Type as x -> HashCode.Combine(x.TypeId, x.Unit)
        | :? DurationType as x -> HashCode.Combine(x.TypeId, x.Unit)
        | :? Decimal128Type as x -> HashCode.Combine(x.TypeId, x.Precision, x.Scale)
        | :? Decimal256Type as x -> HashCode.Combine(x.TypeId, x.Precision, x.Scale)
        | :? FixedSizeBinaryType as x -> HashCode.Combine(x.TypeId, x.ByteWidth)
        | :? MapType as x -> HashCode.Combine(x.TypeId, hash x.KeyField.DataType, hash x.ValueField.DataType)
        | :? ListType as x -> HashCode.Combine(x.TypeId, hash x.ValueDataType)
        | :? LargeListType as x -> HashCode.Combine(x.TypeId, hash x.ValueDataType)
        | :? FixedSizeListType as x -> HashCode.Combine(x.TypeId, x.ListSize, hash x.ValueDataType)
        | :? StructType as x ->
            let mutable h = HashCode()
            h.Add x.TypeId
            for f in x.Fields do
                h.Add(String.GetHashCode(f.Name, StringComparison.Ordinal))
                h.Add(hash f.DataType)
            h.ToHashCode()
        | :? DictionaryType as x -> HashCode.Combine(x.TypeId, hash x.IndexType, hash x.ValueType)
        | other -> HashCode.Combine other.TypeId

/// Logical data type carried by the IR: an Apache Arrow type, a list whose element type is not
/// statically known, an enumeration over a fixed, ordered set of string categories, or an unknown type
/// left to the backend to infer.
/// Equality and hashing are structural (see ArrowTypeKey).
/// The structural keys of LogicalType values, computed once per value: equality and hashing read the key, and
/// cache keys compare the types of every column of every root table on each lookup.
module internal LogicalTypeDisplayCache =
    let table = System.Runtime.CompilerServices.ConditionalWeakTable<obj, string>()

[<CustomEquality; NoComparison; RequireQualifiedAccess; StructuredFormatDisplay("{Display}")>]
type LogicalType =
    | Unknown
    | Arrow of arrowType: IArrowType
    | ListOf of element: LogicalType
    /// A struct whose fields need IR types Arrow cannot carry (an Enum at some depth); other structs stay Arrow.
    | StructOf of fields: (string * LogicalType) list
    /// Values drawn from `categories`, ordered as listed (Arrow carries the categories only as field metadata,
    /// so they get their own case).
    | Enum of categories: string list

    /// The type as text (messages, plans); equality and hashing compare the structure it shows.
    member this.Display: string =
        LogicalTypeDisplayCache.table.GetValue(this, fun boxed -> (boxed :?> LogicalType).ComputeDisplay())

    member private this.ComputeDisplay() : string =
        match this with
        | Unknown -> "Unknown"
        | Arrow t -> ArrowTypeKey.ofArrow t
        | ListOf element -> $"List<{element.Display}>"
        | StructOf fields ->
            let shown = fields |> List.map (fun (n, t) -> $"{n.Length}:{n}: {t.Display}") |> String.concat ", "
            $"Struct<{shown}>"
        | Enum categories ->
            // Length-prefixed so that categories containing the separator stay distinguishable.
            let shown = categories |> List.map (fun c -> $"{c.Length}:{c}") |> String.concat ", "
            $"Enum<{shown}>"

    override this.ToString() = this.Display

    /// Equal exactly where the Display texts are, without building them. A list of `ListOf` equals the Arrow list of
    /// the same elements, as their texts do.
    static member private Same(a: LogicalType, b: LogicalType) : bool =
        obj.ReferenceEquals(a, b)
        || match a, b with
           | Unknown, Unknown -> true
           | Arrow x, Arrow y -> ArrowTypeKey.equal x y
           | ListOf x, ListOf y -> LogicalType.Same(x, y)
           | ListOf x, Arrow(:? ListType as list)
           | Arrow(:? ListType as list), ListOf x -> LogicalType.Same(x, Arrow list.ValueDataType)
           | StructOf xs, StructOf ys ->
               List.length xs = List.length ys
               && List.forall2 (fun (n, t) (m, u) -> String.Equals(n, m, StringComparison.Ordinal) && LogicalType.Same(t, u)) xs ys
           | Enum xs, Enum ys -> List.length xs = List.length ys && List.forall2 (fun (x: string) y -> String.Equals(x, y, StringComparison.Ordinal)) xs ys
           | _ -> false

    override this.Equals(other: obj) =
        match other with
        | :? LogicalType as o -> LogicalType.Same(this, o)
        | _ -> false

    override this.GetHashCode() =
        match this with
        | Unknown -> 0x1F3D5B79
        | Arrow t -> ArrowTypeKey.hash t
        | ListOf element -> HashCode.Combine(ArrowTypeId.List, element.GetHashCode())
        | StructOf fields ->
            let mutable h = HashCode()
            h.Add 0x2B
            for (name, t) in fields do
                h.Add(String.GetHashCode(name, StringComparison.Ordinal))
                h.Add(t.GetHashCode())
            h.ToHashCode()
        | Enum categories ->
            let mutable h = HashCode()
            h.Add 0x3C
            for c in categories do
                h.Add(String.GetHashCode(c, StringComparison.Ordinal))
            h.ToHashCode()

/// Canonical LogicalType values and CLR type mapping for the IR.
[<RequireQualifiedAccess>]
module LogicalTypes =

    let Null = LogicalType.Arrow NullType.Default
    let Boolean = LogicalType.Arrow BooleanType.Default
    let Int8 = LogicalType.Arrow Int8Type.Default
    let Int16 = LogicalType.Arrow Int16Type.Default
    let Int32 = LogicalType.Arrow Int32Type.Default
    let Int64 = LogicalType.Arrow Int64Type.Default
    let UInt8 = LogicalType.Arrow UInt8Type.Default
    let UInt16 = LogicalType.Arrow UInt16Type.Default
    let UInt32 = LogicalType.Arrow UInt32Type.Default
    let UInt64 = LogicalType.Arrow UInt64Type.Default
    let Float16 = LogicalType.Arrow HalfFloatType.Default
    let Float32 = LogicalType.Arrow FloatType.Default
    let Float64 = LogicalType.Arrow DoubleType.Default
    /// Fixed-point decimal with the given precision and scale.
    let decimalOf (precision: int) (scale: int) = LogicalType.Arrow(Decimal128Type(precision, scale))
    /// Matches DataFrameBuilder / ArrowTypeResolver for System.Decimal.
    let Decimal = decimalOf 38 18
    let String = LogicalType.Arrow StringViewType.Default
    let Binary = LogicalType.Arrow BinaryViewType.Default
    /// A UUID as formats store it: 16 bytes, big end first (Arrow's uuid, Parquet's, Iceberg's), whose order is that of its text and of .NET's Guids. (A Guid of rows
    /// in memory is `Binary`, the bytes .NET keeps.)
    let Uuid = LogicalType.Arrow(FixedSizeBinaryType 16)
    let Date = LogicalType.Arrow Date32Type.Default
    /// Naive (time-zone-less) microsecond timestamp: System.DateTime.
    let Datetime = LogicalType.Arrow(TimestampType(TimeUnit.Microsecond, (null: string)))
    /// UTC microsecond timestamp: System.DateTimeOffset values are normalized to UTC.
    let DatetimeUtc = LogicalType.Arrow(TimestampType(TimeUnit.Microsecond, "UTC"))
    let Time = LogicalType.Arrow(Time64Type(TimeUnit.Nanosecond))
    let Duration = LogicalType.Arrow DurationType.Microsecond
    /// List whose element type is not statically known.
    let ListOfUnknown = LogicalType.ListOf LogicalType.Unknown

    /// The type of a list's items, of whatever layout; None for another type.
    let tryItem (t: LogicalType) : LogicalType option =
        match t with
        | LogicalType.ListOf item -> Some item
        | LogicalType.Arrow(:? ListType as list) -> Some(LogicalType.Arrow list.ValueDataType)
        | LogicalType.Arrow(:? LargeListType as list) -> Some(LogicalType.Arrow list.ValueDataType)
        | LogicalType.Arrow(:? FixedSizeListType as list) -> Some(LogicalType.Arrow list.ValueDataType)
        | _ -> None

    /// The Arrow type of the values of a type, a list's and a struct's built of their parts'; None where a part has none (an Enum, an unknown type).
    let rec tryArrow (t: LogicalType) : IArrowType option =
        match t with
        | LogicalType.Arrow known -> Some known
        | LogicalType.ListOf element -> tryArrow element |> Option.map (fun item -> ListType(Apache.Arrow.Field("item", item, true)) :> IArrowType)
        | LogicalType.StructOf fields ->
            let parts = fields |> List.map (fun (name, part) -> tryArrow part |> Option.map (fun known -> Apache.Arrow.Field(name, known, true)))
            if parts |> List.forall Option.isSome then Some(StructType(parts |> List.map Option.get |> Array.ofList) :> IArrowType) else None
        | _ -> None

    /// The Enum type a .NET enum is stored as (categories are its member names in underlying-value order),
    /// or None for a non-enum type or a [Flags] enum, which is stored as its underlying integer.
    let tryEnumOf (t: Type) : LogicalType option =
        if not (isNull t) && t.IsEnum && EnumCategories.UsesEnumDataType t then
            Some(LogicalType.Enum(List.ofArray (EnumCategories.GetCategories t)))
        else
            None

    /// Maps a CLR type to its IR logical type, using the same Arrow mapping as DataFrame ingestion.
    /// Returns None for types without a logical counterpart: types (or nested element / member types) without an
    /// Arrow representation, such as object, enums or member-less classes. Dictionaries are maps.
    let tryOfClrType (t: Type) : LogicalType option =
        if isNull t then
            None
        else
            match ArrowTypeResolver.TryGetArrowTypeFromNetType t with
            | null -> None
            | arrowType -> Some(LogicalType.Arrow arrowType)

    /// `tryOfClrType`, and for a type Arrow cannot carry for an enum it holds, its IR type: the Enum of an enum, a StructOf of an
    /// object with one (its readable members, as ingestion lays them out). For a null of such a type that must have its type
    /// (a missing entity of a row, `new Row(x, null)`).
    let rec tryOfClrTypeWithEnums (t: Type) : LogicalType option =
        match tryOfClrType t with
        | Some known -> Some known
        | None when isNull t -> None
        | None ->
            let core = ClrTypeHelper.UnwrapCoreType t
            if core.IsEnum then
                tryEnumOf core |> Option.orElseWith (fun () -> tryOfClrType (Enum.GetUnderlyingType core))
            elif ClrTypeHelper.IsScalarType core || core = typeof<obj> || typeof<System.Collections.IEnumerable>.IsAssignableFrom core then
                None
            else
                let members = ArrowTypeResolver.GetReadableMembers core
                let fields = [ for m in members -> m.Name, tryOfClrTypeWithEnums (ArrowTypeResolver.GetMemberType m) ]
                if members.Length > 0 && fields |> List.forall (snd >> Option.isSome) then
                    Some(LogicalType.StructOf [ for name, field in fields -> name, field.Value ])
                else
                    None

