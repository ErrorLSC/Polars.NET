namespace Kaminari.Samidare.IR

open Apache.Arrow.Types

/// Whole numbers a step apart as a table (SQL's range and generate_series over constants): the column `name` holds `first`, `first + step`, ...,
/// `count` of them in this order, as integers of `numberType`, all of which that type holds; the column `ordinality` their numbers from 1. A backend
/// makes the rows itself. (Rows of one series compare as one source by reference: a translation makes one for each series it reads.)
type internal SeriesSource(name: string, first: int64, step: int64, count: int64, numberType: LogicalType) =
    let ordinality = "ordinality"
    let last = if count = 0L then first else first + step * (count - 1L)
    let bounds column =
        if count = 0L then None
        elif column = name then Some(min first last, max first last)
        elif column = ordinality then Some(1L, count)
        else None

    do
        if step = 0L then invalidArg (nameof step) "A series takes a step other than 0."
        if count < 0L then invalidArg (nameof count) "A series has no fewer than 0 numbers."

    member _.First = first
    member _.Step = step
    member _.Count = count
    member _.Last = last
    member _.NumberType = numberType
    member _.Name = name
    member _.Ordinality = ordinality

    interface ILogicalTableSource with
        member _.Name = name
        member _.Schema =
            { Fields =
                [ { Name = name; DataType = numberType; Nullable = false }
                  { Name = ordinality; DataType = LogicalTypes.Int64; Nullable = false } ] }

    interface ISourceStatistics with
        member _.EstimatedRows = Some count

    interface IColumnStatisticsSource with
        member _.TryGetColumnRange column = bounds column |> Option.map (fun (least, greatest) -> LiteralValue.Int64 least, LiteralValue.Int64 greatest)
        member _.TryGetColumnStatistics column =
            bounds column
            |> Option.map (fun (least, greatest) ->
                { NullFraction = Some 0.0
                  DistinctCount = Some(float count)
                  Min = Some(LiteralValue.Int64 least)
                  Max = Some(LiteralValue.Int64 greatest)
                  FrequentValues = []
                  Histogram = None
                  Origin = StatisticsOrigin.Exact })

    interface ISourceOrdering with
        // (One order can be said: the numbers', which are what is asked for.)
        member _.RowOrder = [ { Column = name; Descending = step < 0L; NullsLast = ValueNone } ]

    /// The least and the greatest number an integer type holds, as far as 64 bits with a sign reach; None for another type.
    static member Bounds(t: LogicalType) : (int64 * int64) option =
        match t with
        | LogicalType.Arrow(:? Int8Type) -> Some(-128L, 127L)
        | LogicalType.Arrow(:? Int16Type) -> Some(-32768L, 32767L)
        | LogicalType.Arrow(:? Int32Type) -> Some(int64 System.Int32.MinValue, int64 System.Int32.MaxValue)
        | LogicalType.Arrow(:? Int64Type) -> Some(System.Int64.MinValue, System.Int64.MaxValue)
        | LogicalType.Arrow(:? UInt8Type) -> Some(0L, 255L)
        | LogicalType.Arrow(:? UInt16Type) -> Some(0L, 65535L)
        | LogicalType.Arrow(:? UInt32Type) -> Some(0L, int64 System.UInt32.MaxValue)
        | LogicalType.Arrow(:? UInt64Type) -> Some(0L, System.Int64.MaxValue)
        | _ -> None
