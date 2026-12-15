namespace Polars.FSharp.Tests

open Xunit
open Apache.Arrow
open Apache.Arrow.Types
open Kaminari.Samidare.IR

/// LogicalType equality and hashing compare the structure without building the Display texts, and agree with them.
module LogicalTypeEqualityTests =

    /// Types of every kind, each made anew (no instance shared between two calls), nested ones included.
    let private corpus () : LogicalType list =
        let field name (t: IArrowType) nullable = Field(name, t, nullable)
        let arrow: IArrowType list =
            [
                Int8Type.Default; Int16Type.Default; Int32Type.Default; Int64Type(); UInt8Type.Default; UInt32Type.Default
                UInt64Type.Default; HalfFloatType.Default; FloatType.Default; DoubleType(); BooleanType.Default
                StringType.Default; StringViewType.Default; LargeStringType.Default; BinaryType.Default; NullType.Default
                Date32Type.Default; Date64Type.Default
                TimestampType(TimeUnit.Microsecond, (null: string)); TimestampType(TimeUnit.Microsecond, "")
                TimestampType(TimeUnit.Microsecond, "UTC"); TimestampType(TimeUnit.Nanosecond, "UTC")
                TimestampType(TimeUnit.Millisecond, "Asia/Shanghai")
                Time32Type(TimeUnit.Millisecond); Time64Type(TimeUnit.Microsecond); Time64Type(TimeUnit.Nanosecond)
                DurationType.Microsecond; DurationType.Nanosecond
                Decimal128Type(38, 18); Decimal128Type(38, 0); Decimal128Type(10, 2); Decimal256Type(38, 18)
                FixedSizeBinaryType(16); FixedSizeBinaryType(8)
                ListType(Int64Type()); ListType(StringType.Default); ListType(ListType(Int64Type()))
                LargeListType(Int64Type()); FixedSizeListType(Int64Type(), 3); FixedSizeListType(Int64Type(), 4)
                StructType([ field "a" (Int64Type()) true; field "b" StringType.Default true ])
                // Nullability is not part of the type.
                StructType([ field "a" (Int64Type()) false; field "b" StringType.Default false ])
                StructType([ field "b" (Int64Type()) true; field "a" StringType.Default true ])
                StructType([ field "a" (ListType(Int64Type())) true ])
                MapType(StringType.Default, Int64Type()); MapType(StringType.Default, DoubleType())
                DictionaryType(Int32Type.Default, StringType.Default, false); DictionaryType(Int8Type.Default, StringType.Default, false)
            ]
        [
            yield LogicalType.Unknown
            yield! arrow |> List.map LogicalType.Arrow
            // A list of ListOf is the Arrow list of the same elements.
            yield LogicalType.ListOf(LogicalType.Arrow(Int64Type()))
            yield LogicalType.ListOf(LogicalType.ListOf(LogicalType.Arrow(Int64Type())))
            yield LogicalType.ListOf(LogicalType.Arrow(StringType.Default))
            yield LogicalType.ListOf(LogicalType.Enum [ "x"; "y" ])
            yield LogicalType.StructOf [ "a", LogicalType.Arrow(Int64Type()); "b", LogicalType.Enum [ "x" ] ]
            yield LogicalType.StructOf [ "a", LogicalType.Arrow(Int64Type()); "c", LogicalType.Enum [ "x" ] ]
            yield LogicalType.StructOf [ "a", LogicalType.ListOf(LogicalType.Arrow(Int64Type())) ]
            yield LogicalType.Enum [ "a"; "b" ]
            yield LogicalType.Enum [ "b"; "a" ]
            yield LogicalType.Enum [ "a, b" ]
            yield LogicalType.Enum []
        ]

    [<Fact>]
    let ``Types are equal exactly where their texts are, with equal hashes`` () =
        let left = corpus ()
        let right = corpus ()
        let mutable equalPairs = 0
        for a in left do
            for b in right do
                let byText = a.Display = b.Display
                Assert.True((a = b) = byText, $"{a.Display} vs {b.Display}: equal {a = b}, texts equal {byText}")
                if byText then
                    equalPairs <- equalPairs + 1
                    Assert.True(a.GetHashCode() = b.GetHashCode(), $"{a.Display}: hashes differ")
        // Every type equals its copy, and the pairs that differ in instance only (Arrow lists and ListOf, nullability,
        // a missing and an empty time zone) as well.
        Assert.True(equalPairs > left.Length, $"{equalPairs} equal pairs")

    [<Fact>]
    let ``Fields with the same text but other names stay apart`` () =
        // The text of an Arrow struct does not mark where a field name ends; the comparison does.
        let one = LogicalType.Arrow(StructType([ Field("a: Int64, b", Int64Type(), true) ]))
        let two = LogicalType.Arrow(StructType([ Field("a", Int64Type(), true); Field("b", Int64Type(), true) ]))
        Assert.Equal(one.Display, two.Display)
        Assert.NotEqual(one, two)
