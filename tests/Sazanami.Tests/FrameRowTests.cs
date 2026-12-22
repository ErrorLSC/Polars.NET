using System.Numerics;
using System.Text.Json.Serialization;
using Apache.Arrow;
using Kaminari.Sazanami;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Generated;
using Kaminari.Sazanami.Geo;
using Kaminari.Sazanami.Variants;

namespace Sazanami.Tests;

/// <summary>Types marked [FrameRow], by their generated code and by reflection: the same columns, data and errors.</summary>
public sealed class FrameRowTests
{
    [Fact]
    public void Scalars() => WritesTheSame(
        [
            new FrameScalars(-1, -2, -3, -4, 5, 6, 7, 8, (Half)0.5, 1.5f, 2.5, 12.345m, true, 'é', "text", [1, 2], Guid.Parse("00112233-4455-6677-8899-aabbccddeeff"),
                new DateTime(1959, 1, 2, 3, 4, 5).AddTicks(7), new DateTimeOffset(2020, 1, 2, 3, 4, 5, TimeSpan.FromHours(2)), TimeSpan.FromMilliseconds(-1.5),
                new TimeOnly(1, 2, 3), new DateOnly(1950, 2, 28), Int128.MinValue / 3, UInt128.MaxValue, BigInteger.MinusOne, Color.Green, Perm.Read | Perm.Write),
            new FrameScalars(0, 0, 0, 0, 0, 0, 0, 0, Half.NaN, float.NaN, double.NegativeInfinity, 0, false, 'x', null!, null!, Guid.Empty,
                default, default, default, default, default, 0, 0, 0, Color.Red, Perm.None),
        ]);

    [Fact]
    public void Nullables() => WritesTheSame(
        [
            new FrameNullables(1, 2.5m, true, 'c', Guid.Empty, DateTime.UnixEpoch, Color.Blue, Perm.Read, new FramePoint { X = 1, Y = 2 }, UInt128.One, Point(1, 2)),
            new FrameNullables(null, null, null, null, null, null, null, null, null, null, null),
        ]);

    [Fact]
    public void ListsMapsAndRecords() => WritesTheSame(
        [
            new FrameNested([1, 2], ["a", null], [[1], [], [2, 3]], [3, 4], new() { ["k"] = [new("in", 1)] }, new Dictionary<int, FrameChild?> { [1] = null, [2] = new("c", 2) },
                new("one", 1), new("two", null), [new("x", 1), null!], new() { X = 3, Y = 4 }, [Color.Red, null], [new(1, "v")], [Perm.Write], ["set"]),
            new FrameNested(null!, null, [], [], [], null, null, null!, null!, default, [], [], [], []),
        ]);

    [Fact]
    public void ClassesStructsAndFields()
    {
        WritesTheSame([new FrameClass(7) { Name = "n", Count = 3 }, new FrameClass(8, "ctor")]);
        WritesTheSame([new FrameFields { A = 1, B = "b", @class = 2.5, Skipped = 4 }, default]);
        WritesTheSame([new FramePoint { X = 1, Y = 2 }]);
        WritesTheSame([new FrameDerived { Own = 1, Base = 2, Shared = 3 }]);
        WritesTheSame([new FrameInternal(1, new FrameOuter.Inside("deep"))]);
        WritesTheSame([new FrameOuter.Inside("nested")]);
    }

    [Fact]
    public void TextsVariantsAndGeometries()
    {
        WritesTheSame([new FrameTexts(42, new Opaque(), new Uri("http://a/b").Host, 1.5), new FrameTexts(null, null, null, null)]);
        WritesTheSame([new FrameValues(new Variant([0x01, 0, 0], [0x0C, 7]), Point(1, 2), Point(3, 4), Point(5, 6), null)]);
        Assert.Contains("vincenty", ArrowRowBuilder<FrameValues>.Schema.GetFieldByName("Area").Metadata["ARROW:extension:metadata"]);
    }

    [Fact]
    public void Refusals_AreTheSame()
    {
        Assert.Equal(Refusal(ArrowRowBuilder<FrameBadGeo>.RowPlan.Reflected), Refusal(ArrowRowBuilder<FrameBadGeo>.RowPlan.Generated));
        Assert.Equal(Refusal(ArrowRowBuilder<FrameBadEdges>.RowPlan.Reflected), Refusal(ArrowRowBuilder<FrameBadEdges>.RowPlan.Generated));
        foreach (var plan in (ArrowRowBuilder<FramePriced>.RowPlan[])[ArrowRowBuilder<FramePriced>.RowPlan.Reflected(), ArrowRowBuilder<FramePriced>.RowPlan.Generated()!])
        {
            using var builder = new ArrowRowBuilder<FramePriced>(plan);
            Assert.Contains("row 0", Assert.Throws<ArgumentException>(() => builder.Append(null!)).Message);
            Assert.Throws<OverflowException>(() => builder.Append(new(1, decimal.MaxValue)));
            Assert.Throws<InvalidOperationException>(() => builder.Append(new(1, 1)));
        }

        static string Refusal(Func<object?> plan) => Assert.Throws<NotSupportedException>(plan).Message;
    }

    /// <summary>The marked type is found as a value too, and within an unmarked one.</summary>
    [Fact]
    public void MarkedTypes_WithinReflectedOnes_AreTheirGeneratedCode()
    {
        Assert.NotNull(FrameRows.Find(typeof(FramePriced)));
        using var builder = new ArrowRowBuilder<List<FramePriced>>();
        builder.Append([new(1, 2)]);
        using RecordBatch batch = builder.ExportBatch();
        var prices = (StructArray)((LargeListArray)batch.Column(0)).Values;
        Assert.Equal(2m, ((Decimal128Array)prices.Fields[1]).GetValue(0));
    }

    [Fact]
    public void UnmarkedTypes_AreReflected() => Assert.Null(ArrowRowBuilder<Priced>.RowPlan.Generated());

    /// <summary>A little-endian WKB point.</summary>
    private static Wkb Point(double x, double y) => new([1, 1, 0, 0, 0, .. BitConverter.GetBytes(x), .. BitConverter.GetBytes(y)]);

    private static void WritesTheSame<T>(T[] rows)
    {
        ArrowRowBuilder<T>.RowPlan reflected = ArrowRowBuilder<T>.RowPlan.Reflected();
        ArrowRowBuilder<T>.RowPlan? generated = ArrowRowBuilder<T>.RowPlan.Generated();
        Assert.NotNull(generated);
        Assert.Equal(Describe(reflected.Schema.FieldsList), Describe(generated.Schema.FieldsList));
        Assert.Equal(reflected.Columns.Select(Shape), generated.Columns.Select(Shape));
        Assert.Equal(reflected.MapColumns.Order(), generated.MapColumns.Order());

        using RecordBatch expected = Write(reflected, rows), actual = Write(generated, rows);
        for (int c = 0; c < expected.ColumnCount; c++) Same(expected.Column(c).Data, actual.Column(c).Data, expected.Schema.GetFieldByIndex(c).Name);
    }

    private static RecordBatch Write<T>(ArrowRowBuilder<T>.RowPlan plan, T[] rows)
    {
        using var builder = new ArrowRowBuilder<T>(plan);
        builder.AppendRange(rows);
        return builder.ExportBatch();
    }

    /// <summary>Fields to any depth, with their types, nullability and metadata.</summary>
    private static string Describe(IReadOnlyList<Field> fields) => string.Join("\n", fields.Select(static f =>
        $"{f.Name} {f.DataType} {f.DataType.Name} {f.IsNullable} [{string.Join(";", (f.Metadata ?? new Dictionary<string, string>()).Select(m => $"{m.Key}={m.Value}"))}]"
        + (f.DataType is Apache.Arrow.Types.NestedType nested ? $"({Describe(nested.Fields)})" : "")));

    /// <summary>What the formats ask of a node beside its type.</summary>
    private static string Shape(RowNode node) =>
        $"{node.WriterType} {node.Nullable} {node.IsMap} {node.IsGuid} {node.EnumType} ({string.Join(", ", node.Children.Select(Shape))})";

    private static void Same(ArrayData expected, ArrayData actual, string where)
    {
        Assert.True((expected.Length, expected.NullCount, expected.Offset) == (actual.Length, actual.NullCount, actual.Offset), where);
        Assert.Equal(expected.Buffers.Length, actual.Buffers.Length);
        for (int b = 0; b < expected.Buffers.Length; b++)
            Assert.True(expected.Buffers[b].Span.SequenceEqual(actual.Buffers[b].Span), $"buffer {b} of {where}");
        for (int c = 0; c < (expected.Children?.Length ?? 0); c++) Same(expected.Children![c], actual.Children![c], $"{where}[{c}]");
        if (expected.Dictionary is not null) Same(expected.Dictionary, actual.Dictionary, $"{where}'s dictionary");
    }
}

[FrameRow]
public sealed record FrameScalars(sbyte I8, short I16, int I32, long I64, byte U8, ushort U16, uint U32, ulong U64, Half F16, float F32, double F64, decimal Dec, bool Flag,
    char Letter, string Text, byte[] Bytes, Guid Id, DateTime At, DateTimeOffset AtOffset, TimeSpan Span, TimeOnly Time, DateOnly Day, Int128 Wide, UInt128 WideU,
    BigInteger Big, Color Color, Perm Perm);

[FrameRow]
public sealed record FrameNullables(int? Int, decimal? Dec, bool? Flag, char? Letter, Guid? Id, DateTime? At, Color? Color, Perm? Perm, FramePoint? Point, UInt128? Wide, Wkb? Geo);

public sealed record FrameChild(string? Name, int? Value);

[FrameRow]
public sealed record FrameNested(List<int> Ints, string?[]? Texts, int[][] Deep, IReadOnlyList<long> ReadOnly, Dictionary<string, List<FrameChild>> Map,
    IReadOnlyDictionary<int, FrameChild?>? Interface, FrameChild? One, FrameChild Two, IEnumerable<FrameChild> Many, FramePoint Point, Color?[] Colors,
    List<KeyValuePair<int, string>> Pairs, Perm[] Perms, HashSet<string> Set);

[FrameRow]
public struct FramePoint
{
    public int X { get; set; }
    public double Y { get; init; }
    public readonly double Sum => X + Y;
}

[FrameRow]
public sealed class FrameClass(int seed)
{
    [JsonPropertyName("the_name")] public string? Name { get; set; }
    public required long Count { get; init; } = 1;
    public int Seed { get; private set; } = seed;
    public int Hidden { private get; set; } = 9;
    [Obsolete("gone", error: true)] public int Old { get; set; } = 10;
    public static int Shared => 1;
    internal int Internal { get; set; }
    public int this[int i] => i;

    [System.Diagnostics.CodeAnalysis.SetsRequiredMembers]
    public FrameClass(int seed, string name) : this(seed) => Name = name;
}

[FrameRow]
public struct FrameFields
{
    public int A;
    public string? B;
    public double @class;
    internal int Skipped;
    public const int Constant = 1;
}

public class FrameBase
{
    public int Base { get; set; }
    public virtual int Shared { get; set; }
    public int Same { get; set; } = 1;
}

[FrameRow]
public sealed class FrameDerived : FrameBase
{
    public int Own { get; set; }
    public override int Shared { get; set; }
    public new int Same { get; set; } = 2;
}

[FrameRow]
internal sealed record FrameInternal(int Id, FrameOuter.Inside Inside);

internal static class FrameOuter
{
    [FrameRow]
    internal sealed record Inside(string Text);
}

[FrameRow]
public sealed record FrameTexts(object? Anything, Opaque? Thing, IComparable? Interface, dynamic? Dynamic);

[FrameRow]
public sealed record FrameValues(Variant Json, Wkb Plain, [property: Geometry("EPSG:3857")] Wkb Shape, [property: Geography(Edges = "vincenty")] Wkb Area, [property: Geometry] Wkb? None);

[FrameRow]
public sealed record FramePriced(int Id, decimal Price);

[FrameRow]
public sealed record FrameBadGeo([property: Geometry] string Text);

[FrameRow]
public sealed record FrameBadEdges([property: Geography(Edges = "flat")] Wkb Area);
