using System.Numerics;
using System.Text.Json.Serialization;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Generated;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Sazanami.Geo;
using Kaminari.Sazanami.Variants;

namespace Sazanami.Tests;

/// <summary>Types marked [FrameRow], by their generated code and by reflection: the same columns, data and errors.</summary>
public sealed class FrameRowTests
{
    [Fact]
    public void Scalars() => WritesAndReadsTheSame(
        [
            new FrameScalars(-1, -2, -3, -4, 5, 6, 7, 8, (Half)0.5, 1.5f, 2.5, 12.345m, true, 'é', "text", [1, 2], Guid.Parse("00112233-4455-6677-8899-aabbccddeeff"),
                new DateTime(1959, 1, 2, 3, 4, 5).AddTicks(7), new DateTimeOffset(2020, 1, 2, 3, 4, 5, TimeSpan.FromHours(2)), TimeSpan.FromMilliseconds(-1.5),
                new TimeOnly(1, 2, 3), new DateOnly(1950, 2, 28), Int128.MinValue / 3, UInt128.MaxValue, BigInteger.MinusOne, Color.Green, Perm.Read | Perm.Write),
            new FrameScalars(0, 0, 0, 0, 0, 0, 0, 0, Half.NaN, float.NaN, double.NegativeInfinity, 0, false, 'x', null!, null!, Guid.Empty,
                default, default, default, default, default, 0, 0, 0, Color.Red, Perm.None),
        ]);

    [Fact]
    public void Nullables() => WritesAndReadsTheSame(
        [
            new FrameNullables(1, 2.5m, true, 'c', Guid.Empty, DateTime.UnixEpoch, Color.Blue, Perm.Read, new FramePoint { X = 1, Y = 2 }, UInt128.One, Point(1, 2)),
            new FrameNullables(null, null, null, null, null, null, null, null, null, null, null),
        ]);

    [Fact]
    public void ListsMapsAndRecords() => WritesAndReadsTheSame(
        [
            new FrameNested([1, 2], ["a", null], [[1], [], [2, 3]], [3, 4], new() { ["k"] = [new("in", 1)] }, new Dictionary<int, FrameChild?> { [1] = null, [2] = new("c", 2) },
                new("one", 1), new("two", null), [new("x", 1), null!], new() { X = 3, Y = 4 }, [Color.Red, null], [new(1, "v")], [Perm.Write], ["set"]),
            new FrameNested(null!, null, [], [], [], null, null, null!, null!, default, [], [], [], []),
        ]);

    [Fact]
    public void ClassesStructsAndFields()
    {
        WritesAndReadsTheSame([new FrameClass(7) { Name = "n", Count = 3 }, new FrameClass(8, "ctor")]);
        WritesAndReadsTheSame([new FrameFields { A = 1, B = "b", @class = 2.5, Skipped = 4 }, default]);
        WritesAndReadsTheSame([new FramePoint { X = 1, Y = 2 }]);
        WritesAndReadsTheSame([new FrameDerived { Own = 1, Base = 2, Shared = 3 }]);
        WritesAndReadsTheSame([new FrameInternal(1, new FrameOuter.Inside("deep"))]);
        WritesAndReadsTheSame([new FrameOuter.Inside("nested")]);
    }

    [Fact]
    public void TextsVariantsAndGeometries()
    {
        WritesAndReadsTheSame([new FrameTexts(42, new Opaque(), new Uri("http://a/b").Host, 1.5), new FrameTexts(null, null, null, null)]);
        WritesAndReadsTheSame([new FrameValues(new Variant([0x01, 0, 0], [0x0C, 7]), Point(1, 2), Point(3, 4), Point(5, 6), null)]);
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

    /// <summary>What decides how a row is made: private setters and constructors, required and init-only members, initial values, names.</summary>
    [Fact]
    public void ConstructorsAndSetters()
    {
        WritesAndReadsTheSame([FrameSettable.Of(1, "n"), FrameSettable.Of(2, null)]);
        WritesAndReadsTheSame([FramePrivate.Of(3, "p")]);
        WritesAndReadsTheSame([new FrameRequiredStruct { A = 1, B = 2 }]);
        WritesAndReadsTheSame([new FrameTie(1, 2)]);
        WritesAndReadsTheSame([new FrameLibrary(new("k", 1), Polars.TestSupport.LibraryRow.Of(2, 3))]);
        // Columns by the serialized names, of properties and of the property behind a parameter.
        using RecordBatch settable = Renamed(ArrowRowBuilder<FrameSettable>.RowPlan.Reflected(), FrameSettable.Of(7, "json"), ("Name", "the_name"));
        using RecordBatch parameter = Renamed(ArrowRowBuilder<FrameRenamed>.RowPlan.Reflected(), new FrameRenamed(8), ("Id", "ident"));
        ReadsTheSame<FrameSettable>(settable, NullFolding.None);
        ReadsTheSame<FrameRenamed>(parameter, NullFolding.None);
        Assert.Equal(8, ArrowRowMapper<FrameRenamed>.CreateCursor(parameter).ReadRow(0).Id);
    }

    private static RecordBatch Renamed<T>(ArrowRowBuilder<T>.RowPlan plan, T row, (string From, string To) name)
    {
        RecordBatch batch = Write(plan, [row]);
        return new(new Schema([.. batch.Schema.FieldsList.Select(f => new Field(f.Name == name.From ? name.To : f.Name, f.DataType, f.IsNullable, f.Metadata))], null), batch.Arrays, batch.Length);
    }

    /// <summary>Numbers and times of other types than the members', as files hold them.</summary>
    [Fact]
    public void ColumnsOfOtherTypes_AreConvertedTheSame()
    {
        using RecordBatch wide = Write(ArrowRowBuilder<FrameWide>.RowPlan.Reflected(), [new(1, 2, 3.5, [4], 5, "text", new(6, "x"), 7), new(300, -1, double.NaN, null, 1, null, null, null)]);
        ReadsTheSame<FrameNarrow>(wide, NullFolding.None);
        ReadsTheSame<FrameMismatched>(wide, NullFolding.None);
        using RecordBatch other = Write(ArrowRowBuilder<Priced>.RowPlan.Reflected(), [new(1, 2)]);
        ReadsTheSame<FrameNarrow>(other, NullFolding.None); // no member has a column
    }

    /// <summary>A row that may be missing is told by its presence column.</summary>
    [Fact]
    public void Presence_TellsAMissingRow()
    {
        using RecordBatch rows = Write(ArrowRowBuilder<FramePresence>.RowPlan.Reflected(), [new("a", true), new(null, true), new(null, null)]);
        RecordBatch batch = new(new Schema([rows.Schema.GetFieldByIndex(0), new Field(RowPresence.Column, BooleanType.Default, true)], null), rows.Arrays, rows.Length);
        foreach (NullFolding folding in Enum.GetValues<NullFolding>()) ReadsTheSame<FramePresence>(batch, folding);
        using ArrowBatchCursor<FramePresence> cursor = ArrowRowMapper<FramePresence>.CreateCursor(batch, folding: NullFolding.All);
        Assert.Equal([true, true, false], [.. Enumerable.Range(0, 3).Select(i => cursor.ReadRow(i) is not null)]);
    }

    /// <summary>Lists of each layout, with nulls and sliced, into each collection: both mappers share what reads them.</summary>
    [Theory]
    [InlineData("list", false)]
    [InlineData("list", true)]
    [InlineData("large", false)]
    [InlineData("large", true)]
    [InlineData("fixed", false)]
    [InlineData("fixed", true)]
    public void ListsOfEveryLayout(string layout, bool nullItem)
    {
        // Rows of two items, the third row null: a slice from the second on.
        var ints = new Int32Array.Builder().AppendRange([1, 2, 3]);
        ints = nullItem ? ints.AppendNull() : ints.Append(4);
        Int32Array numbers = ints.AppendRange([5, 6, 7, 8]).Build(PooledArrowAllocator.Instance);
        Int32Array whole = new Int32Array.Builder().AppendRange([1, 2, 3, 4, 5, 6, 7, 8]).Build(PooledArrowAllocator.Instance);
        var strings = new StringArray.Builder().AppendRange(["a", "b", "c"]);
        strings = nullItem ? strings.AppendNull() : strings.Append("d");
        StringArray texts = strings.AppendRange(["e", "f", "g", "h"]).Build(PooledArrowAllocator.Instance);
        StructArray children = new(new StructType([new Field("Name", StringType.Default, true), new Field("Value", Int32Type.Default, true)]), 8, [texts, numbers],
            new ArrowBuffer((byte[])[nullItem ? (byte)0b1111_0111 : (byte)0xFF]), nullItem ? 1 : 0);

        IArrowArray[] columns = [Lists(whole), Lists(whole), Lists(numbers), Lists(whole), Lists(texts), Lists(children), Lists(children)];
        string[] names = ["Ints", "Array", "Maybe", "Wide", "Texts", "Children", "ChildArray"];
        using RecordBatch batch = new(new Schema([.. names.Select((n, i) => new Field(n, columns[i].Data.DataType, true))], null), columns, 3);

        ReadsTheSame<FrameLists>(batch, NullFolding.None);
        using ArrowBatchCursor<FrameLists> cursor = ArrowRowMapper<FrameLists>.CreateCursor(batch);
        FrameLists first = cursor.ReadRow(0), missing = cursor.ReadRow(1), last = cursor.ReadRow(2);

        Assert.Equal([3, 4], first.Ints);
        Assert.Equal([3, 4], first.Array!);
        Assert.Equal([3, nullItem ? null : 4], first.Maybe);
        Assert.Equal([3L, 4], first.Wide);
        Assert.Equal(["c", nullItem ? null : "d"], first.Texts);
        Assert.Equal([new("c", 3), nullItem ? null : new("d", 4)], first.Children);
        Assert.Equal(first.Children, first.ChildArray);
        Assert.Equal(new FrameLists(null, null, null, null, null, null, null), missing);
        Assert.Equal([7, 8], last.Ints);
        Assert.Equal([7, 8], last.Array!);
        Assert.Equal([7, 8], last.Maybe);
        Assert.Equal([7L, 8], last.Wide);
        Assert.Equal(["g", "h"], last.Texts);
        Assert.Equal([new("g", 7), new("h", 8)], last.Children);
        first.Ints!.Add(9); // a list of its own
        Assert.Equal([3, 4], cursor.ReadRow(0).Ints);

        // A null that the items' type has no place for is told of.
        if (!nullItem) return;
        columns[0] = Lists(numbers);
        using RecordBatch gaps = new(batch.Schema, columns, 3);
        ReadsTheSame<FrameLists>(gaps, NullFolding.None);
        using ArrowBatchCursor<FrameLists> told = ArrowRowMapper<FrameLists>.CreateCursor(gaps);
        Assert.StartsWith("One of the values of the list in column 'Ints' is null, which Int32 cannot hold, at row 0.", Assert.Throws<InvalidOperationException>(() => told.ReadRow(0)).Message);

        IArrowArray Lists(IArrowArray items)
        {
            Field item = new("item", items.Data.DataType, true);
            ArrowBuffer valid = new((byte[])[0b1011]);
            IArrowArray lists = layout switch
            {
                "list" => new ListArray(new ListType(item), 4, new ArrowBuffer(Bytes([0, 2, 4, 6, 8])), items, valid, 1),
                "large" => new LargeListArray(new LargeListType(item), 4, new ArrowBuffer(Bytes([0L, 2, 4, 6, 8])), items, valid, 1),
                _ => new FixedSizeListArray(new FixedSizeListType(item, 2), 4, items, valid, 1),
            };
            return ArrowArrayFactory.Slice(lists, 1, 3);
        }

        static byte[] Bytes<T>(ReadOnlySpan<T> offsets) where T : unmanaged => [.. System.Runtime.InteropServices.MemoryMarshal.AsBytes(offsets)];
    }

    [Fact]
    public void Mappers_AreTheGeneratedCode()
    {
        using RecordBatch batch = Write(ArrowRowBuilder<FrameCounted>.RowPlan.Generated()!, [new(1)]);
        using ArrowBatchCursor<FrameCounted> cursor = ArrowRowMapper<FrameCounted>.CreateCursor(batch);
        Assert.Equal(1, cursor.ReadRow(0).A);
        Assert.Contains(nameof(RowModel<int>), ArrowRowMapper<FrameCounted>.GetOrCreate(batch.Schema).HydrateRow.Method.DeclaringType!.FullName);
    }

    [Fact]
    public void UnmarkedTypes_AreReflected() => Assert.Null(ArrowRowBuilder<Priced>.RowPlan.Generated());

    /// <summary>A little-endian WKB point.</summary>
    private static Wkb Point(double x, double y) => new([1, 1, 0, 0, 0, .. BitConverter.GetBytes(x), .. BitConverter.GetBytes(y)]);

    private static void WritesAndReadsTheSame<T>(T[] rows)
    {
        ArrowRowBuilder<T>.RowPlan reflected = ArrowRowBuilder<T>.RowPlan.Reflected();
        ArrowRowBuilder<T>.RowPlan? generated = ArrowRowBuilder<T>.RowPlan.Generated();
        Assert.NotNull(generated);
        Assert.Equal(Describe(reflected.Schema.FieldsList), Describe(generated.Schema.FieldsList));
        Assert.Equal(reflected.Columns.Select(Shape), generated.Columns.Select(Shape));
        Assert.Equal(reflected.MapColumns.Order(), generated.MapColumns.Order());

        using RecordBatch expected = Write(reflected, rows), actual = Write(generated, rows);
        for (int c = 0; c < expected.ColumnCount; c++) Same(expected.Column(c).Data, actual.Column(c).Data, expected.Schema.GetFieldByIndex(c).Name);

        // Every member the runtime would find, in its order.
        Assert.Equal(ArrowRowMapperHelpers.ReadMembers(typeof(T)), ((Registration<T>)FrameRows.Find(typeof(T))!).Model.Members.Select(static m => m.Name));
        foreach (RecordBatch batch in (RecordBatch[])[expected, .. Variations(expected)])
            foreach (NullFolding folding in Enum.GetValues<NullFolding>()) ReadsTheSame<T>(batch, folding);
    }

    /// <summary>
    /// The batch without each column in turn (one missing), with each alone, with each of nulls alone in the null type, and with
    /// names in another case; the columns stay those of <paramref name="batch"/>.
    /// </summary>
    private static IEnumerable<RecordBatch> Variations(RecordBatch batch)
    {
        Field[] fields = [.. batch.Schema.FieldsList];
        IArrowArray[] columns = [.. batch.Arrays];
        yield return Of([.. fields.Select(static f => new Field(f.Name.ToUpperInvariant(), f.DataType, f.IsNullable, f.Metadata))], columns);
        for (int c = 0; c < columns.Length; c++)
        {
            int at = c;
            yield return Of([.. fields.Where((_, i) => i != at)], [.. columns.Where((_, i) => i != at)]);
            yield return Of([fields[at]], [columns[at]]);
            yield return Of([.. fields.Select((f, i) => i == at ? new Field(f.Name, NullType.Default, true) : f)], [.. columns.Select((a, i) => i == at ? new NullArray(batch.Length) : a)]);
        }

        RecordBatch Of(Field[] schema, IArrowArray[] arrays) => new(new Schema(schema, null), arrays, batch.Length);
    }

    /// <summary>Each row by both mappers: the same object, or the same refusal.</summary>
    private static void ReadsTheSame<T>(RecordBatch batch, NullFolding folding)
    {
        var expected = Read(() => ArrowRowMapper<T>.Reflected(batch.Schema, folding), batch);
        var actual = Read(() => ((Registration<T>)FrameRows.Find(typeof(T))!).Model.BuildMapper(batch.Schema, folding), batch);
        Assert.Equal(expected, actual);
    }

    private static List<string> Read<T>(Func<CompiledArrowRowMapper<T>> build, RecordBatch batch)
    {
        ColumnAccessor[] accessors = [];
        List<string> rows = [];
        try
        {
            CompiledArrowRowMapper<T> mapper = build();
            accessors = mapper.CreateAccessors();
            mapper.BindBatch(accessors, batch);
            for (int i = 0; i < batch.Length; i++)
            {
                try
                {
                    rows.Add(Show(mapper.HydrateRow(accessors, i)));
                }
                catch (Exception e) when (e is not Xunit.Sdk.XunitException)
                {
                    rows.Add($"{e.GetType().Name}: {e.Message}");
                }
            }
        }
        catch (Exception e) when (e is not Xunit.Sdk.XunitException)
        {
            rows.Add($"{e.GetType().Name}: {e.Message}");
        }
        foreach (ColumnAccessor? accessor in accessors) accessor?.Dispose();
        return rows;
    }

    /// <summary>A value with its type and all it holds, private fields too.</summary>
    private static string Show(object? value) => value switch
    {
        null => "null",
        string or IFormattable => $"{value.GetType().Name} {value}",
        Wkb geometry => $"wkb {Convert.ToHexString(geometry.Bytes)}",
        Variant variant => $"variant {Convert.ToHexString(variant.Metadata)} {Convert.ToHexString(variant.Value)}",
        System.Collections.IEnumerable items => $"{value.GetType()} [{string.Join(", ", items.Cast<object?>().Select(Show))}]",
        _ when value.GetType().IsPrimitive => $"{value.GetType().Name} {value}",
        _ => $"{value.GetType().Name} {{ {string.Join(", ", Fields(value.GetType()).Select(f => $"{f.Name} = {Show(f.GetValue(value))}"))} }}",
    };

    private static IEnumerable<System.Reflection.FieldInfo> Fields(Type? type) => type is null || type == typeof(object) ? [] :
        [.. type.GetFields(System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.DeclaredOnly), .. Fields(type.BaseType)];

    private static RecordBatch Write<T>(ArrowRowBuilder<T>.RowPlan plan, T[] rows)
    {
        using var builder = new ArrowRowBuilder<T>(plan);
        builder.AppendRange(rows);
        return builder.ExportBatch();
    }

    /// <summary>Fields to any depth, with their types, nullability and metadata.</summary>
    private static string Describe(IReadOnlyList<Field> fields) => string.Join("\n", fields.Select(static f =>
        $"{f.Name} {f.DataType} {f.DataType.Name} {f.IsNullable} [{string.Join(";", (f.Metadata ?? new Dictionary<string, string>()).Select(m => $"{m.Key}={m.Value}"))}]"
        + (f.DataType is NestedType nested ? $"({Describe(nested.Fields)})" : "")));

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
public sealed record FrameLists(List<int>? Ints, int[]? Array, List<int?>? Maybe, IList<long>? Wide, List<string?>? Texts, List<FrameChild?>? Children, FrameChild?[]? ChildArray);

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

[FrameRow]
public class FrameSettable
{
    [JsonPropertyName("the_name")] public string? Name { get; internal set; } = "initial";
    public required int Id { get; init; }
    public int Count { get; private set; } = 5;
    public double Rate { get; init; } = 0.5;
    public long? Maybe { get; set; } = 6;
    [Obsolete("gone", error: true)] public int Old { get; set; } = 7;
    protected int Guarded { get; set; } = 8;
    public int Computed => Count * 2;
    public int Fixed { get; } = 9;
    public int Field = 10;
    public readonly int ReadOnly = 11;

    public static FrameSettable Of(int id, string? name) => new() { Id = id, Name = name, Count = 12, Rate = 1.5, Maybe = null, Field = 13 };
}

[FrameRow]
public sealed class FramePrivate
{
    public int Id { get; }
    public string? Text { get; }

    public FramePrivate(int id) => Id = id;

    private FramePrivate(int id, string? text) => (Id, Text) = (id, text);

    public static FramePrivate Of(int id, string? text) => new(id, text);
}

[FrameRow]
public struct FrameRequiredStruct
{
    public required int A { get; init; }
    public int B { get; set; }
}

/// <summary>Two constructors of one length: the first declared is called.</summary>
[FrameRow]
public sealed record FrameTie(int A, int B)
{
    public FrameTie(long b, string a) : this(int.Parse(a), (int)b)
    {
    }
}

[FrameRow]
public sealed record FrameLibrary(KeyValuePair<string, int> Pair, Polars.TestSupport.LibraryRow Row);

[FrameRow]
public sealed class FrameRenamed(int id)
{
    [JsonPropertyName("ident")] public int Id { get; } = id;
}

public sealed record FrameWide(long A, int B, double C, List<int>? D, decimal E, string? F, Inner? G, int? H);

[FrameRow]
public sealed record FrameNarrow(byte A, long B, float C, long[]? D, double E, char? F, FrameChild? G, short? H);

[FrameRow]
public sealed record FrameMismatched(string? A, DateTime B, Guid C, HashSet<int>? D, Color E, int F, List<int>? G, FrameChild? H);

[FrameRow]
public sealed record FramePresence(string? Name, [property: JsonPropertyName("unread")] bool? There);

[FrameRow]
public sealed record FrameCounted(int A);
