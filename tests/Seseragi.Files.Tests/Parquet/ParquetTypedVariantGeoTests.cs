using System.Buffers;
using Kaminari.Sazanami.Geo;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Files.Parquet;
using Microsoft.FSharp.Core;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// Typed rows with <see cref="Variant"/> and <see cref="Wkb"/> members: written as VARIANT and GEOMETRY / GEOGRAPHY
/// columns (the CRS and edges of <see cref="GeometryAttribute"/> / <see cref="GeographyAttribute"/>), read back
/// pointing into their batches (ReadRows: readable until the reader moves on, <c>Copy()</c> keeps them) or kept
/// (ReadList), and JSON text for a string member over a VARIANT column.
/// </summary>
public sealed class ParquetTypedVariantGeoTests
{
    public sealed record GeoRow(int Id, Variant V, Variant? N, [property: Geometry("srid:5070")] Wkb G, Wkb? H, [property: Geography] Wkb? Sky);

    public sealed record JsonRow(int Id, string V, string? N);

    private const int Rows = 1000;

    private static byte[] Point(double x, double y) => [1, 1, 0, 0, 0, .. BitConverter.GetBytes(x), .. BitConverter.GetBytes(y)];

    private static List<GeoRow> Made()
    {
        var names = new ArrayBufferWriter<byte>();
        VariantMetadataWriter.Write(["id", "name"], names);
        var dictionary = new VariantMetadata(names.WrittenSpan);
        using var builder = new VariantBuilder();
        List<GeoRow> rows = [];
        for (int i = 0; i < Rows; i++)
        {
            builder.Clear();
            int o = builder.BeginObject();
            builder.Field(0);
            builder.Int64(i);
            builder.Field(1);
            builder.String($"row {i}");
            builder.EndObject(o, dictionary);
            var v = new Variant(names.WrittenSpan, builder.Written);
            builder.Clear();
            builder.Int32(-i);
            Variant? n = i % 2 == 0 ? null : new Variant([0x01, 0, 0], builder.Written);
            rows.Add(new GeoRow(i, v, n, new Wkb(Point(i, 2 * i)), i % 3 == 0 ? null : new Wkb(Point(-i, i)), i % 5 == 0 ? null : new Wkb(Point(i % 360 - 180, i % 180 - 90))));
        }
        return rows;
    }

    private static byte[] Written(List<GeoRow> rows)
    {
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter<GeoRow>.Create(stream, new ParquetWriteOptions { RowGroupRows = 128 }))
        {
            writer.WriteRows(rows);
            writer.Complete();
        }
        return stream.ToArray();
    }

    private static void AssertSame(GeoRow expected, GeoRow actual)
    {
        Assert.Equal(expected.Id, actual.Id);
        Assert.Equal(expected.V, actual.V);
        Assert.Equal(expected.V.ToJson(), actual.V.ToJson());
        Assert.Equal(expected.N, actual.N);
        Assert.Equal(expected.G, actual.G);
        Assert.Equal(expected.H, actual.H);
        Assert.Equal(expected.Sky, actual.Sky);
    }

    [Fact]
    public void Members_AreWrittenAsVariantAndGeoColumns()
    {
        using var file = ParquetFile.Open(Written(Made()));
        ParquetSchemaElement Element(string name) => file.Metadata.Schema.Single(e => e.Name == name);
        Assert.True(Element("V").IsVariant);
        Assert.True(Element("N").IsVariant);
        Assert.Equal(new ParquetGeoType(false, "srid:5070", null), Element("G").Geo);
        Assert.Equal(new ParquetGeoType(false, null, null), Element("H").Geo); // OGC:CRS84, the default
        Assert.Equal(new ParquetGeoType(true, null, ParquetEdgeInterpolation.Spherical), Element("Sky").Geo);
        // The geometries' statistics come from the Wkb values (row group 0: rows 0..127, points (i, 2i)).
        ParquetColumnChunk g = file.Metadata.RowGroups[0].Columns.Single(c => c.Path is ["G"]);
        Assert.Equal(new GeoBox(0, 127, 0, 254), g.Geospatial!.BoundingBox);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    public void ReadList_KeepsEveryValue(int threads)
    {
        List<GeoRow> rows = Made();
        using var file = ParquetFile.Open(Written(rows));
        List<GeoRow> read;
        using (var reader = file.OpenReader<GeoRow>(options: new ParquetReadOptions { BatchSize = 100, MaxDegreeOfParallelism = threads })) read = reader.ReadList();
        Assert.Equal(rows.Count, read.Count);
        for (int i = 0; i < rows.Count; i++) AssertSame(rows[i], read[i]);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    public async Task ReadListAsync_KeepsEveryValue(int threads)
    {
        List<GeoRow> rows = Made();
        using var file = ParquetFile.Open(Written(rows));
        using var reader = file.OpenReader<GeoRow>(options: new ParquetReadOptions { BatchSize = 100, MaxDegreeOfParallelism = threads });
        List<GeoRow> read = await reader.ReadListAsync(default);
        for (int i = 0; i < rows.Count; i++) AssertSame(rows[i], read[i]);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    public void ReadRows_PointIntoTheirBatch_UntilTheReaderMovesOn(int threads)
    {
        List<GeoRow> rows = Made();
        using var file = ParquetFile.Open(Written(rows));
        using var reader = file.OpenReader<GeoRow>(options: new ParquetReadOptions { BatchSize = 100, MaxDegreeOfParallelism = threads });
        GeoRow? first = null;
        Variant copied = default;
        Wkb kept = default;
        int i = 0;
        foreach (GeoRow row in reader.ReadRows())
        {
            AssertSame(rows[i], row); // readable while its batch is read
            if (i == 0)
            {
                first = row;
                copied = row.V.Copy();
                kept = row.G.Copy();
            }
            if (i == 99) AssertSame(rows[0], first!); // still in the first batch
            if (i == 100) Assert.Throws<ObjectDisposedException>(() => first!.V.ToJson()); // the reader moved past it
            i++;
        }
        Assert.Equal(Rows, i);
        Assert.Throws<ObjectDisposedException>(() => first!.G.Bytes.Length);
        Assert.Contains("Copy()", Assert.Throws<ObjectDisposedException>(() => first!.V.Kind).Message);
        Assert.Equal(rows[0].V, copied);
        Assert.Equal(rows[0].G, kept);
        Assert.Equal("""{"id":0,"name":"row 0"}""", copied.ToJson());
        Assert.Equal(new GeoBox(0, 0, 0, 0), kept.Bounds);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    public async Task ReadRowsAsync_PointIntoTheirBatch(int threads)
    {
        List<GeoRow> rows = Made();
        using var file = ParquetFile.Open(Written(rows));
        using var reader = file.OpenReader<GeoRow>(options: new ParquetReadOptions { BatchSize = 100, MaxDegreeOfParallelism = threads });
        int i = 0;
        GeoRow? first = null;
        await foreach (GeoRow row in reader.ReadRowsAsync())
        {
            AssertSame(rows[i], row);
            first ??= row;
            i++;
        }
        Assert.Equal(Rows, i);
        Assert.Throws<ObjectDisposedException>(() => first!.V.Value.Length);
    }

    [Fact]
    public void RowsOfACursor_StayReadable_AfterItIsDisposed()
    {
        // As DataFrame rows are made (ToList and the like): the cursor keeps its rows' values when it is disposed,
        // unless lent (ReadRows).
        List<GeoRow> rows = Made();
        using var file = ParquetFile.Open(Written(rows));
        using var reader = file.OpenReader(new ParquetReadOptions { BatchSize = 300 });
        List<GeoRow> read = [];
        foreach (Apache.Arrow.RecordBatch batch in reader.ReadBatches())
        {
            using var cursor = Kaminari.Sazanami.Data.Mapping.ArrowRowMapper<GeoRow>.CreateCursor(batch, ownsBatch: true);
            Assert.True(cursor.Borrows);
            for (int i = 0; i < cursor.Length; i++) read.Add(cursor.ReadRow(i));
        }
        for (int i = 0; i < rows.Count; i++) AssertSame(rows[i], read[i]);

        using var again = file.OpenReader(new ParquetReadOptions { BatchSize = 300 });
        Apache.Arrow.RecordBatch first = again.ReadBatches().First();
        GeoRow lent;
        using (var cursor = Kaminari.Sazanami.Data.Mapping.ArrowRowMapper<GeoRow>.CreateCursor(first, ownsBatch: true))
        {
            cursor.LendValues();
            lent = cursor.ReadRow(0);
            AssertSame(rows[0], lent);
        }
        Assert.Throws<ObjectDisposedException>(() => lent.V.Value.Length);
    }

    [Fact]
    public void AVariantColumn_ReadsAsJsonText()
    {
        List<GeoRow> rows = Made();
        using var file = ParquetFile.Open(Written(rows));
        using var reader = file.OpenReader<JsonRow>();
        List<JsonRow> read = reader.ReadList();
        Assert.Equal(rows.Select(static r => r.V.ToJson()), read.Select(static r => r.V));
        Assert.Equal(rows.Select(static r => r.N?.ToJson()), read.Select(static r => r.N));
    }

    [Fact]
    public void Defaults_AreTheVariantNull_AndNoGeometry()
    {
        Assert.Equal(VariantKind.Null, default(Variant).Kind);
        Assert.Equal("null", Variant.Null.ToJson());
        Assert.False(default(Wkb).HasValue);
        Assert.True(default(Wkb).Bytes.IsEmpty);
        Assert.Equal("(no geometry)", default(Wkb).ToString());
        Assert.Throws<InvalidDataException>(() => new Wkb([1, 2, 3]));
        Assert.Throws<ArgumentException>(() => new Variant([0x01, 0, 0], []));
        // A default Variant is written as the Variant null; a default Wkb in a non-null column is refused.
        using var stream = new MemoryStream();
        using var writer = ParquetWriter<GeoRow>.Create(stream);
        writer.WriteRow(new GeoRow(1, default, null, new Wkb(Point(1, 1)), null, null));
        Assert.Contains("holds no geometry", Assert.Throws<ArgumentException>(() => writer.WriteRow(new GeoRow(2, default, null, default, null, null))).Message);
    }

    public sealed record Inner(Variant V, Wkb? G);

    public sealed record Nested(int Id, Inner I, List<Variant> L, Dictionary<string, Wkb> M, FSharpOption<Variant> O);

    private static List<Nested> NestedRows() =>
    [
        .. Made().Select(static r => new Nested(r.Id, new Inner(r.V, r.H), [r.V, r.N ?? Variant.Null], new Dictionary<string, Wkb> { ["g"] = r.G },
            r.N is { } n ? FSharpOption<Variant>.Some(n) : FSharpOption<Variant>.None)),
    ];

    private static void AssertSame(Nested expected, Nested actual)
    {
        Assert.Equal(expected.Id, actual.Id);
        Assert.Equal(expected.I.V, actual.I.V);
        Assert.Equal(expected.I.G, actual.I.G);
        Assert.Equal(expected.L, actual.L);
        Assert.Equal(expected.M["g"], actual.M["g"]);
        Assert.Equal(expected.O?.Value, actual.O?.Value);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    public void NestedMembers_PointIntoTheirBatch_OrAreKept(int threads)
    {
        List<Nested> rows = NestedRows();
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter<Nested>.Create(stream, new ParquetWriteOptions { RowGroupRows = 128 }))
        {
            writer.WriteRows(rows);
            writer.Complete();
        }
        using var file = ParquetFile.Open(stream.ToArray());
        var options = new ParquetReadOptions { BatchSize = 100, MaxDegreeOfParallelism = threads };
        using (var reader = file.OpenReader<Nested>(options: options))
        {
            List<Nested> read = reader.ReadList();
            for (int i = 0; i < rows.Count; i++) AssertSame(rows[i], read[i]);
        }
        using (var reader = file.OpenReader<Nested>(options: options))
        {
            int i = 0;
            Nested? first = null;
            foreach (Nested row in reader.ReadRows())
            {
                AssertSame(rows[i++], row);
                first ??= row;
            }
            Assert.Throws<ObjectDisposedException>(() => first!.I.V.Value.Length);
            Assert.Throws<ObjectDisposedException>(() => first!.L[0].Value.Length);
            Assert.Throws<ObjectDisposedException>(() => first!.M["g"].Bytes.Length);
        }
    }

    public sealed record OnlyInner(int Id, Inner I);

    public sealed record OnlyList(int Id, List<Variant> L);

    public sealed record OnlyMap(int Id, Dictionary<string, Wkb> M);

    public sealed record OnlyOption(int Id, FSharpOption<Variant> O);

    [Fact]
    public void ValuesInsideContainers_KeepTheirBatch_OnSeveralThreads()
    {
        // Each row type holds its values inside one container only: the container says that its rows point into the
        // batch, which then lives while the consumer reads them (8 threads decode ahead).
        List<Nested> rows = NestedRows();
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter<Nested>.Create(stream, new ParquetWriteOptions { RowGroupRows = 128 }))
        {
            writer.WriteRows(rows);
            writer.Complete();
        }
        using var file = ParquetFile.Open(stream.ToArray());
        var options = new ParquetReadOptions { BatchSize = 50, MaxDegreeOfParallelism = 8 };
        // Each value is checked as the consumer takes its row (the batches decoded ahead meanwhile).
        void Read<T>(Action<T> check)
        {
            using var reader = file.OpenReader<T>(options: options);
            int n = 0;
            foreach (T row in reader.ReadRows())
            {
                check(row);
                n++;
            }
            Assert.Equal(rows.Count, n);
        }
        Read<OnlyInner>(r => Assert.Equal(rows[r.Id].I.V, r.I.V));
        Read<OnlyList>(r => Assert.Equal(rows[r.Id].L, r.L));
        Read<OnlyMap>(r => Assert.Equal(rows[r.Id].M["g"], r.M["g"]));
        Read<OnlyOption>(r => Assert.Equal(rows[r.Id].O?.Value, r.O?.Value));
    }

    public sealed record OnInt([property: Geometry] int X);

    public sealed record OnBytes([property: Geometry] byte[] X);

    public sealed record OnKey([property: Geometry("projjson:crs_key")] Wkb X);

    public sealed record BadEdges([property: Geography(Edges = "great circles")] Wkb X);

    public sealed record Both([property: Geometry][property: Geography] Wkb X);

    public sealed record Projected([property: Geometry("""{"type":"ProjectedCRS","id":{"authority":"EPSG","code":6677}}""")] Wkb X, [property: Geography("OGC:CRS84", Edges = "karney")] Wkb? Y);

    [Fact]
    public void Attributes_TheLayoutCannotWrite_AreRefused()
    {
        void Refused<TRow>(string message)
        {
            using var stream = new MemoryStream();
            var error = Assert.ThrowsAny<Exception>(() => ParquetWriter<TRow>.Create(stream).Dispose());
            Exception inner = error is TypeInitializationException { InnerException: { } e } ? e : error;
            Assert.Contains(message, inner.ToString());
        }
        Refused<OnInt>("OnInt.X is marked [Geometry], which applies to Wkb members");
        Refused<OnBytes>("OnBytes.X is marked [Geometry], which applies to Wkb members");
        Refused<OnKey>("OnKey.X names the CRS 'projjson:crs_key', a key of a file's metadata");
        Refused<BadEdges>("BadEdges.X has edges 'great circles', which Parquet names no algorithm for");
        Refused<Both>("Both.X is marked [Geometry] and [Geography]");

        using var stream = new MemoryStream();
        using (var writer = ParquetWriter<Projected>.Create(stream))
        {
            writer.WriteRow(new Projected(new Wkb(Point(1, 2)), null));
            writer.Complete();
        }
        using var file = ParquetFile.Open(stream.ToArray());
        ParquetSchemaElement x = file.Metadata.Schema.Single(e => e.Name == "X"), y = file.Metadata.Schema.Single(e => e.Name == "Y");
        Assert.Equal("""{"type":"ProjectedCRS","id":{"authority":"EPSG","code":6677}}""", x.Geo!.Crs);
        Assert.Equal(new ParquetGeoType(true, null, ParquetEdgeInterpolation.Karney), y.Geo);
    }
}
