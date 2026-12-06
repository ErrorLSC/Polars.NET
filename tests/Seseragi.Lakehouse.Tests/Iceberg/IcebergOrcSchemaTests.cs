using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Xunit;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>The ORC types of data files written: as Iceberg's Java library writes them, for the ORC data files of the corpus.</summary>
public sealed class IcebergOrcSchemaTests
{
    private static string Warehouse => Path.Combine(IcebergCorpus.Root, "orc", "warehouse", "db");

    public static TheoryData<string> DataFiles()
    {
        var data = new TheoryData<string>();
        foreach (string table in Directory.GetDirectories(Warehouse).Order(StringComparer.Ordinal))
        {
            string dataDirectory = Path.Combine(table, "data");
            if (!Directory.Exists(dataDirectory)) continue;
            // A few data files per table are enough to see each table's types (and keep it short).
            foreach (string file in Directory.GetFiles(dataDirectory, "*.orc", SearchOption.AllDirectories)
                         .Where(f => !f.EndsWith("-deletes.orc", StringComparison.Ordinal)).Order(StringComparer.Ordinal).Take(3))
                data.Add(Path.GetRelativePath(Warehouse, file));
        }
        return data;
    }

    /// <summary>
    /// A file's types equal those this writer writes for one of its table's schemas (the one it was written with: the
    /// table's schema may have changed since): kinds, field names, children, decimal precision and scale, attributes.
    /// </summary>
    [Theory]
    [MemberData(nameof(DataFiles))]
    public void TheTypesWrittenAreJavasForTheTableSchemaOfTheFile(string relative)
    {
        using OrcFile file = OrcFile.Open(File.ReadAllBytes(Path.Combine(Warehouse, relative)));
        if (file.Footer.UserMetadata.Any(static e => e.Key == "delete-type")) return; // a delete file
        OrcType[] types = file.Footer.Types;
        if (types.Skip(1).All(static t => !t.Attributes.Any(static a => a.Key == "iceberg.id"))) return; // added files (plain ORC, no ids)
        string expected = Render(types);
        string table = relative[..relative.IndexOf('/', StringComparison.Ordinal)];
        // Every schema the table had (Spark writes with the one current then); with the row lineage columns too.
        IcebergSchema[] schemas = [.. Directory.GetFiles(Path.Combine(Warehouse, table, "metadata"), "*.metadata.json*")
            .SelectMany(static f => MetadataParser.Parse(Unzipped(File.ReadAllBytes(f))).Schemas)
            .SelectMany(static s => (IcebergSchema[])[s, RowLineage.WithColumns(s)])];
        OrcType[][] trees = [.. schemas.Select(static s => (OrcType[])[.. OrcWriteSchema.Of(IcebergOrcSchema.Annotate(IcebergArrow.Schema(Written(s)), Written(s))).Nodes
            .Select(static n => new OrcType(n.Kind, n.Subtypes, n.FieldNames, null, (uint?)n.Precision, (uint?)n.Scale, n.Attributes))])];
        OrcType[]? ours = trees.FirstOrDefault(t => Render(t) == expected);
        Assert.True(ours is not null, $"{relative}:\n{expected}\nnone of the table's schemas writes it; the last:\n{Render(trees[^1])}");
        // iceberg.required: the table's (as Java's own writers write it); Spark writes true for a column its rows hold no
        // null in, so a column the table requires is required in the file, not always the other way round.
        for (int i = 1; i < types.Length; i++)
        {
            if (Required(ours![i]) == "true") Assert.Equal("true", Required(types[i]));
            else Assert.NotNull(Required(types[i]));
        }

        static string? Required(OrcType t) => t.Attributes.FirstOrDefault(static a => a.Key == "iceberg.required").Value;
    }

    [Fact]
    public void Variants_and_geospatial_columns_are_refused()
    {
        foreach (IcebergPrimitive type in (IcebergPrimitive[])[IcebergPrimitive.Variant, new(PrimitiveKind.Geometry), new(PrimitiveKind.Geography)])
        {
            var schema = new IcebergSchema(0, new IcebergStruct([new IcebergField(1, "id", true, IcebergPrimitive.Int),
                new IcebergField(2, "st", false, new IcebergStruct([new IcebergField(3, "v", false, type)]))]), []);
            var e = Assert.Throws<IcebergException>(() => IcebergOrcSchema.Check(schema));
            Assert.Contains("'st.v'", e.Message);
            Assert.Contains("write.format.default", e.Message);
        }
    }

    // Metadata as written, gzip or not.
    private static byte[] Unzipped(byte[] bytes)
    {
        if (bytes is not [0x1F, 0x8B, ..]) return bytes;
        using var gzip = new System.IO.Compression.GZipStream(new MemoryStream(bytes), System.IO.Compression.CompressionMode.Decompress);
        using var plain = new MemoryStream();
        gzip.CopyTo(plain);
        return plain.ToArray();
    }

    // The table schema as written: unknown columns left out (Java writes no ORC column for them).
    private static IcebergSchema Written(IcebergSchema s) =>
        s with { Struct = new IcebergStruct([.. s.Fields.Where(static f => f.Type is not IcebergPrimitive { Kind: PrimitiveKind.Unknown })]) };

    private static string Render(OrcType[] types) => string.Join('\n', types.Select(static (t, i) =>
        $"{i} {t.Kind} [{string.Join(',', t.Subtypes)}] [{string.Join(',', t.FieldNames)}]"
        + (t.Kind == OrcTypeKind.Decimal ? $" ({t.Precision},{t.Scale})" : "")
        + $" {{{string.Join(", ", t.Attributes.Where(static a => a.Key != "iceberg.required").OrderBy(static a => a.Key, StringComparer.Ordinal).Select(static a => $"{a.Key}={a.Value}"))}}}"));
}
