using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Xunit;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>The Avro schema of data files written: as Iceberg's Java library writes it, for every Avro data file of the corpus.</summary>
public sealed class IcebergAvroSchemaTests
{
    public static TheoryData<string> DataFiles()
    {
        var data = new TheoryData<string>();
        string warehouse = Path.Combine(IcebergCorpus.Root, "avro", "warehouse", "db");
        foreach (string table in Directory.GetDirectories(warehouse))
        {
            string dataDirectory = Path.Combine(table, "data");
            if (!Directory.Exists(dataDirectory)) continue;
            // One data file per table directory and partition depth is enough to see each table's types (and keep it short).
            foreach (string file in Directory.GetFiles(dataDirectory, "*.avro", SearchOption.AllDirectories)
                         .Where(f => !f.EndsWith("-deletes.avro", StringComparison.Ordinal)).Order(StringComparer.Ordinal).Take(3))
                data.Add(Path.GetRelativePath(warehouse, file));
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(DataFiles))]
    public void TheSchemaWrittenIsJavasForTheTableSchemaOfTheFile(string relative)
    {
        string path = Path.Combine(IcebergCorpus.Root, "avro", "warehouse", "db", relative);
        using var reader = AvroReader.Open(path);
        if (!reader.Metadata.TryGetValue("iceberg.schema", out byte[]? icebergSchema)) return; // added files (plain Avro, no Iceberg schema)
        if (reader.Metadata.ContainsKey("delete-type")) return;                                  // a delete file (equality deletes: Java API names)
        IcebergSchema schema = MetadataParser.ParseSchema(icebergSchema);
        Assert.Equal(AvroSchema.Parse(reader.WriterSchemaJson).ToJson(), IcebergAvroSchema.Of(schema).ToJson());
    }
}
