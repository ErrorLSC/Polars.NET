using System.Buffers.Binary;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Thrift;

namespace Polars.Config.Tests;

/// <summary>
/// VARIANT columns put together after export keep the batch memory's books: the struct's validity and metadata move
/// into the new column, the value and typed value read are freed, and a column whose second variant is refused
/// frees what its first one made (process-wide counters: serial).
/// </summary>
public class VariantMemoryTests
{
    private static string Fixture(string name) => Path.Combine(AppContext.BaseDirectory, "TestData", "parquet", "variant", name);

    /// <summary>The file with the groups at the dotted paths annotated VARIANT(1) (pyarrow writes no VARIANT).</summary>
    private static byte[] Annotate(byte[] file, params string[] paths)
    {
        int length = BinaryPrimitives.ReadInt32LittleEndian(file.AsSpan(file.Length - 8));
        FileMetaData meta = FileMetaData.Parse(file.AsSpan(file.Length - 8 - length, length));
        SchemaElement[] schema = [.. meta.Schema];
        int at = 1;
        for (int i = 0; i < (schema[0].NumChildren ?? 0); i++) Walk("");
        var thrift = new ThriftCompactWriter();
        new FileMetaData
        {
            Version = meta.Version, Schema = schema, NumRows = meta.NumRows, RowGroups = meta.RowGroups, KeyValueMetadata = meta.KeyValueMetadata,
            CreatedBy = meta.CreatedBy, ColumnOrders = meta.ColumnOrders,
        }.Write(thrift);
        byte[] footer = thrift.ToArray();
        return [.. file.AsSpan(0, file.Length - 8 - length), .. footer, .. BitConverter.GetBytes(footer.Length), .. "PAR1"u8];

        void Walk(string parent)
        {
            int index = at++;
            SchemaElement e = schema[index];
            string path = parent.Length == 0 ? e.Name : $"{parent}.{e.Name}";
            if (paths.Contains(path))
            {
                schema[index] = new SchemaElement
                {
                    Type = e.Type, TypeLength = e.TypeLength, Repetition = e.Repetition, Name = e.Name, NumChildren = e.NumChildren,
                    ConvertedType = e.ConvertedType, Scale = e.Scale, Precision = e.Precision, FieldId = e.FieldId,
                    LogicalType = new LogicalType(LogicalTypeKind.Variant) { SpecificationVersion = 1 },
                };
            }
            for (int c = 0; c < (e.NumChildren ?? 0); c++) Walk(path);
        }
    }

    private static int ReadAll(byte[] file, bool views, IReadOnlyList<VariantField>? fields = null)
    {
        using var parquet = ParquetFile.Open(file);
        using var reader = parquet.OpenReader(new ParquetReadOptions { ViewTypes = views, BatchSize = 2, VariantFields = fields });
        int rows = 0;
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch) rows += batch.Length;
        }
        return rows;
    }

    [Fact]
    public void PuttingVariantsTogether_LeavesNoBatchMemoryBehind()
    {
        byte[] nested = Annotate(File.ReadAllBytes(Fixture("nested_case-083.parquet")), "v", "s.w", "l.list.element", "m.key_value.value");
        byte[] pair = Annotate(File.ReadAllBytes(Fixture("nested_pair.parquet")), "p.ok", "p.bad");
        byte[] spark = File.ReadAllBytes(Fixture("spark_nested.parquet")), shredded = File.ReadAllBytes(Fixture("spark_shredded.parquet"));
        GC.Collect();
        GC.WaitForPendingFinalizers();
        long before = NativeBatchMemory.Live, owners = NativeMemoryOwner.Live;
        foreach (bool views in (bool[])[true, false])
        {
            Assert.Equal(4, ReadAll(nested, views));
            Assert.Equal(24, ReadAll(spark, views));
            Assert.Equal(1000, ReadAll(shredded, views));
            Assert.Equal(1000, ReadAll(shredded, views, [new VariantField("a", "o", "$.a", Apache.Arrow.Types.Int64Type.Default), new VariantField("w", "o", "$"),
                new VariantField("n", "v", "$.nested.deep"), new VariantField("t", "o", "$.t", Apache.Arrow.Types.StringType.Default)]));
            var error = Assert.Throws<ParquetFormatException>(() => ReadAll(pair, views));
            Assert.Contains("p.bad", error.Message);
        }
        // Measured before any collection: a buffer not disposed would be freed by its finalizer only.
        Assert.Equal(before, NativeBatchMemory.Live);
        Assert.Equal(owners, NativeMemoryOwner.Live);
    }
}
