using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// Iceberg's bucket transform (<see cref="IcebergBuckets"/>): the hash of every type as the spec gives it (Appendix
/// B), and the bucket of every source value of the corpus's bucketed tables as Spark and pyiceberg wrote it (each
/// data file's partition value against the buckets of its rows).
/// </summary>
public sealed class IcebergBucketTests
{
    private static long Micros(DateTimeOffset t) => (t.UtcTicks - DateTime.UnixEpoch.Ticks) / 10;

    [Fact]
    public void HashesAreTheSpecsValues()
    {
        Assert.Equal(2017239379, IcebergBuckets.Hash(34));                                     // int and long
        Assert.Equal(-500754589, IcebergBuckets.HashDecimal(1420));                            // 14.20
        Assert.Equal(-653330422, IcebergBuckets.Hash(new DateOnly(2017, 11, 16).DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber));
        Assert.Equal(-662762989, IcebergBuckets.Hash(new TimeOnly(22, 31, 8).Ticks / 10));     // micros from midnight
        var t = new DateTimeOffset(2017, 11, 16, 22, 31, 8, TimeSpan.Zero);
        Assert.Equal(-2047944441, IcebergBuckets.Hash(Micros(t)));
        Assert.Equal(-1207196810, IcebergBuckets.Hash(Micros(t) + 1));
        Assert.Equal(-2047944441, IcebergBuckets.Hash(Micros(new DateTimeOffset(2017, 11, 16, 14, 31, 8, TimeSpan.FromHours(-8)))));
        Assert.Equal(-1207196810, IcebergBuckets.HashNanos(Micros(t) * 1000 + 1001));          // ns floored to micros
        Assert.Equal(1210000089, IcebergBuckets.Hash("iceberg"u8));
        Assert.Equal(1488055340, IcebergBuckets.Hash(Convert.FromHexString("F79C3E09677C4BBDA4793F349CB785E7")));
        Assert.Equal(-188683207, IcebergBuckets.Hash([0x00, 0x01, 0x02, 0x03]));
    }

    [Fact]
    public void ArraysBucketEveryValueAsItsHashDoes_NullsStayNull()
    {
        var random = new Random(5);
        long?[] longs = [.. Enumerable.Range(0, 300).Select(i => i % 13 == 0 ? null : (long?)random.NextInt64(-5_000_000_000_000_000, 5_000_000_000_000_000))];
        string?[] strings = [.. Enumerable.Range(0, 300).Select(i => i % 11 == 0 ? null : $"customer_{random.Next(100_000)}{(i % 3 == 0 ? "é字" : "")}")];

        // Integers, dates and timestamps by their count; nanoseconds floored to microseconds.
        var intBuilder = new Int32Array.Builder();
        var longBuilder = new Int64Array.Builder();
        foreach (long? v in longs)
        {
            if (v is long l)
            {
                intBuilder.Append((int)(l % 1_000_000));
                longBuilder.Append(l);
            }
            else
            {
                intBuilder.AppendNull();
                longBuilder.AppendNull();
            }
        }
        using Int32Array ints = intBuilder.Build(PooledArrowAllocator.Instance);
        Same(ints, IcebergPrimitive.Int, 7, i => IcebergBuckets.Hash(ints.GetValue(i)!.Value));
        using Int64Array wide = longBuilder.Build(PooledArrowAllocator.Instance);
        Same(wide, IcebergPrimitive.Long, 7, i => IcebergBuckets.Hash(longs[i]!.Value));
        using TimestampArray nanos = Timestamps(TimeUnit.Nanosecond);
        Same(nanos, IcebergPrimitive.TimestampNs, 16, i => IcebergBuckets.HashNanos(nanos.Values[i]));
        using TimestampArray micros = Timestamps(TimeUnit.Microsecond);
        Same(micros, IcebergPrimitive.TimestampTz, 16, i => IcebergBuckets.Hash(micros.Values[i]));
        // Decimals by their unscaled value.
        var decimals = new Decimal128Array.Builder(new Decimal128Type(20, 2));
        foreach (long? v in longs)
        {
            if (v is long l) decimals.Append(l / 1000 / 100m);
            else decimals.AppendNull();
        }
        using Decimal128Array dec = decimals.Build(PooledArrowAllocator.Instance);
        Same(dec, new IcebergPrimitive(PrimitiveKind.Decimal, 20, 2), 5, i => IcebergBuckets.HashDecimal(longs[i]!.Value / 1000));
        // Strings by their UTF-8, whatever their layout; binary and fixed values by their bytes.
        using StringArray plain = new StringArray.Builder().AppendRange(strings).Build(PooledArrowAllocator.Instance);
        using LargeStringArray large = new LargeStringArray.Builder().AppendRange(strings).Build(PooledArrowAllocator.Instance);
        var viewBuilder = new StringViewArray.Builder();
        foreach (string? v in strings)
        {
            if (v is null) viewBuilder.AppendNull();
            else viewBuilder.Append(v);
        }
        using StringViewArray views = viewBuilder.Build(PooledArrowAllocator.Instance);
        foreach (IArrowArray layout in (IArrowArray[])[plain, large, views])
            Same(layout, IcebergPrimitive.String, 16, i => IcebergBuckets.Hash(System.Text.Encoding.UTF8.GetBytes(strings[i]!)));
        Same(plain, IcebergPrimitive.Binary, 3, i => IcebergBuckets.Hash(System.Text.Encoding.UTF8.GetBytes(strings[i]!)));

        // A slice: from where it is cut.
        using IArrowArray slice = wide.Slice(5, 100);
        using Int32Array sliced = IcebergBuckets.Of(slice, IcebergPrimitive.Long, 7);
        using Int32Array whole = IcebergBuckets.Of(wide, IcebergPrimitive.Long, 7);
        Assert.Equal(whole.ToArray().Skip(5).Take(100), sliced.ToArray());

        // Instants over decades around the epoch, to the tick (100 ns): before the epoch, nanoseconds floor to the microsecond.
        TimestampArray Timestamps(TimeUnit unit)
        {
            var b = new TimestampArray.Builder(unit, "UTC");
            foreach (long? v in longs)
            {
                if (v is long l) b.Append(DateTimeOffset.UnixEpoch.AddTicks(l / 1000 + 3));
                else b.AppendNull();
            }
            return b.Build(PooledArrowAllocator.Instance);
        }

        static void Same(IArrowArray values, IcebergPrimitive type, int n, Func<int, int> hash)
        {
            using Int32Array buckets = IcebergBuckets.Of(values, type, n);
            Assert.Equal(values.Length, buckets.Length);
            for (int i = 0; i < values.Length; i++)
                Assert.Equal(values.IsNull(i) ? null : IcebergBuckets.Of(hash(i), n), buckets.GetValue(i));
        }
    }

    [Fact]
    public void UuidsHashTheirBytes_AlsoWhenGivenAsText()
    {
        // The spec's uuid (Appendix B: 1488055340), as 16 bytes and as text in either case.
        byte[] bytes = Convert.FromHexString("F79C3E09677C4BBDA4793F349CB785E7");
        using BinaryArray given = new BinaryArray.Builder().Append(bytes.AsSpan()).Build(PooledArrowAllocator.Instance);
        using StringArray texts = new StringArray.Builder().AppendRange(["f79c3e09-677c-4bbd-a479-3f349cb785e7", "F79C3E09-677C-4BBD-A479-3F349CB785E7"]).Build(PooledArrowAllocator.Instance);
        int expected = IcebergBuckets.Of(1488055340, 16);
        using (Int32Array b = IcebergBuckets.Of(given, IcebergPrimitive.Uuid, 16)) Assert.Equal([expected], b.ToArray());
        using (Int32Array b = IcebergBuckets.Of(texts, IcebergPrimitive.Uuid, 16)) Assert.Equal([expected, expected], b.ToArray());
        using StringArray bad = new StringArray.Builder().Append("f79c3e09-677c-4bbd-a479-3f349cb785e").Build(PooledArrowAllocator.Instance);
        Assert.Contains("is not a uuid", Assert.Throws<IcebergException>(() => IcebergBuckets.Of(bad, IcebergPrimitive.Uuid, 16)).Message);
    }

    [Fact]
    public void DecimalsHashTheirFewestBytesAndNanosFloor()
    {
        Assert.Equal(IcebergBuckets.Hash([0xFF]), IcebergBuckets.HashDecimal(-1));
        Assert.Equal(IcebergBuckets.Hash([0x00]), IcebergBuckets.HashDecimal(0));
        Assert.Equal(IcebergBuckets.Hash([0x7F]), IcebergBuckets.HashDecimal(127));
        Assert.Equal(IcebergBuckets.Hash([0x00, 0x80]), IcebergBuckets.HashDecimal(128));
        Assert.Equal(IcebergBuckets.Hash([0xFF, 0x7F]), IcebergBuckets.HashDecimal(-129));
        Assert.Equal(IcebergBuckets.Hash([0x80]), IcebergBuckets.HashDecimal(-128));
        Assert.Equal(IcebergBuckets.Hash(-1), IcebergBuckets.HashNanos(-1));
        Assert.Equal(IcebergBuckets.Hash(-1), IcebergBuckets.HashNanos(-1000));
        Assert.Equal(IcebergBuckets.Hash(0), IcebergBuckets.HashNanos(999));
        Assert.Equal(3, IcebergBuckets.Of(-1, 4)); // the sign bit dropped: int.MaxValue % 4
    }

    public static TheoryData<string> Bucketed => ["part_bucket_v1", "part_bucket_v2", "py_v2", "del_evolved_v2"];

    [Theory]
    [MemberData(nameof(Bucketed))]
    public void EveryRowIsInTheBucketItsFileSays(string table)
    {
        TableMetadata m = MetadataFiles.Load(IcebergCorpus.Storage(table), IcebergCorpus.MetadataFile(table)).Metadata;
        TableScan scan = TableScan.Plan(IcebergCorpus.Storage(table), m);
        var store = new LocalFileStore();
        int checkedFields = 0;
        using ScanFiles files = scan.DatasetFiles(store, IcebergCorpus.Map);
        foreach (ScanTask task in scan.Tasks)
        {
            PartitionSpec spec = m.Spec(task.File.SpecId);
            for (int i = 0; i < spec.Fields.Count; i++)
            {
                PartitionField field = spec.Fields[i];
                if (field.Transform.Kind != TransformKind.Bucket || task.File.Partition[i] is not int bucket) continue;
                IcebergField? source = scan.Schema.Fields.FirstOrDefault(f => f.Id == field.SourceId);
                if (source is null) continue;
                // The file read alone, without deletes (every row it holds).
                using var dataset = ParquetDataset.Open([new ParquetDatasetFile(IcebergCorpus.Map(task.File.FilePath), task.File.FileSizeInBytes)], scan.DatasetOptions(store));
                using var reader = dataset.OpenReader(TableScan.ReadOptions(new ParquetReadOptions { Columns = [source.Name], ViewTypes = false }));
                foreach (RecordBatch batch in reader.ReadBatches())
                {
                    using (batch)
                    {
                        IArrowArray column = batch.Column(0);
                        for (int r = 0; r < batch.Length; r++)
                        {
                            if (column.IsNull(r)) continue;
                            Assert.Equal(bucket, IcebergBuckets.Of(Hash(column, r, (IcebergPrimitive)source.Type), field.Transform.Parameter));
                            checkedFields++;
                        }
                    }
                }
            }
        }
        Assert.True(checkedFields > 0, $"{table}: no bucketed value checked");
    }

    private static int Hash(IArrowArray column, int row, IcebergPrimitive type) => column switch
    {
        Int32Array a => IcebergBuckets.Hash(a.GetValue(row)!.Value),
        Int64Array a => IcebergBuckets.Hash(a.GetValue(row)!.Value),
        Date32Array a => IcebergBuckets.Hash(a.Values[row]),
        TimestampArray a when type.Kind is PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs => IcebergBuckets.HashNanos(a.Values[row]),
        TimestampArray a => IcebergBuckets.Hash(a.Values[row]),
        Decimal128Array a => IcebergBuckets.HashDecimal(System.Buffers.Binary.BinaryPrimitives.ReadInt128LittleEndian(a.ValueBuffer.Span.Slice((a.Offset + row) * 16, 16))),
        StringArray a => IcebergBuckets.Hash(a.GetBytes(row)),
        FixedSizeBinaryArray a => IcebergBuckets.Hash(a.GetBytes(row)),
        BinaryArray a => IcebergBuckets.Hash(a.GetBytes(row)),
        _ => throw new NotSupportedException(column.Data.DataType.Name),
    };
}

/// <summary>
/// The ranges partition values tell (<see cref="DataFileSkipping.Range"/>) on the corpus's tables as Spark and
/// pyiceberg wrote them: every identity, truncate and temporal field of every data file gives one, and every row of
/// the file has its source value in it.
/// </summary>
public sealed class IcebergPartitionRangeTests
{
    public static TheoryData<string> Partitioned => ["part_identity_v1", "part_identity_v2", "part_truncate_v1", "part_truncate_v2",
        "part_time_v1", "part_time_v2", "part_hours_v1", "part_hours_v2", "big_v2", "py_v1", "py_v2", "addfiles_part_v2",
        "del_evolved_v2", "eqdel_part_v2"];

    [Theory]
    [MemberData(nameof(Partitioned))]
    public void EveryRowIsInTheRangeOfItsFilesPartitionValues(string table)
    {
        TableMetadata m = MetadataFiles.Load(IcebergCorpus.Storage(table), IcebergCorpus.MetadataFile(table)).Metadata;
        TableScan scan = TableScan.Plan(IcebergCorpus.Storage(table), m);
        var store = new LocalFileStore();
        int ranges = 0, rows = 0;
        // Each file as the scan reads it: a column the file lacks (an identity partition column of files added
        // without it) holds the partition value.
        using ScanFiles files = scan.DatasetFiles(store, IcebergCorpus.Map);
        foreach (ScanTask task in scan.Tasks)
        {
            PartitionSpec spec = m.Spec(task.File.SpecId);
            for (int i = 0; i < spec.Fields.Count; i++)
            {
                PartitionField field = spec.Fields[i];
                if (field.Transform.Kind is not (TransformKind.Identity or TransformKind.Truncate or TransformKind.Year or TransformKind.Month
                    or TransformKind.Day or TransformKind.Hour)) continue;
                if (scan.Schema.Fields.FirstOrDefault(f => f.Id == field.SourceId) is not { Type: IcebergPrimitive type } source) continue;
                object? value = task.File.Partition[i];
                var range = DataFileSkipping.Range(value, field.Transform, type, task.File.RecordCount);
                Assert.True(range is not null, $"{table}: {field.Name} = {value} ({value?.GetType().Name}) of {type} tells no range");
                ranges++;
                using var dataset = ParquetDataset.Open(files.For([task]).Parquet, scan.DatasetOptions(store));
                using var reader = dataset.OpenReader(TableScan.ReadOptions(new ParquetReadOptions { Columns = [source.Name], ViewTypes = false }));
                foreach (RecordBatch batch in reader.ReadBatches())
                {
                    using (batch)
                    {
                        IArrowArray column = batch.Column(0);
                        for (int r = 0; r < batch.Length; r++)
                        {
                            rows++;
                            if (value is null)
                            {
                                Assert.True(column.IsNull(r), $"{table}: {field.Name} is null but row {r} holds a value");
                                continue;
                            }
                            Assert.False(column.IsNull(r), $"{table}: {field.Name} = {value} but row {r} is null");
                            if (value is double.NaN or float.NaN) continue;
                            Assert.True(Compare(column, r, type, range.Value.Min!) >= 0, $"{table}: row {r} below the range of {field.Name} = {value}");
                            if (range.Value.Max is { } max)
                                Assert.True(Compare(column, r, type, max) <= 0, $"{table}: row {r} above the range of {field.Name} = {value}");
                        }
                    }
                }
            }
        }
        Assert.True(ranges > 0 && rows > 0, $"{table}: nothing checked");
    }

    /// <summary>A row's value compared with a bound in the leaf's plain statistics bytes.</summary>
    private static int Compare(IArrowArray column, int row, IcebergPrimitive type, byte[] bound) => (column, type.Kind) switch
    {
        (Int32Array a, _) => a.GetValue(row)!.Value.CompareTo(System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(bound)),
        (Date32Array a, _) => a.Values[row].CompareTo(System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(bound)),
        (Int64Array a, _) => a.GetValue(row)!.Value.CompareTo(System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian(bound)),
        (TimestampArray a, _) => a.Values[row].CompareTo(System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian(bound)),
        (Time64Array a, _) => a.Values[row].CompareTo(System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian(bound)),
        (FloatArray a, _) => a.GetValue(row)!.Value.CompareTo(System.Buffers.Binary.BinaryPrimitives.ReadSingleLittleEndian(bound)),
        (DoubleArray a, _) => a.GetValue(row)!.Value.CompareTo(System.Buffers.Binary.BinaryPrimitives.ReadDoubleLittleEndian(bound)),
        (Decimal128Array a, _) => System.Buffers.Binary.BinaryPrimitives.ReadInt128LittleEndian(a.ValueBuffer.Span.Slice((a.Offset + row) * 16, 16))
            .CompareTo(System.Buffers.Binary.BinaryPrimitives.ReadInt128BigEndian(bound)),
        (StringArray a, _) => Math.Sign(a.GetBytes(row).SequenceCompareTo(bound)),
        (FixedSizeBinaryArray a, _) => Math.Sign(a.GetBytes(row).SequenceCompareTo(bound)),
        (BinaryArray a, _) => Math.Sign(a.GetBytes(row).SequenceCompareTo(bound)),
        (BooleanArray a, _) => (a.GetValue(row)!.Value ? 1 : 0).CompareTo(bound[0]),
        _ => throw new NotSupportedException($"{column.Data.DataType.Name} of {type}"),
    };
}

/// <summary>
/// The partition keys the writer computes (<see cref="PartitionKeys"/>) on the corpus's partitioned tables as Spark and
/// pyiceberg wrote them: for every row of every data file, every field's key is the value the file's manifest entry
/// holds (identity, bucket, truncate, year, month, day, hour).
/// </summary>
public sealed class IcebergPartitionKeyTests
{
    public static TheoryData<string> Partitioned => ["part_identity_v1", "part_identity_v2", "part_truncate_v1", "part_truncate_v2",
        "part_time_v1", "part_time_v2", "part_hours_v1", "part_hours_v2", "part_bucket_v1", "part_bucket_v2", "big_v2", "py_v1", "py_v2",
        "eqdel_part_v2"];

    [Theory]
    [MemberData(nameof(Partitioned))]
    public void Every_rows_keys_are_its_files_partition_values(string table)
    {
        TableMetadata m = MetadataFiles.Load(IcebergCorpus.Storage(table), IcebergCorpus.MetadataFile(table)).Metadata;
        TableScan scan = TableScan.Plan(IcebergCorpus.Storage(table), m);
        var store = new LocalFileStore();
        int rows = 0;
        foreach (ScanTask task in scan.Tasks)
        {
            var keys = new PartitionKeys(m.Spec(task.File.SpecId), scan.Schema);
            using var dataset = ParquetDataset.Open([new ParquetDatasetFile(IcebergCorpus.Map(task.File.FilePath), task.File.FileSizeInBytes)], scan.DatasetOptions(store));
            using var reader = dataset.OpenReader(TableScan.ReadOptions(new ParquetReadOptions { ViewTypes = false }));
            string expected = Render(task.File.Partition);
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                using (batch)
                {
                    IArrowArray[] computed = keys.Compute(batch);
                    try
                    {
                        for (int r = 0; r < batch.Length; r++, rows++)
                            Assert.True(expected == Render(keys.Values(computed, r)), $"{table} {task.File.FilePath} row {r}: {Render(keys.Values(computed, r))}, the file says {expected}");
                    }
                    finally
                    {
                        foreach (IArrowArray key in computed) key.Dispose();
                    }
                }
            }
        }
        Assert.True(rows > 0, $"{table}: no row checked");
    }

    /// <summary>Partition values by their single-value bytes (floats by their bits), nulls apart.</summary>
    private static string Render(object?[] values) => string.Join(" | ", values.Select(v => v switch
    {
        null => "null",
        float f => $"f:{BitConverter.SingleToInt32Bits(f):X8}",
        double d => $"d:{BitConverter.DoubleToInt64Bits(d):X16}",
        _ => $"{v.GetType().Name}:{Convert.ToHexString(Kaminari.Seseragi.Lakehouse.Iceberg.Writing.PartitionSummaries.SingleValue(v))}",
    }));
}
