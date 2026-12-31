using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Mapping;

namespace Inazuma.Tests;

/// <summary>A row with a column of most types the engine holds.</summary>
internal sealed record Row(int? I, long? L, short? S, uint? U, float? F, double? D, string? T, string? V, bool? B, DateOnly? Day, DateTime? At, decimal? M);

/// <summary>Rows as the engine's sources, and its results back as values.</summary>
internal static class Tables
{
    public static LogicalSchema Schema { get; } = LogicalSchemaOf();

    private static LogicalSchema LogicalSchemaOf()
    {
        using ArrowRowBuilder<Row> builder = new();
        using RecordBatch batch = builder.ExportBatch();
        return new MemoryBatchSource("rows", batch.Schema, []).Schema;
    }

    private static readonly string[] Texts = ["", "a", "ab", "b", "exactly 12 b", "thirteen byte", "a value too long for a view", "a value too long for a vieW", "ünïcode", "a\nlong value\nb", "\U0001F600 beyond"];

    public static Row Random(Random random, double nulls)
    {
        return new(
            Or<int>(() => random.Next(4) == 0 ? (random.Next(2) == 0 ? int.MinValue : int.MaxValue) : random.Next(-5, 6)),
            Or<long>(() => random.Next(4) == 0 ? (random.Next(2) == 0 ? long.MinValue : 1L << 40) : random.Next(-5, 6)),
            Or(() => (short)random.Next(-5, 6)),
            Or(() => random.Next(4) == 0 ? uint.MaxValue : (uint)random.Next(6)),
            Or(() => random.Next(6) switch { 0 => float.NaN, 1 => -0f, 2 => float.PositiveInfinity, var x => x / 2f }),
            Or(() => random.Next(6) switch { 0 => double.NaN, 1 => -0.0, 2 => 0.1, var x => x / 2.0 }),
            random.NextDouble() < nulls ? null : Texts[random.Next(Texts.Length)],
            random.NextDouble() < nulls ? null : Texts[random.Next(Texts.Length)],
            Or(() => random.Next(2) == 0),
            Or(() => new DateOnly(1969, 12, 28).AddDays(random.Next(8))),
            Or(() => DateTime.UnixEpoch.AddMicroseconds(random.Next(-3, 4))),
            Or(() => random.Next(-3, 4) / 2m));

        T? Or<T>(Func<T> value) where T : struct => random.NextDouble() < nulls ? null : value();
    }

    /// <summary>The rows as batches cut at random places, T as strings with offsets or as a dictionary at times, sliced at times.</summary>
    public static List<RecordBatch> Batches(Random random, Row[] rows)
    {
        List<RecordBatch> batches = [];
        for (int start = 0; start < rows.Length || batches.Count == 0;)
        {
            int count = Math.Min(rows.Length - start, random.Next(1, 700)), before = random.Next(3) == 0 ? random.Next(1, 70) : 0;
            using ArrowRowBuilder<Row> builder = new();
            Row[] padded = [.. Enumerable.Range(0, before).Select(_ => Random(random, 0.3)), .. rows.AsSpan(start, count)];
            builder.AppendRange(padded);
            using RecordBatch whole = builder.ExportBatch();
            IArrowArray[] columns = [.. Enumerable.Range(0, whole.ColumnCount).Select(whole.Column)];
            int text = whole.Schema.GetFieldIndex(nameof(Row.T));
            IArrowArray? other = random.Next(3) switch
            {
                0 => new RelayoutConversion(StringType.Default).Convert(columns[text]),
                1 => new DictionaryEncodeConversion(new DictionaryType(Int32Type.Default, StringType.Default, false), new RelayoutConversion(StringType.Default)).Convert(columns[text]),
                _ => null,
            };
            if (other is not null) columns[text] = other;
            batches.Add(ArrowBatches.SliceShared(whole.Schema, columns, before, count));
            other?.Dispose();
            start += count;
        }
        return batches;
    }

    /// <summary>The batch with the strings of <paramref name="names"/> laid out with 32-bit offsets (not as the views the row builder makes); it shares the batch's other columns.</summary>
    public static RecordBatch WithOffsets(RecordBatch batch, params string[] names)
    {
        IArrowArray[] columns = [.. batch.Arrays];
        List<IArrowArray> made = [];
        try
        {
            foreach (string name in names)
            {
                int at = batch.Schema.GetFieldIndex(name);
                made.Add(columns[at] = new RelayoutConversion(StringType.Default).Convert(columns[at]));
            }
            return ArrowBatches.SliceShared(batch.Schema, columns, 0, batch.Length);
        }
        finally
        {
            foreach (IArrowArray array in made) array.Dispose();
        }
    }

    /// <summary>
    /// Whether a column of <paramref name="result"/> is views made for it alone over the bytes of a column with offsets of
    /// <paramref name="source"/>: a piece of the source whose strings were laid out again, no row of it copied. (Rows that are
    /// copied may share those bytes too: their views are a built batch's, among its other buffers.)
    /// </summary>
    public static bool ViewsOver(RecordBatch result, List<RecordBatch> source) =>
        result.Arrays.Any(a => a.Data.DataType is StringViewType && a.Data.Buffers.Length == 3
            && !System.Runtime.InteropServices.MemoryMarshal.TryGetMemoryManager(a.Data.Buffers[1].Memory, out Kaminari.Sazanami.Arrow.Interop.NativeBufferMemory? _)
            && source.Any(b => b.Arrays.Any(s => s.Data.DataType is StringType && s.Data.Buffers[2].Memory.Equals(a.Data.Buffers[2].Memory))));

    /// <summary>The values of each row of a query's result, as the IR's literals hold them.</summary>
    public static List<object?[]> Run(LogicalPlan plan, IBatchSource source, EngineOptions? options = null, IReadOnlyCollection<int>? inOrder = null)
    {
        return Run(CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], options, inOrder), plan);
    }

    /// <summary>The rows of <paramref name="plan"/> as compiled, its columns checked to be the plan's.</summary>
    public static List<object?[]> Run(CompiledQuery query, LogicalPlan plan)
    {
        LogicalSchema schema = IrOps.InferSchema(plan);
        Assert.Equal(schema.Fields.Select(f => f.Name), query.Schema.FieldsList.Select(f => f.Name));
        using IBatchStream stream = query.Execute();
        return Rows(stream, schema);
    }

    /// <summary>All rows of a stream; with <paramref name="schema"/>, each batch's columns checked to be of its types.</summary>
    public static List<object?[]> Rows(IBatchStream stream, LogicalSchema? schema = null)
    {
        List<object?[]> rows = [];
        // Awaited or waited for, by turns.
        for (bool async = false; (async ? stream.ReadNextRecordBatchAsync().AsTask().GetAwaiter().GetResult() : stream.ReadNextRecordBatch()) is { } batch; async = !async)
        {
            using (batch)
            {
                Assert.True(batch.Length > 0);
                for (int c = 0; schema is not null && c < batch.ColumnCount; c++)
                    Assert.True(schema.Fields.ElementAt(c).DataType.Equals(LogicalType.NewArrow(batch.Column(c).Data.DataType)), $"{schema.Fields.ElementAt(c)} came as {batch.Column(c).Data.DataType.Name}");
                IArrowArray[] columns = [.. batch.Arrays];
                for (int i = 0; i < batch.Length; i++)
                {
                    object?[] row = new object?[columns.Length];
                    for (int c = 0; c < row.Length; c++) row[c] = Value(columns[c], i);
                    rows.Add(row);
                }
            }
        }
        return rows;
    }

    /// <summary>A value of a result's column, as the IR's literals hold it.</summary>
    public static object? Value(IArrowArray array, int i) => array.IsNull(i) ? null : array switch
    {
        BooleanArray a => a.GetValue(i),
        Int8Array a => a.GetValue(i),
        UInt8Array a => a.GetValue(i),
        Int16Array a => a.GetValue(i),
        UInt16Array a => a.GetValue(i),
        Int32Array a => a.GetValue(i),
        UInt32Array a => a.GetValue(i),
        Int64Array a => a.GetValue(i),
        UInt64Array a => a.GetValue(i),
        FloatArray a => a.GetValue(i),
        DoubleArray a => a.GetValue(i),
        Decimal128Array a => a.GetValue(i),
        Date32Array a => a.GetDateOnly(i),
        Time32Array or Time64Array => array.GetTimeOnly(i),
        // In ticks (100 ns): what is finer is cut off.
        DurationArray a => TimeSpan.FromTicks(((Apache.Arrow.Types.DurationType)a.Data.DataType).Unit switch
        {
            Apache.Arrow.Types.TimeUnit.Second => a.GetValue(i)!.Value * TimeSpan.TicksPerSecond,
            Apache.Arrow.Types.TimeUnit.Millisecond => a.GetValue(i)!.Value * TimeSpan.TicksPerMillisecond,
            Apache.Arrow.Types.TimeUnit.Microsecond => a.GetValue(i)!.Value * TimeSpan.TicksPerMicrosecond,
            _ => a.GetValue(i)!.Value / 100,
        }),
        TimestampArray a => DateTime.UnixEpoch.AddTicks(((Apache.Arrow.Types.TimestampType)a.Data.DataType).Unit switch
        {
            Apache.Arrow.Types.TimeUnit.Second => a.GetValue(i)!.Value * TimeSpan.TicksPerSecond,
            Apache.Arrow.Types.TimeUnit.Millisecond => a.GetValue(i)!.Value * TimeSpan.TicksPerMillisecond,
            Apache.Arrow.Types.TimeUnit.Microsecond => a.GetValue(i)!.Value * TimeSpan.TicksPerMicrosecond,
            _ => a.GetValue(i)!.Value / TimeSpan.NanosecondsPerTick,
        }),
        StringViewArray a => a.GetString(i),
        StringArray a => a.GetString(i),
        // A list: its items; a map: its entries, each a pair.
        ListArray a => (object?[])[.. Enumerable.Range(a.ValueOffsets[i], a.GetValueLength(i)).Select(j => Value(a.Values, j))],
        FixedSizeListArray { Data.DataType: Apache.Arrow.Types.FixedSizeListType { ListSize: var size } } a => (object?[])[.. Enumerable.Range((a.Offset + i) * size, size).Select(j => Value(a.Values, j))],
        StructArray a => (object?[])[.. a.Fields.Select(f => Value(f, i))],
        Apache.Arrow.Arrays.FixedSizeBinaryArray a => new Guid(a.GetBytes(i), bigEndian: true),
        _ => throw new NotSupportedException(array.Data.DataType.Name),
    };
}
