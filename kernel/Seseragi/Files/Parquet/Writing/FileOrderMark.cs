using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Ordering;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using SortKey = Kaminari.Sazanami.Ordering.SortKey;

namespace Kaminari.Seseragi.Files.Parquet.Writing;

/// <summary>
/// What a file says of the order of all its rows, beside what its row groups declare: Parquet's <c>sorting_columns</c> tell of the rows within a row group, and
/// where two of them meet at equal values of the first key nothing tells of the others. Written in the footer's key-value metadata under <see cref="Key"/>: the rows of the whole file come in
/// the order its row groups declare, there are so many of them, and the first and the last have these values of the keys, by which files are known to follow each other.
/// </summary>
/// <remarks>
/// Metadata outlives the file it was written for: pyarrow gives a file's to the table read from it, and writes it again with the rows in any order. So a mark is believed only where this
/// writer made the file (<c>created_by</c>, which others write their own name in) and the rows are as many as it says; and this writer writes none that is given to it.
/// </remarks>
/// <param name="First">The first row's values of the keys, a column each; null where the file does not tell them.</param>
/// <param name="Last">The last row's.</param>
internal sealed record FileOrderMark(RecordBatch? First, RecordBatch? Last)
{
    public const string Key = "kaminari.row_order";

    /// <summary>The most characters the values take: rows sorted by long texts tell none.</summary>
    private const int MostText = 16 * 1024;

    /// <summary>The mark of rows of which <paramref name="edges"/> kept the first and the last.</summary>
    public static KeyValue Of(long rows, RowEdges? edges)
    {
        string values = "";
        if (edges?.Batch() is { } batch)
        {
            using var buffer = new NativeByteBuffer(1024, pooled: true);
            var stream = new NativeByteBufferStream(buffer);
            IpcWriter.Write(stream, batch.Schema, [batch], new IpcWriteOptions { Format = IpcFormat.Stream, MaxDegreeOfParallelism = 1 });
            values = Convert.ToBase64String(buffer.Span[..(int)stream.Length]);
        }
        return new KeyValue(Key, string.Create(CultureInfo.InvariantCulture, $"1;{rows};{(values.Length <= MostText ? values : "")}"));
    }

    /// <summary>The mark of a footer, or null: there is none, or it is another file's.</summary>
    public static FileOrderMark? Read(FileMetaData meta)
    {
        if (KeyValue.Last(meta.KeyValueMetadata, Key) is not { } text || meta.CreatedBy?.StartsWith(ParquetWriter.Application, StringComparison.Ordinal) != true) return null;
        if (text.Split(';') is not ["1", var rows, var values] || !long.TryParse(rows, NumberStyles.None, CultureInfo.InvariantCulture, out long count) || count != meta.NumRows) return null;
        if (values.Length == 0) return new(null, null);
        try
        {
            using IpcStreamReader reader = IpcStreamReader.Open(new MemoryStream(Convert.FromBase64String(values)), new IpcReadOptions { MaxDegreeOfParallelism = 1 });
            return reader.ReadBatches().ToList() is [{ Length: 2 } batch] ? new(batch.Slice(0, 1), batch.Slice(1, 1)) : null;
        }
        catch (Exception e) when (e is FormatException or IOException or InvalidDataException or NotSupportedException or ArgumentException)
        {
            return null; // damaged: it says nothing
        }
    }

    /// <summary>
    /// How the last row of <paramref name="before"/> compares with the first of <paramref name="next"/> on the first <paramref name="keys"/> of the keys both are sorted by; null where one of them
    /// does not tell, or they hold a key in types that differ.
    /// </summary>
    public static int? Between(FileOrderMark? before, FileOrderMark? next, ReadOnlySpan<ParquetSortingColumn> keys)
    {
        if (before?.Last is not { } last || next?.First is not { } first || last.ColumnCount < keys.Length || first.ColumnCount < keys.Length) return null;
        var (x, y, order) = (new OrderColumn[keys.Length], new OrderColumn[keys.Length], new SortKey[keys.Length]);
        for (int k = 0; k < keys.Length; k++)
        {
            if (!ArrowTypes.SameType(last.Column(k).Data.DataType, first.Column(k).Data.DataType)) return null;
            (x[k], y[k], order[k]) = (new(last.Column(k)), new(first.Column(k)), new(keys[k].Descending, keys[k].NullsFirst));
        }
        return ArrowOrder.Compare(x, 0, y, 0, order, out _);
    }
}

/// <summary>The values of the sort keys in the first and the last row written, kept as the rows go by.</summary>
internal sealed class RowEdges : IDisposable
{
    private readonly (int Column, int[] Fields)[] _columns;
    private readonly OrderColumn[] _keys;
    private readonly IArrowType?[] _types;
    private readonly Kept _first, _last;

    private RowEdges((int, int[])[] columns)
    {
        _columns = columns;
        _keys = new OrderColumn[columns.Length];
        _types = new IArrowType?[columns.Length];
        (_first, _last) = (new(columns.Length), new(columns.Length));
    }

    /// <summary>Of rows sorted by <paramref name="keys"/> in batches of <paramref name="schema"/>; null where a key's values have no order here.</summary>
    public static RowEdges? Of(SortingKeys keys, Apache.Arrow.Schema schema) =>
        keys.Columns.All(key => ArrowOrder.KeyType(schema.FieldsList[key.Column].DataType, key.Fields) is { } type && ArrowOrder.CanOrder(type)) ? new(keys.Columns) : null;

    /// <summary>Rows <paramref name="start"/> .. +<paramref name="count"/> of a batch come behind those before.</summary>
    public void Add(RecordBatch batch, int start, int count)
    {
        if (count == 0) return;
        for (int k = 0; k < _keys.Length; k++) _keys[k] = new OrderColumn(batch.Column(_columns[k].Column), _columns[k].Fields);
        ArrowOrder.Column[] columns = ArrowOrder.Columns(_keys);
        if (_types[0] is null)
        {
            for (int k = 0; k < columns.Length; k++) _types[k] = columns[k].FieldType is DictionaryType d ? d.ValueType : columns[k].FieldType;
            _first.Keep(columns, start);
        }
        _last.Keep(columns, start + count - 1);
    }

    /// <summary>The first and the last row, a column for each key; null where no row was added.</summary>
    public RecordBatch? Batch()
    {
        if (_types[0] is null) return null;
        IArrowArray[] columns = [.. _types.Select((type, k) => ArrowOrder.OfKept(type!, _first[k], _last[k]))];
        return new RecordBatch(new Apache.Arrow.Schema([.. columns.Select(static (c, k) => new Field(k.ToString(CultureInfo.InvariantCulture), c.Data.DataType, true))], null), columns, 2);
    }

    public void Dispose()
    {
        _first.Dispose();
        _last.Dispose();
    }

    // One row's values of the keys.
    private sealed class Kept(int keys) : IDisposable
    {
        private readonly NativeArray<byte>[] _values = [.. Enumerable.Range(0, keys).Select(static _ => new NativeArray<byte>(16))];
        private readonly int[] _lengths = new int[keys]; // -1: null

        public byte[]? this[int key] => _lengths[key] < 0 ? null : _values[key].AsSpan(0, _lengths[key]).ToArray();

        public void Keep(ArrowOrder.Column[] columns, int row)
        {
            for (int k = 0; k < columns.Length; k++) _lengths[k] = columns[k].IsNull(row) ? -1 : columns[k].Keep(row, _values[k]);
        }

        public void Dispose()
        {
            foreach (NativeArray<byte> values in _values) values.Dispose();
        }
    }
}
