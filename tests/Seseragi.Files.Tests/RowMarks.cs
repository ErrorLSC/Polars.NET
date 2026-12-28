using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Filters;

namespace Seseragi.Files.Tests;

/// <summary>A test of rows for readers (<see cref="IRowTest"/>): keeps the rows whose values, as text, are kept, and counts the rows it is asked about.</summary>
/// <param name="schema">The columns' types; a column it does not have is asked for as an Int64.</param>
internal sealed class RowMarks(Schema schema, string[] columns, Func<string?[], bool> kept) : IRowTest
{
    public long Asked;

    public bool Stopped { get; init; }

    public long StopsAfter { get; init; } = long.MaxValue;

    public IReadOnlyList<string> Columns => columns;

    public IReadOnlyList<IArrowType> Types { get; init; } = [.. columns.Select(c => schema.GetFieldByName(c)?.DataType ?? Int64Type.Default)];

    public bool Asks => !Stopped && Interlocked.Read(ref Asked) < StopsAfter;

    public void Keep(ReadOnlySpan<IArrowArray> arrays, int length, Span<ulong> keep)
    {
        Assert.Equal(Masks.Words(length), keep.Length);
        int before = Masks.Count(keep);
        Assert.InRange(before, 1, length); // (none past the last row)
        Interlocked.Add(ref Asked, before);
        IArrowArray[] given = [.. arrays];
        for (int i = 0; i < length; i++)
        {
            if ((keep[i >> 6] >> (i & 63) & 1) != 0 && !kept([.. given.Select(a => Value(a, i))])) keep[i >> 6] &= ~(1UL << (i & 63));
        }
    }

    public static string? Value(IArrowArray array, int i) => array switch
    {
        Int32Array a => a.GetValue(i)?.ToString(),
        Int64Array a => a.GetValue(i)?.ToString(),
        StringViewArray a => a.GetString(i),
        StringArray a => a.GetString(i),
        Date32Array a => a.GetDateOnly(i)?.ToString("yyyy-MM-dd"),
        DoubleArray a => a.GetValue(i)?.ToString(CultureInfo.InvariantCulture),
        _ => throw new NotSupportedException(array.GetType().Name),
    };

    /// <summary>The rows of batches, none of them empty, each disposed.</summary>
    public static List<string?[]> Rows(IEnumerable<RecordBatch> batches)
    {
        List<string?[]> rows = [];
        foreach (RecordBatch batch in batches)
        {
            using (batch)
            {
                Assert.NotEqual(0, batch.Length); // (a batch no row is left of is not given)
                for (int r = 0; r < batch.Length; r++) rows.Add([.. batch.Arrays.Select(a => Value(a, r))]);
            }
        }
        return rows;
    }
}
