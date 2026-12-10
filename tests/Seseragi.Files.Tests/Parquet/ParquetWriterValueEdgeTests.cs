using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Parquet;
using static Seseragi.Files.Tests.Parquet.ParquetWriteData;
using static Seseragi.Files.Tests.TestBatches;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// Values at the edges of what their stored type holds: decimals at their precision's bounds, times scaled past their
/// range, and dictionary entries no row holds (converted with the dictionary, refused only where a row holds them).
/// </summary>
public sealed class ParquetWriterValueEdgeTests
{
    private static byte[] Write(RecordBatch batch, ParquetWriteOptions? options = null)
    {
        using var memory = new MemoryStream();
        ParquetWriter.Write(memory, batch.Schema, [batch], options);
        return memory.ToArray();
    }

    private static List<string> ReadColumn(byte[] file)
    {
        using ParquetFile parquet = ParquetFile.Open(file.AsMemory());
        using ParquetReader reader = parquet.OpenReader();
        List<RecordBatch> batches = [.. reader.ReadBatches()];
        try
        {
            return Columns(batches, 1)[0];
        }
        finally
        {
            foreach (RecordBatch b in batches) b.Dispose();
        }
    }

    [Theory]
    [InlineData(19)]
    [InlineData(20)]
    [InlineData(37)]
    [InlineData(38)]
    public void Decimal128_AtItsPrecisionsBounds_IsKept_AndOnePastThemRefused(int precision)
    {
        Int128 largest = Int128.Parse(new string('9', precision));
        var type = new Decimal128Type(precision, 2);
        RecordBatch kept = Batch(("d", Fixed(type, [(Int128?)largest, -largest, 0, null]), true));
        Assert.Equal(Canonical(kept.Column(0)), ReadColumn(Write(kept)));
        foreach (Int128 beyond in (Int128[])[largest + 1, -largest - 1])
        {
            RecordBatch wide = Batch(("d", Fixed(type, [(Int128?)1, beyond]), true));
            Assert.Contains("more digits than its precision", Assert.Throws<NotSupportedException>(() => Write(wide)).Message);
        }
        // A null row's bytes are not looked at.
        var nullSlot = new RecordBatch(kept.Schema, [new Decimal128Array(new ArrayData(type, 2, 1, 0,
            [Validity([true, false]), new ArrowBuffer(System.Runtime.InteropServices.MemoryMarshal.AsBytes((Int128[])[1, largest + 1]).ToArray())]))], 2);
        Assert.Equal(Canonical(nullSlot.Column(0)), ReadColumn(Write(nullSlot)));
    }

    [Theory]
    [InlineData(39)]
    [InlineData(60)]
    [InlineData(76)]
    public void Decimal256_AtItsPrecisionsBounds_IsKept_AndOnePastThemRefused(int precision)
    {
        BigInteger largest = BigInteger.Pow(10, precision) - 1;
        var type = new Decimal256Type(precision, 0);
        RecordBatch kept = Batch(("d", Fixed(type, [(Int256?)To256(largest), To256(-largest), To256(0), null]), true));
        Assert.Equal(Canonical(kept.Column(0)), ReadColumn(Write(kept)));
        foreach (BigInteger beyond in (BigInteger[])[largest + 1, -largest - 1])
        {
            RecordBatch wide = Batch(("d", Fixed(type, [(Int256?)To256(1), To256(beyond)]), true));
            Assert.Contains("more digits than its precision", Assert.Throws<NotSupportedException>(() => Write(wide)).Message);
        }
        // The most negative 256-bit value, its own negation.
        RecordBatch least = Batch(("d", Fixed(type, [(Int256?)To256(-BigInteger.Pow(2, 255))]), true));
        Assert.Contains("more digits than its precision", Assert.Throws<NotSupportedException>(() => Write(least)).Message);
    }

    public sealed record Wide(Int128 Signed, UInt128 Unsigned);

    [Fact]
    public void WideIntegers_OfThirtyEightDigits_AreKept_AndWiderRefused()
    {
        Int128 largest = Int128.Parse(new string('9', 38));
        using (var memory = new MemoryStream())
        {
            ParquetWriter.WriteRows(memory, [new Wide(largest, (UInt128)largest), new Wide(-largest, 0)]);
            using ParquetFile file = ParquetFile.Open(memory.ToArray().AsMemory());
            using ParquetReader<Wide> reader = file.OpenReader<Wide>();
            Assert.Equal([new Wide(largest, (UInt128)largest), new Wide(-largest, 0)], reader.ReadRows().ToList());
        }
        foreach (Wide row in (Wide[])[new(largest + 1, 0), new(-largest - 1, 0), new(0, (UInt128)largest + 1), new(0, UInt128.MaxValue)])
        {
            using var memory = new MemoryStream();
            Assert.Contains("more than 38 digits", Assert.Throws<NotSupportedException>(() => ParquetWriter.WriteRows(memory, [row])).Message);
        }
    }

    [Fact]
    public void Times_BeyondTheirStoredRange_AreRefused()
    {
        var seconds = new Time32Type(TimeUnit.Second);
        RecordBatch fits = Batch(("t", Fixed(seconds, [(int?)86_399, 2_147_483, -2_147_483, null]), true));
        Assert.Equal(Canonical(fits.Column(0)), ReadColumn(Write(fits)));
        RecordBatch beyond = Batch(("t", Fixed(seconds, [(int?)5, 2_147_484]), true));
        Assert.Contains("(2147484 s) beyond the range of 32-bit milliseconds", Assert.Throws<NotSupportedException>(() => Write(beyond)).Message);

        var micros = new Time64Type(TimeUnit.Microsecond);
        var nanos = new ParquetWriteOptions { TimeOfDayUnit = TimeUnit.Nanosecond };
        RecordBatch fits64 = Batch(("t", Fixed(micros, [(long?)long.MaxValue / 1000, null]), true));
        Assert.Equal(Canonical(fits64.Column(0)), ReadColumn(Write(fits64, nanos)));
        RecordBatch beyond64 = Batch(("t", Fixed(micros, [(long?)long.MinValue / 1000 - 1]), true));
        Assert.Contains("beyond the range of 64-bit nanoseconds", Assert.Throws<NotSupportedException>(() => Write(beyond64, nanos)).Message);
    }

    public static TheoryData<string> DictionaryValues() => ["date64", "decimal", "timestamp"];

    /// <summary>
    /// A dictionary column's values are converted once per dictionary; an entry the stored type cannot hold refuses the
    /// write only where a row holds it.
    /// </summary>
    [Theory]
    [MemberData(nameof(DictionaryValues))]
    public void DictionaryEntries_NoRowHolds_AreNotRefused(string kind)
    {
        (IArrowArray values, string refusal, ParquetWriteOptions? options) = kind switch
        {
            "date64" => (Fixed(Date64Type.Default, [(long?)86_400_000, 1, 2 * 86_400_000L]), "whole day", null),
            "decimal" => (Fixed(new Decimal128Type(5, 1), [(Int128?)12, 10_000_000, 99_999]), "more digits than its precision", null),
            _ => (Fixed(new TimestampType(TimeUnit.Nanosecond, (string?)null), [(long?)3000, 1, 5000]), "cannot hold exactly",
                new ParquetWriteOptions { TimestampUnit = TimeUnit.Microsecond }),
        };
        var type = new DictionaryType(Int32Type.Default, values.Data.DataType, false);
        RecordBatch Rows(int?[] indices)
        {
            var schema = new Apache.Arrow.Schema([new Field("d", type, true)], null);
            return new RecordBatch(schema, [new DictionaryArray(type, Fixed(Int32Type.Default, indices), values)], indices.Length);
        }

        RecordBatch good = Rows([0, 2, null, 0, 2]); // entry 1 held by no row
        Assert.Equal(Canonical(good.Column(0)), ReadColumn(Write(good, options)));
        RecordBatch held = Rows([0, 2, 1]);
        Assert.Contains(refusal, Assert.Throws<NotSupportedException>(() => Write(held, options)).Message);
    }

    /// <summary>
    /// Batches of one file with dictionaries of their own: each converted for its rows; a null row's index is not
    /// looked at (it may point anywhere).
    /// </summary>
    [Fact]
    public void Dictionaries_ChangingFromBatchToBatch_AreEachConverted_NullRowsIndicesIgnored()
    {
        var type = new DictionaryType(Int32Type.Default, Date64Type.Default, false);
        var schema = new Apache.Arrow.Schema([new Field("d", type, true)], null);
        RecordBatch Rows(long[] days, int[] indices, bool[] valid)
        {
            IArrowArray values = Fixed(Date64Type.Default, [.. days.Select(d => (long?)(d * 86_400_000))]);
            var indexData = new ArrayData(Int32Type.Default, indices.Length, valid.Count(v => !v), 0,
                [Validity(valid), new ArrowBuffer(System.Runtime.InteropServices.MemoryMarshal.AsBytes(indices.AsSpan()).ToArray())]);
            return new RecordBatch(schema, [new DictionaryArray(type, new Int32Array(indexData), values)], indices.Length);
        }

        RecordBatch first = Rows([10, 20], [0, 1, 999], [true, true, false]); // the null row's index out of range
        RecordBatch second = Rows([30, 40, 50], [2, 0, -5, 1], [true, true, false, true]);
        using var memory = new MemoryStream();
        ParquetWriter.Write(memory, schema, [first, second], new ParquetWriteOptions { MaxDegreeOfParallelism = 1 });
        Assert.Equal([.. Canonical(first.Column(0)), .. Canonical(second.Column(0))], ReadColumn(memory.ToArray()));
    }
}
