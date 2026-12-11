using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;

namespace Sazanami.Tests;

/// <summary>
/// <see cref="ConstantArrays.Repeat"/> (a dataset's value of a file, repeated over its rows): every row the source's
/// row, nulls with zeroed values; written whole into buffers taken uninitialized (poisoned here, see
/// <see cref="Poisoned"/>).
/// </summary>
public class ConstantArraysTests
{
    public static TheoryData<string> Kinds => ["int32", "int64", "decimal", "true", "false"];

    private static IArrowArray Source(string kind) => kind switch
    {
        // The null row holds 99 under its cleared bit: a null repeated must not copy it.
        "int32" => new Int32Array(new ArrowBuffer((byte[])[.. BitConverter.GetBytes(-7), .. BitConverter.GetBytes(99), .. BitConverter.GetBytes(42)]),
            new ArrowBuffer((byte[])[0b101]), 3, 1, 0),
        "int64" => new Int64Array.Builder().Append(long.MinValue).AppendNull().Append(1L << 40).Build(PooledArrowAllocator.Instance),
        "decimal" => new Decimal128Array.Builder(new Decimal128Type(20, 3)).Append(-12.345m).AppendNull().Append(99999.001m).Build(PooledArrowAllocator.Instance),
        "true" => new BooleanArray.Builder().Append(true).AppendNull().Append(true).Build(PooledArrowAllocator.Instance),
        _ => new BooleanArray.Builder().Append(false).AppendNull().Append(false).Build(PooledArrowAllocator.Instance),
    };

    [Theory]
    [MemberData(nameof(Kinds))]
    public void Repeat_GivesTheRowOnEveryRow_AndNullsZeroed(string kind)
    {
        using IArrowArray source = Source(kind);
        foreach (int length in (int[])[0, 1, 7, 8, 9, 63, 64, 65, 1000, 4099])
        {
            foreach (int index in (int[])[0, 1, 2])
            {
                using IArrowArray repeated = ConstantArrays.Repeat(source, index, length);
                string where = $"{kind} row {index} x {length}";
                Assert.Equal(length, repeated.Length);
                Assert.Equal(source.IsNull(index) ? length : 0, repeated.NullCount);
                for (int i = 0; i < length; i++) Assert.True(Same(source, index, repeated, i), $"{where}: row {i}");
                BitmapTails.AssertClear(repeated, where);
                // A null's value slots are zero (not the pool's leftovers).
                if (source.IsNull(index) && length > 0)
                {
                    ReadOnlySpan<byte> values = repeated.Data.Buffers[1].Span;
                    int bytes = kind is "true" or "false" ? (length + 7) / 8 : length * ((FixedWidthType)repeated.Data.DataType).BitWidth / 8;
                    Assert.True(values[..bytes].IndexOfAnyExcept((byte)0) < 0, $"{where}: a null's values");
                }
            }
        }
    }

    private static bool Same(IArrowArray source, int index, IArrowArray repeated, int i) => (source, repeated) switch
    {
        _ when source.IsNull(index) => repeated.IsNull(i),
        (Int32Array a, Int32Array b) => a.GetValue(index) == b.GetValue(i),
        (Int64Array a, Int64Array b) => a.GetValue(index) == b.GetValue(i),
        (Decimal128Array a, Decimal128Array b) => a.GetValue(index) == b.GetValue(i),
        (BooleanArray a, BooleanArray b) => a.GetValue(index) == b.GetValue(i),
        _ => throw new InvalidOperationException(source.GetType().Name),
    };
}
