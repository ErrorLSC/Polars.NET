using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Kernels;

namespace Sazanami.Tests;

/// <summary>The order keys of Guids compare bytewise as the Guids do, and are their own inverse.</summary>
public class GuidOrderTests
{
    private static IArrowArray Column(Guid?[] guids)
    {
        using NativeBinaryViewBuilder builder = new(BinaryViewType.Default);
        foreach (Guid? guid in guids)
        {
            if (guid is { } value) builder.Append(value.ToByteArray());
            else builder.AppendNull();
        }
        return builder.ExportArray();
    }

    [Fact]
    public void Keys_order_as_the_guids_and_turn_back_into_them()
    {
        var random = new Random(3);
        Guid?[] guids = [null, Guid.Empty, Guid.AllBitsSet, Guid.Parse("00112233-4455-6677-8899-aabbccddeeff"), .. Enumerable.Range(0, 200).Select(i => i % 11 == 0 ? (Guid?)null : Random(random))];
        using var column = Column(guids);
        using var keys = (BinaryViewArray)GuidOrder.Keys(column);
        using var back = (BinaryViewArray)GuidOrder.Keys(keys);

        Assert.Equal(guids.Length, keys.Length);
        for (int i = 0; i < guids.Length; i++)
        {
            Assert.Equal(guids[i] is null, keys.IsNull(i));
            Assert.Equal(guids[i], back.IsNull(i) ? null : new Guid(back.GetBytes(i)));
            for (int j = 0; j < i; j++)
            {
                if (guids[i] is not { } a || guids[j] is not { } b) continue;
                Assert.Equal(Math.Sign(a.CompareTo(b)), Math.Sign(keys.GetBytes(i).SequenceCompareTo(keys.GetBytes(j))));
            }
        }

        static Guid Random(Random random)
        {
            Span<byte> bytes = stackalloc byte[16];
            random.NextBytes(bytes);
            return new(bytes);
        }
    }

    [Fact]
    public void Bytes_of_another_length_are_refused()
    {
        using NativeBinaryViewBuilder builder = new(BinaryViewType.Default);
        builder.Append("short"u8);
        using var column = builder.ExportArray();

        Assert.Contains("5 bytes", Assert.Throws<InvalidDataException>(() => GuidOrder.Keys(column)).Message);
    }
}
