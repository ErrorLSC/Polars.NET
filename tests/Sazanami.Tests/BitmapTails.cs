using Apache.Arrow;
using Apache.Arrow.Types;

namespace Sazanami.Tests;

/// <summary>
/// The bits past an array's last row in its bitmaps (validity, and a boolean array's values) are clear: kernels that
/// take their output buffers uninitialized (the pool poisons them here, see <see cref="Poisoned"/>) must clear them.
/// </summary>
internal static class BitmapTails
{
    public static void AssertClear(IArrowArray array, string where = "")
    {
        ArrayData data = array.Data;
        if (data.Offset != 0) return; // a slice: its bits past the end are another array's
        if (data.Buffers.Length > 0) Check(data.Buffers[0], data.Length, $"{where} validity");
        if (data.DataType is BooleanType) Check(data.Buffers[1], data.Length, $"{where} values");
    }

    private static void Check(ArrowBuffer buffer, int length, string what)
    {
        ReadOnlySpan<byte> bytes = buffer.Span;
        if (bytes.IsEmpty) return;
        for (long bit = length; bit < (long)bytes.Length * 8; bit++)
            Assert.True((bytes[(int)(bit >> 3)] >> (int)(bit & 7) & 1) == 0, $"{what}: bit {bit} past the last row ({length}) is set");
    }
}
