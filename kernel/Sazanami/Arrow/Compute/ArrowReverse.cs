using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Arrow.Compute;

/// <summary>
/// The rows of an Arrow array from the last to the first, as a new array over native memory of its own. What
/// <see cref="ArrowTake"/> gives for descending indices, without the indices where values lie side by side: numbers, bits, views
/// (their long values shared with the input) and dictionary indices are turned by vectors; strings with offsets, lists and maps go
/// by <see cref="ArrowTake"/>, whose types these are. The input is left as it is.
/// </summary>
internal static unsafe class ArrowReverse
{
    /// <summary>The rows of <paramref name="array"/>, last to first.</summary>
    /// <exception cref="NotSupportedException">A type without a native layout here (list views, unions, run-end encoded).</exception>
    public static IArrowArray Reverse(IArrowArray array)
    {
        ArrayData data = array.Data;
        if (data.DataType is NullType) return new NullArray(data.Length);
        var export = new NativeBatchExport();
        try
        {
            using NativeArray<int> scratch = new();
            return export.ImportArray(Build(export, data, scratch), data.DataType);
        }
        catch
        {
            export.FreeAll();
            throw;
        }
    }

    /// <summary>
    /// The rows of <paramref name="batch"/>, last to first, all into one batch's memory; values of 4, 8 and 16 bytes past the caches with
    /// <paramref name="pastCaches"/> (<see cref="NonTemporal"/>: for more than the caches hold, that no one reads right away).
    /// </summary>
    public static RecordBatch Reverse(RecordBatch batch, bool pastCaches = false)
    {
        var export = new NativeBatchExport();
        try
        {
            using NativeArray<int> scratch = new();
            var children = new nint[batch.ColumnCount];
            for (int c = 0; c < children.Length; c++) children[c] = (nint)Build(export, batch.Column(c).Data, scratch, pastCaches);
            return export.Import(export.NewArray(batch.Length, 0, [], children), batch.Schema);
        }
        catch
        {
            export.FreeAll();
            throw;
        }
    }

    /// <summary>
    /// The first <paramref name="most"/> rows of <paramref name="batch"/> with each run of rows turned round where it lies: a run begins at every row
    /// whose bit of <paramref name="starts"/> is set, and at the first one.
    /// </summary>
    /// <param name="batch">The rows; left as they are.</param>
    /// <param name="starts">A bit for each of them, those past the last one clear.</param>
    /// <param name="most">The most rows given.</param>
    /// <param name="shareViewData">As <see cref="ArrowTake"/>'s.</param>
    /// <param name="pastCaches">As <see cref="Reverse(RecordBatch, bool)"/>'s.</param>
    public static RecordBatch ReverseRuns(RecordBatch batch, ReadOnlySpan<ulong> starts, int most, bool? shareViewData = null, bool pastCaches = false)
    {
        int length = batch.Length, begin = 0;
        using NativeArray<int> scratch = new(length);
        Span<int> rows = scratch.AsSpan(0, length);
        for (int w = 0; w < starts.Length; w++)
        {
            for (ulong bits = starts[w]; bits != 0; bits &= bits - 1)
            {
                int next = (w << 6) + BitOperations.TrailingZeroCount(bits);
                Down(rows[begin..next], next);
                begin = next;
            }
        }
        Down(rows[begin..], length);
        return ArrowTake.Take(batch, rows[..Math.Min(most, length)], shareViewData, pastCaches: pastCaches);

        // The rows before `end`, the last first.
        static void Down(Span<int> rows, int end)
        {
            for (int i = 0; i < rows.Length; i++) rows[i] = end - 1 - i;
        }
    }

    /// <param name="export">The export that owns the arrays built.</param>
    /// <param name="data">The array turned.</param>
    /// <param name="scratch">Descending indices, made by the first array that needs them.</param>
    /// <param name="pastCaches">As <c>Reverse</c>'s.</param>
    private static NativeCArray* Build(NativeBatchExport export, ArrayData data, NativeArray<int> scratch, bool pastCaches = false)
    {
        int length = data.Length;
        int width = data.DataType switch
        {
            BooleanType or StructType => 0,
            DictionaryType { IndexType: IntegerType index } => index.BitWidth / 8,
            StringViewType or BinaryViewType => sizeof(Int128),
            FixedSizeBinaryType f => f.ByteWidth, // decimals too
            FixedWidthType f => f.BitWidth / 8,
            _ => -1,
        };
        if (length == 0 || width is not (0 or 1 or 2 or 4 or 8 or 16 or 32)) return Taken(export, data, scratch);

        nint validity = 0;
        long nulls = 0;
        if (data.NullCount != 0 && !data.Buffers[0].IsEmpty)
        {
            var bits = (ulong*)export.AllocateUninitialized(Masks.Words(length) * 8L);
            nulls = length - TurnBits(data.Buffers[0].Span, data.Offset, length, bits);
            if (nulls > 0) validity = (nint)bits;
        }
        switch (data.DataType)
        {
            case StructType s:
            {
                var children = new nint[s.Fields.Count];
                for (int c = 0; c < children.Length; c++) children[c] = (nint)Build(export, data.Children[c].Slice(data.Offset, length), scratch);
                return export.NewArray(length, nulls, [validity], children);
            }
            case BooleanType:
            {
                var bits = (ulong*)export.AllocateUninitialized(Masks.Words(length) * 8L);
                TurnBits(data.Buffers[1].Span, data.Offset, length, bits);
                return export.NewArray(length, nulls, [validity, (nint)bits], []);
            }
        }
        byte* values = (byte*)export.AllocateUninitialized((long)length * width);
        ReadOnlySpan<byte> source = data.Buffers[1].Span.Slice(checked(data.Offset * width), checked(length * width));
        switch (width)
        {
            case 4 when pastCaches: NonTemporal.CopyTurned(source, new Span<uint>(values, length)); break;
            case 8 when pastCaches: NonTemporal.CopyTurned(source, new Span<ulong>(values, length)); break;
            case 16 when pastCaches: NonTemporal.CopyTurned(source, new Span<Int128>(values, length)); break;
            case 1: Turn(source, (byte*)values); break;
            case 2: Turn(source.CastTo<ushort>(), (ushort*)values); break;
            case 4: Turn(source.CastTo<uint>(), (uint*)values); break;
            case 8: Turn(source.CastTo<ulong>(), (ulong*)values); break;
            case 16: Turn(source.CastTo<Int128>(), (Int128*)values); break;
            default: Turn(source.CastTo<Vector256<byte>>(), (Vector256<byte>*)values); break;
        }
        return data.DataType switch
        {
            DictionaryType => export.NewArray(length, nulls, [validity, (nint)values], [], ArrowFilter.Dictionary(export, data.Dictionary!)),
            StringViewType or BinaryViewType => ArrowFilter.ViewData(export, data, (Int128*)values, length, validity, nulls, share: true),
            _ => export.NewArray(length, nulls, [validity, (nint)values], []),
        };
    }

    private static NativeCArray* Taken(NativeBatchExport export, ArrayData data, NativeArray<int> scratch)
    {
        // It counts down to 0 over all its room: the last `length` of them are the rows from the last to the first.
        if (scratch.Capacity < data.Length)
        {
            scratch.Reserve(data.Length);
            Span<int> made = scratch.Span;
            for (int i = 0; i < made.Length; i++) made[i] = made.Length - 1 - i;
        }
        ReadOnlySpan<int> rows = scratch.AsSpan(scratch.Capacity - data.Length, data.Length);
        return ArrowTake.Build(export, data, rows, rows, nullRows: false, shareViewData: true);
    }

    /// <summary>Turns slots of <paramref name="width"/> bytes round where they lie.</summary>
    public static void InPlace(Span<byte> slots, int width)
    {
        switch (width)
        {
            case 1: slots.Reverse(); return;
            case 2: slots.CastTo<ushort>().Reverse(); return;
            case 4: slots.CastTo<uint>().Reverse(); return;
            case 8: slots.CastTo<ulong>().Reverse(); return;
            case 16: slots.CastTo<Int128>().Reverse(); return;
        }
        // Every byte of all slots, then those of each slot back.
        slots.Reverse();
        for (; !slots.IsEmpty; slots = slots[width..]) slots[..width].Reverse();
    }

    /// <summary>The values of <paramref name="source"/> last to first: four or two at a time where a vector's lanes can be told so, else one by one.</summary>
    private static void Turn<T>(ReadOnlySpan<T> source, T* target) where T : unmanaged
    {
        ref T from = ref MemoryMarshal.GetReference(source);
        nint i = 0, n = source.Length;
        if (Vector256.IsHardwareAccelerated && sizeof(T) is 4 or 8 or 16)
        {
            nint lanes = 32 / sizeof(T);
            for (; i <= n - lanes; i += lanes)
            {
                Vector256<byte> v = Vector256.LoadUnsafe(ref Unsafe.As<T, byte>(ref Unsafe.Add(ref from, n - i - lanes)));
                Vector256<byte> turned = sizeof(T) switch
                {
                    4 => Vector256.Shuffle(v.AsUInt32(), Vector256.Create(7u, 6, 5, 4, 3, 2, 1, 0)).AsByte(),
                    8 => Vector256.Shuffle(v.AsUInt64(), Vector256.Create(3ul, 2, 1, 0)).AsByte(),
                    _ => Vector256.Shuffle(v.AsUInt64(), Vector256.Create(2ul, 3, 0, 1)).AsByte(),
                };
                turned.Store((byte*)(target + i));
            }
        }
        for (; i < n; i++) target[i] = Unsafe.Add(ref from, n - 1 - i);
    }

    /// <summary>The <paramref name="length"/> bits from <paramref name="firstBit"/>, last to first, the bits past them clear; returns how many are set.</summary>
    internal static int TurnBits(ReadOnlySpan<byte> bitmap, long firstBit, int length, ulong* target)
    {
        if ((firstBit + length + 7) >> 3 > bitmap.Length) throw new ArgumentException($"A bitmap of {bitmap.Length} bytes for {length} rows from bit {firstBit}.");
        int set = 0;
        for (int left = length; left > 0; left -= 64)
        {
            // The 64 bits before those turned; at the front, the few that are left.
            ulong word = left >= 64 ? Bits.Word(bitmap, firstBit + left - 64) : Bits.Word(bitmap, firstBit) << (64 - left);
            word = Mirrored(word);
            *target++ = word;
            set += BitOperations.PopCount(word);
        }
        return set;

        static ulong Mirrored(ulong word)
        {
            word = (word >> 1 & 0x5555555555555555) | (word & 0x5555555555555555) << 1;
            word = (word >> 2 & 0x3333333333333333) | (word & 0x3333333333333333) << 2;
            word = (word >> 4 & 0x0F0F0F0F0F0F0F0F) | (word & 0x0F0F0F0F0F0F0F0F) << 4;
            return BinaryPrimitives.ReverseEndianness(word);
        }
    }
}
