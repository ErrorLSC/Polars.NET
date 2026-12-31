using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Arrow.Compute;

/// <summary>Nulls of nested values as their parents imply them.</summary>
internal static unsafe class ArrowNulls
{
    /// <summary>Whether some value of <paramref name="array"/> may be null: one is, or it is a dictionary's one of whose entries is (which an index that is there may name).</summary>
    public static bool MayHold(IArrowArray array) => array.NullCount != 0 || array is DictionaryArray dictionary && MayHold(dictionary.Dictionary);

    /// <summary>How many values of <paramref name="array"/> are null, those of a dictionary's that name a null entry of it included.</summary>
    public static long Count(IArrowArray array)
    {
        if (array is not DictionaryArray dictionary || !MayHold(dictionary.Dictionary)) return array.NullCount;
        long nulls = 0;
        for (int i = 0; i < array.Length; i++)
        {
            if (dictionary.Indices.GetInt64Value(i) is not { } entry || dictionary.Dictionary.IsNull((int)entry)) nulls++;
        }
        return nulls;
    }

    /// <summary>
    /// <paramref name="value"/> (a field below structs) with a null wherever one of its <paramref name="ancestors"/> is
    /// null: a null struct implies null fields (as Iceberg's spec rules for keys below structs). Each ancestor and the
    /// value are indexed by row alike (row i is slot i of each). <paramref name="value"/> itself when no ancestor nulls a
    /// valid slot (<paramref name="owned"/> false); else a new array over native memory of its own, its other buffers
    /// shared with <paramref name="value"/>'s where they are a native batch's (the caller disposes it, and keeps
    /// <paramref name="value"/> alive until then).
    /// </summary>
    public static IArrowArray NullWhereAncestorsNull(IArrowArray value, IReadOnlyList<IArrowArray> ancestors, out bool owned)
    {
        owned = false;
        int length = value.Length;
        if (!Implied(value, ancestors, length)) return value;
        ArrayData data = value.Data;
        var export = new NativeBatchExport();
        try
        {
            int offset = data.Offset;
            var validity = (byte*)export.Allocate(Masks.Words(offset + length) * 8L);
            long nulls = 0;
            for (int i = 0; i < length; i++)
            {
                if (value.IsValid(i) && !AnyNull(ancestors, i)) validity[(offset + i) >> 3] |= (byte)(1 << ((offset + i) & 7));
                else nulls++;
            }
            var buffers = new nint[data.Buffers.Length];
            buffers[0] = (nint)validity;
            for (int b = 1; b < buffers.Length; b++)
            {
                ArrowBuffer buffer = data.Buffers[b];
                if (buffer.IsEmpty || export.TryShare(buffer, out buffers[b])) continue;
                byte* copy = (byte*)export.AllocateUninitialized(buffer.Length);
                buffer.Span.CopyTo(new Span<byte>(copy, buffer.Length));
                buffers[b] = (nint)copy;
            }
            var children = new nint[data.Children?.Length ?? 0];
            for (int c = 0; c < children.Length; c++) children[c] = (nint)ArrowConversion.Share(export, data.Children![c]);
            NativeCArray* dictionary = data.Dictionary is null ? null : ArrowConversion.Share(export, data.Dictionary);
            NativeCArray* array = export.NewArray(length, nulls, buffers, children, dictionary);
            array->Offset = offset;
            IArrowArray masked = export.ImportArray(array, data.DataType);
            owned = true;
            return masked;
        }
        catch
        {
            export.FreeAll();
            throw;
        }

        static bool Implied(IArrowArray value, IReadOnlyList<IArrowArray> ancestors, int length)
        {
            if (ancestors.All(static a => a.NullCount == 0)) return false;
            for (int i = 0; i < length; i++)
            {
                if (value.IsValid(i) && AnyNull(ancestors, i)) return true;
            }
            return false;
        }

        static bool AnyNull(IReadOnlyList<IArrowArray> ancestors, int i)
        {
            foreach (IArrowArray a in ancestors)
            {
                if (a.IsNull(i)) return true;
            }
            return false;
        }
    }
}
