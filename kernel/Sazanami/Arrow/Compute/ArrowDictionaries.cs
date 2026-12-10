using Apache.Arrow;

namespace Kaminari.Sazanami.Arrow.Compute;

/// <summary>Dictionary-encoded arrays read row by row: a row's index into its dictionary, whatever the index type.</summary>
internal static class ArrowDictionaries
{
    /// <summary>The index row <paramref name="i"/> of <paramref name="indices"/> holds (any integer type; wider ones checked to fit an int).</summary>
    /// <exception cref="NotSupportedException">The indices are not integers.</exception>
    /// <exception cref="OverflowException">An index beyond <see cref="int.MaxValue"/>.</exception>
    public static int Index(IArrowArray indices, int i) => indices switch
    {
        Int8Array a => a.Values[i],
        UInt8Array a => a.Values[i],
        Int16Array a => a.Values[i],
        UInt16Array a => a.Values[i],
        Int32Array a => a.Values[i],
        UInt32Array a => checked((int)a.Values[i]),
        Int64Array a => checked((int)a.Values[i]),
        UInt64Array a => checked((int)a.Values[i]),
        _ => throw new NotSupportedException($"Dictionary indices of type {indices.Data.DataType.Name} are not supported."),
    };

    /// <summary>The dictionary index of row <paramref name="i"/> of a dictionary array.</summary>
    public static int Index(DictionaryArray array, int i) => Index(array.Indices, i);
}
