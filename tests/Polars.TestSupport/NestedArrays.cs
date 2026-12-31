using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace Polars.TestSupport;

/// <summary>Arrays of lists, maps and structs with random values and nulls at every level, and their rows as text.</summary>
public static class NestedArrays
{
    private static readonly IArrowType Point = new StructType([new Field("x", DoubleType.Default, true), new Field("tags", new ListType(Int32Type.Default), true)]);

    public static readonly IArrowType[] Types =
    [
        new ListType(Int64Type.Default),
        new ListType(StringType.Default),
        new ListType(StringViewType.Default),
        new ListType(BooleanType.Default),
        new MapType(StringType.Default, Int32Type.Default),
        new StructType([new Field("p", BooleanType.Default, true), new Field("q", StringViewType.Default, true), new Field("r", Int16Type.Default, true)]),
        new ListType(Point),
        new ListType(new ListType(StringType.Default)),
        new StructType([new Field("m", new MapType(Int64Type.Default, Point), true), new Field("n", NullType.Default, true)]),
        new LargeListType(Int32Type.Default),
        new LargeListType(new StructType([new Field("t", StringType.Default, true), new Field("more", new LargeListType(BooleanType.Default), true)])),
        new FixedSizeListType(Int16Type.Default, 2),
        new FixedSizeListType(StringType.Default, 2),
        new ListType(new FixedSizeListType(DoubleType.Default, 2)),
        new FixedSizeListType(Point, 1),
        new StructType([new Field("grid", new FixedSizeListType(new FixedSizeListType(BooleanType.Default, 2), 2), true), new Field("one", new FixedSizeListType(BooleanType.Default, 1), true)]),
    ];

    private static ArrowBuffer Validity(Random random, int length, out int nulls)
    {
        var bits = new byte[(length + 7) / 8];
        nulls = 0;
        bool none = random.Next(3) == 0;
        for (int i = 0; i < length; i++)
        {
            if (none || random.Next(5) != 0) bits[i >> 3] |= (byte)(1 << (i & 7));
            else nulls++;
        }
        return nulls == 0 && random.Next(2) == 0 ? ArrowBuffer.Empty : new ArrowBuffer(bits);
    }

    /// <summary>An array of <paramref name="type"/> with random values and nulls at every level (a map's keys are never null).</summary>
    public static IArrowArray Make(Random random, IArrowType type, int length, bool nulls = true)
    {
        switch (type)
        {
            case NullType:
                return new NullArray(length);
            case BooleanType:
            {
                var b = new BooleanArray.Builder();
                for (int i = 0; i < length; i++) _ = nulls && random.Next(6) == 0 ? b.AppendNull() : b.Append(random.Next(2) == 0);
                return b.Build();
            }
            case Int16Type:
            {
                var b = new Int16Array.Builder();
                for (int i = 0; i < length; i++) _ = nulls && random.Next(6) == 0 ? b.AppendNull() : b.Append((short)random.Next(-50, 50));
                return b.Build();
            }
            case Int32Type:
            {
                var b = new Int32Array.Builder();
                for (int i = 0; i < length; i++) _ = nulls && random.Next(6) == 0 ? b.AppendNull() : b.Append(random.Next(1000));
                return b.Build();
            }
            case Int64Type:
            {
                var b = new Int64Array.Builder();
                for (int i = 0; i < length; i++) _ = nulls && random.Next(6) == 0 ? b.AppendNull() : b.Append(random.NextInt64(1L << 40));
                return b.Build();
            }
            case DoubleType:
            {
                var b = new DoubleArray.Builder();
                for (int i = 0; i < length; i++) _ = nulls && random.Next(6) == 0 ? b.AppendNull() : b.Append(random.Next(100) / 4.0);
                return b.Build();
            }
            case StringType:
            {
                var b = new StringArray.Builder();
                for (int i = 0; i < length; i++) _ = nulls && random.Next(6) == 0 ? b.AppendNull() : b.Append(Text(random));
                return b.Build();
            }
            case StringViewType:
            {
                var b = new StringViewArray.Builder();
                for (int i = 0; i < length; i++) _ = nulls && random.Next(6) == 0 ? b.AppendNull() : b.Append(Text(random));
                return b.Build();
            }
            case StructType fields:
            {
                IArrowArray[] children = [.. fields.Fields.Select(f => Make(random, f.DataType, length, nulls))];
                ArrowBuffer validity = nulls ? Validity(random, length, out int missing) : Validity(new Random(0), 0, out missing);
                return new StructArray(fields, length, children, validity, missing);
            }
            case LargeListType large:
            {
                var offsets = new long[length + 1];
                for (int i = 0; i < length; i++) offsets[i + 1] = offsets[i] + (random.Next(4) == 0 ? 0 : random.Next(5));
                ArrowBuffer validity = nulls ? Validity(random, length, out int missing) : Validity(new Random(0), 0, out missing);
                ArrayData items = Make(random, large.ValueDataType, (int)offsets[length]).Data;
                return ArrowArrayFactory.BuildArray(new ArrayData(type, length, missing, 0, [validity, new ArrowBuffer(MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray())], [items]));
            }
            case FixedSizeListType even:
            {
                ArrowBuffer validity = nulls ? Validity(random, length, out int missing) : Validity(new Random(0), 0, out missing);
                return ArrowArrayFactory.BuildArray(new ArrayData(type, length, missing, 0, [validity], [Make(random, even.ValueDataType, length * even.ListSize).Data]));
            }
            case MapType or ListType:
            {
                var offsets = new int[length + 1];
                for (int i = 0; i < length; i++) offsets[i + 1] = offsets[i] + (random.Next(4) == 0 ? 0 : random.Next(5));
                ArrowBuffer validity = nulls ? Validity(random, length, out int missing) : Validity(new Random(0), 0, out missing);
                ArrayData items;
                if (type is MapType map)
                {
                    // Entries are never null, nor their keys.
                    IArrowArray keys = Make(random, map.KeyField.DataType, offsets[length], nulls: false), values = Make(random, map.ValueField.DataType, offsets[length]);
                    items = new ArrayData(map.KeyValueType, offsets[length], 0, 0, [ArrowBuffer.Empty], [keys.Data, values.Data]);
                }
                else items = Make(random, ((ListType)type).ValueDataType, offsets[length]).Data;
                return ArrowArrayFactory.BuildArray(new ArrayData(type, length, missing, 0, [validity, new ArrowBuffer(MemoryMarshal.AsBytes(offsets.AsSpan()).ToArray())], [items]));
            }
            default:
                throw new NotSupportedException(type.Name);
        }

        // Short, of a view's twelve bytes at most, and longer than a view holds.
        static string Text(Random random) => random.Next(4) switch { 0 => "a text longer than what a view holds, no. " + random.Next(50), 1 => "eight or " + random.Next(50), _ => "t" + random.Next(50) };
    }

    /// <summary>A row of an array as text.</summary>
    public static string Render(IArrowArray array, int i)
    {
        if (array.IsNull(i)) return "null";
        return array switch
        {
            StructArray s => "{" + Fields(s, i) + "}",
            MapArray m => "{" + Entries(m, i) + "}",
            ListArray l => "[" + Items(l.Values, l.ValueOffsets[i], l.GetValueLength(i)) + "]",
            LargeListArray l => "[" + Items(l.Values, (int)l.ValueOffsets[i], (int)l.GetValueLength(i)) + "]",
            FixedSizeListArray l => "[" + Items(l.Values, (l.Offset + i) * ((FixedSizeListType)l.Data.DataType).ListSize, ((FixedSizeListType)l.Data.DataType).ListSize) + "]",
            BooleanArray b => b.GetValue(i).ToString()!,
            DoubleArray d => d.GetValue(i)!.Value.ToString("R"),
            StringArray t => t.GetString(i),
            StringViewArray t => t.GetString(i),
            Int16Array x => x.GetValue(i).ToString()!,
            Int32Array x => x.GetValue(i).ToString()!,
            Int64Array x => x.GetValue(i).ToString()!,
            Int8Array x => x.GetValue(i).ToString()!,
            UInt32Array x => x.GetValue(i).ToString()!,
            UInt64Array x => x.GetValue(i).ToString()!,
            FloatArray d => d.GetValue(i)!.Value.ToString("R"),
            Decimal128Array x => x.GetValue(i).ToString()!,
            _ => throw new NotSupportedException(array.GetType().Name),
        };
    }

    // (By methods of their own: a lambda in Render would have its closure made for every value of any type.)
    private static string Items(IArrowArray items, int first, int count) => string.Join(",", Enumerable.Range(first, count).Select(j => Render(items, j)));

    private static string Fields(StructArray row, int i) => string.Join(",", row.Fields.Select(f => Render(f, i)));

    private static string Entries(MapArray map, int i) => string.Join(",", Enumerable.Range(map.ValueOffsets[i], map.GetValueLength(i)).Select(j => $"{Render(map.Keys, j)}:{Render(map.Values, j)}"));

    private static IEnumerable<int> Places(FixedSizeListArray lists, int i)
    {
        int size = ((FixedSizeListType)lists.Data.DataType).ListSize;
        return Enumerable.Range((lists.Offset + i) * size, size);
    }

    /// <summary>A row of an array as plain objects: a list or a struct is an object?[] of its items or fields, a map the list of its entries (key, value), a string its bytes.</summary>
    public static object? Model(IArrowArray array, int i)
    {
        if (array.IsNull(i)) return null;
        return array switch
        {
            StructArray s => (object?[])[.. s.Fields.Select(f => Model(f, i))],
            MapArray m => (object?[])[.. Enumerable.Range(m.ValueOffsets[i], m.GetValueLength(i)).Select(j => (object?)(object?[])[Model(m.Keys, j), Model(m.Values, j)])],
            ListArray l => (object?[])[.. Enumerable.Range(l.ValueOffsets[i], l.GetValueLength(i)).Select(j => Model(l.Values, j))],
            LargeListArray l => (object?[])[.. Enumerable.Range((int)l.ValueOffsets[i], (int)l.GetValueLength(i)).Select(j => Model(l.Values, j))],
            FixedSizeListArray l => (object?[])[.. Places(l, i).Select(j => Model(l.Values, j))],
            BooleanArray b => b.GetValue(i),
            DoubleArray d => d.GetValue(i),
            FloatArray d => d.GetValue(i),
            StringArray t => t.GetBytes(i).ToArray(),
            StringViewArray t => t.GetBytes(i).ToArray(),
            BinaryArray t => t.GetBytes(i).ToArray(),
            Int8Array x => x.GetValue(i),
            Int16Array x => x.GetValue(i),
            Int32Array x => x.GetValue(i),
            Int64Array x => x.GetValue(i),
            UInt8Array x => x.GetValue(i),
            UInt32Array x => x.GetValue(i),
            UInt64Array x => x.GetValue(i),
            Decimal128Array x => x.GetValue(i),
            _ => throw new NotSupportedException(array.GetType().Name),
        };
    }

    /// <summary>
    /// How two such values compare by the rule of lists, structs and maps as values (SEMANTICS.md), written out plainly: a null the
    /// smallest, lists item by item and the shorter first, structs field by field, NaN the largest and one, -0 as 0, strings by their bytes.
    /// </summary>
    public static int Compare(object? a, object? b)
    {
        if (a is null || b is null) return (a is null ? 0 : 1) - (b is null ? 0 : 1);
        switch (a)
        {
            case object?[] x:
            {
                object?[] y = (object?[])b;
                for (int k = 0; k < Math.Min(x.Length, y.Length); k++)
                {
                    if (Compare(x[k], y[k]) is var c and not 0) return c;
                }
                return x.Length.CompareTo(y.Length);
            }
            case byte[] x:
                return Math.Sign(x.AsSpan().SequenceCompareTo((byte[])b));
            case double x:
            {
                double y = (double)b;
                return double.IsNaN(x) || double.IsNaN(y) ? (double.IsNaN(x) ? 1 : 0) - (double.IsNaN(y) ? 1 : 0) : x < y ? -1 : x > y ? 1 : 0;
            }
            case float x:
            {
                float y = (float)b;
                return float.IsNaN(x) || float.IsNaN(y) ? (float.IsNaN(x) ? 1 : 0) - (float.IsNaN(y) ? 1 : 0) : x < y ? -1 : x > y ? 1 : 0;
            }
            default:
                return Math.Sign(((IComparable)a).CompareTo(b));
        }
    }
}
