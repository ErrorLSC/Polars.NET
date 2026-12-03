using System.Buffers.Binary;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Curves;
using Kaminari.Sazanami.Ordering;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance;

/// <summary>A column rows are Z-ordered by: its name and Iceberg type.</summary>
internal sealed record ZOrderColumn(string Name, IcebergPrimitive Type);

/// <summary>
/// Z-ordering as Iceberg's Java library does it for Spark (<c>rewrite_data_files</c> with <c>sort_order =&gt;
/// 'zorder(...)'</c>, 1.12, at its defaults): each column's value as eight ordered bytes
/// (<see cref="OrderedPrefix"/> with Java's <c>ZOrderByteUtils</c> rules), the columns' bits interleaved
/// (<see cref="SpaceFillingCurve.ZOrder(ReadOnlySpan{ulong}, int, Span{byte})"/>), rows sorted by the result.
/// </summary>
/// <remarks>
/// Java's bytes: integers, dates (days) and timestamps (microseconds) with their sign bit flipped, except that Spark
/// keys timestamps with a zone by whole seconds; floating-point numbers as doubles, -0.0 just below 0.0; booleans 0x81
/// (true) and 0 (false); strings by their first eight UTF-8 bytes, a character that does not fit whole left out;
/// binaries and fixed by their first eight bytes; uuids by the first eight characters of their text (Spark reads them
/// as strings); nulls all zero bytes.
/// </remarks>
internal static class ZOrdering
{
    private static readonly PrefixOptions s_java = new() { EqualZeros = false, WholeCharacters = true };
    private static readonly PrefixOptions s_booleans = s_java with { TrueImage = 0x8100_0000_0000_0000UL };
    private static readonly PrefixOptions s_micros = s_java with { Unit = TimeUnit.Microsecond };
    private static readonly PrefixOptions s_seconds = s_java with { Unit = TimeUnit.Second };

    /// <summary>
    /// The columns of <paramref name="names"/> rows of the table are Z-ordered by: top-level columns, named exactly, of
    /// the types Java Z-orders (repeated names kept, as Spark keeps them); identity partition columns of the table's spec
    /// left out (their values are one per partition), as Spark leaves them out.
    /// </summary>
    /// <param name="m">The table's metadata.</param>
    /// <param name="names">The columns' names, in the order their bits are interleaved.</param>
    /// <param name="table">The table as messages name it, with what is refused ("The table at X was not compacted: ").</param>
    /// <exception cref="IcebergException">No names, a name that is no column of the table, a column of a type rows are not
    /// Z-ordered by, or only identity partition columns.</exception>
    public static List<ZOrderColumn> Columns(TableMetadata m, IReadOnlyList<string> names, string table)
    {
        if (names.Count == 0) throw new IcebergException($"{table}Z-ordering takes at least one column.");
        IcebergSchema schema = m.CurrentSchema;
        HashSet<int> identity = [.. m.Spec(m.DefaultSpecId).Fields.Where(static f => f.Transform.Kind == TransformKind.Identity).Select(static f => f.SourceId)];
        List<ZOrderColumn> columns = [];
        foreach (string name in names)
        {
            IcebergField field = schema.Fields.FirstOrDefault(f => f.Name == name) ?? throw new IcebergException(NotAColumn(name));
            if (field.Type is not IcebergPrimitive { Kind: PrimitiveKind.Int or PrimitiveKind.Long or PrimitiveKind.Float or PrimitiveKind.Double
                    or PrimitiveKind.Boolean or PrimitiveKind.String or PrimitiveKind.Binary or PrimitiveKind.Fixed or PrimitiveKind.Uuid
                    or PrimitiveKind.Date or PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz } primitive)
                throw new IcebergException($"{table}the column '{name}' is of type {Shown(field.Type)}, which rows are not Z-ordered by: Z-order by "
                                           + "columns of types int, long, float, double, boolean, string, binary, fixed, uuid, date, timestamp or timestamptz.");
            if (!identity.Contains(field.Id)) columns.Add(new ZOrderColumn(field.Name, primitive));
        }
        if (columns.Count == 0)
            throw new IcebergException($"{table}every column given to Z-order by ({string.Join(", ", names.Distinct().Select(static n => $"'{n}'"))}) "
                                       + "is an identity partition column, whose value is the same throughout each partition: give at least one other column.");
        return columns;

        string NotAColumn(string name) => NewTables.Find(schema, name) is not null
            ? $"{table}'{name}' is a field of a struct: rows are Z-ordered by top-level columns."
            : $"{table}the table has no column '{name}' to Z-order by (names are matched exactly): its columns are "
              + $"{string.Join(", ", schema.Fields.Select(static f => $"'{f.Name}'"))}.";

        static string Shown(IcebergType type) => type switch { IcebergStruct => "struct", IcebergList => "list", IcebergMap => "map", _ => type.ToString() };
    }

    /// <summary>
    /// The Z-order key of each row of <paramref name="values"/> (one array per column of <paramref name="columns"/>, as
    /// long as each other): 8 bytes a column, compared as unsigned bytes; built in native memory.
    /// </summary>
    /// <exception cref="ArgumentException">The arrays are not one per column, or not as long as each other.</exception>
    public static FixedSizeBinaryArray Keys(IReadOnlyList<IArrowArray> values, IReadOnlyList<ZOrderColumn> columns)
    {
        int k = columns.Count;
        if (values.Count != k || k == 0) throw new ArgumentException($"{values.Count} arrays for {k} columns.", nameof(values));
        int rows = values[0].Length;
        if (values.Any(v => v.Length != rows)) throw new ArgumentException("The arrays are not as long as each other.", nameof(values));
        using var images = new NativeArray<ulong>(checked(rows * k));
        for (int c = 0; c < k; c++) Image(values[c], columns[c].Type.Kind, images.AsSpan(c * rows, rows));
        using var builder = new NativeFixedSizeBinaryBuilder(new FixedSizeBinaryType(8 * k));
        SpaceFillingCurve.ZOrder(images.AsSpan(0, rows * k), k, builder.AppendSlots(rows));
        return (FixedSizeBinaryArray)builder.ExportArray();
    }

    /// <summary>Java's eight bytes of each value, as a big-endian number.</summary>
    internal static void Image(IArrowArray column, PrimitiveKind kind, Span<ulong> images)
    {
        switch (kind)
        {
            case PrimitiveKind.Uuid when column.Data.DataType is StringType or LargeStringType or StringViewType:
                // Text: Spark's (lower case) form of it.
                OrderedPrefix.Write(column, images, s_java);
                for (int i = 0; i < images.Length; i++) images[i] = LowerAscii(images[i]);
                break;
            case PrimitiveKind.Uuid:
                // Bytes: the first eight characters of the text are the hex digits of the first four.
                for (int i = 0; i < images.Length; i++)
                    images[i] = column.IsNull(i) ? 0 : HexDigits(ArrowBytes.Of(column, i));
                break;
            default:
                OrderedPrefix.Write(column, images, kind switch
                {
                    PrimitiveKind.Boolean => s_booleans,
                    PrimitiveKind.Timestamp => s_micros,
                    PrimitiveKind.TimestampTz => s_seconds,
                    _ => s_java,
                });
                break;
        }

        static ulong LowerAscii(ulong image)
        {
            Span<byte> bytes = stackalloc byte[8];
            BinaryPrimitives.WriteUInt64BigEndian(bytes, image);
            foreach (ref byte b in bytes)
            {
                if (b is >= (byte)'A' and <= (byte)'Z') b += 'a' - 'A';
            }
            return BinaryPrimitives.ReadUInt64BigEndian(bytes);
        }

        static ulong HexDigits(ReadOnlySpan<byte> uuid)
        {
            ulong image = 0;
            for (int i = 0; i < 4; i++)
            {
                byte b = i < uuid.Length ? uuid[i] : (byte)0;
                image = (image << 16) | ((ulong)"0123456789abcdef"u8[b >> 4] << 8) | "0123456789abcdef"u8[b & 0xF];
            }
            return image;
        }
    }
}
