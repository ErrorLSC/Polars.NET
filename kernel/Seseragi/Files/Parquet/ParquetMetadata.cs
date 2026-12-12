using System.Buffers.Binary;
using Kaminari.Sazanami.Geo;
using Kaminari.Seseragi.Files.Parquet.Metadata;

namespace Kaminari.Seseragi.Files.Parquet;

/// <summary>How a Parquet file starts and ends: a magic, and before the closing one the footer's length.</summary>
internal static class ParquetMagic
{
    /// <summary>The bytes of a magic.</summary>
    public const int Length = 4;

    /// <summary>The bytes after the footer: its 4-byte little-endian length and the magic.</summary>
    public const int TailLength = 8;

    /// <summary>The magic of a file whose footer is in plain text (signed, if the file is encrypted).</summary>
    public static ReadOnlySpan<byte> Plain => "PAR1"u8;

    /// <summary>The magic of a file whose footer is encrypted (Parquet modular encryption).</summary>
    public static ReadOnlySpan<byte> Encrypted => "PARE"u8;
}

/// <summary>The time unit of a Parquet timestamp.</summary>
public enum ParquetTimeUnit
{
    /// <summary>Milliseconds.</summary>
    Millis,
    /// <summary>Microseconds.</summary>
    Micros,
    /// <summary>Nanoseconds.</summary>
    Nanos,
}

/// <summary>One node of the flattened Parquet schema (the footer's <c>SchemaElement</c>), as far as statistics need it.</summary>
/// <param name="Name">The node name.</param>
/// <param name="PhysicalType">The physical type of a leaf (Thrift <c>Type</c>: 0 BOOLEAN … 7 FIXED_LEN_BYTE_ARRAY); null for a group.</param>
/// <param name="Repetition">0 required, 1 optional, 2 repeated; null for the root.</param>
/// <param name="ChildCount">The number of children of a group; 0 for a leaf.</param>
/// <param name="TypeLength">The byte length of a FIXED_LEN_BYTE_ARRAY.</param>
/// <param name="DecimalScale">The scale of a decimal, from the logical or the converted type.</param>
/// <param name="TimeUnit">The unit of a timestamp, from the logical or the converted type.</param>
/// <param name="FieldId">The field id, when the writer gave one (Delta's column mapping does).</param>
/// <param name="IntBitWidth">The bit width of an annotated integer (8, 16, 32 or 64), from the logical or the converted type.</param>
/// <param name="DecimalPrecision">The precision of a decimal, from the logical or the converted type.</param>
/// <param name="IsDate">Whether the leaf is annotated as a date.</param>
/// <param name="IsVariant">Whether the group is annotated as a variant (its <c>value</c> and <c>metadata</c> binaries).</param>
/// <param name="IsString">Whether the leaf is annotated as text (STRING, ENUM or JSON; UTF8 as converted type).</param>
/// <param name="IsList">Whether the group is annotated as a list (LIST).</param>
/// <param name="IsMap">Whether the group is annotated as a map (MAP, or MAP_KEY_VALUE as converted type).</param>
/// <param name="IsUnsigned">Whether the annotated integer is unsigned.</param>
/// <param name="IsAdjustedToUtc">Whether a timestamp is adjusted to UTC (an instant); a converted-type timestamp is.</param>
/// <param name="IsTime">Whether the leaf is annotated as a time of day (TIME).</param>
/// <param name="Annotation">The logical type of an annotated node this model names no flag for (UUID, FLOAT16,
/// INTERVAL, GEOMETRY, …), by its Thrift name; null otherwise.</param>
/// <param name="Geo">The parameters of a GEOMETRY or GEOGRAPHY leaf; null otherwise.</param>
public sealed record ParquetSchemaElement(
    string Name, int? PhysicalType, int? Repetition, int ChildCount, int? TypeLength, int? DecimalScale, ParquetTimeUnit? TimeUnit,
    int? FieldId = null, int? IntBitWidth = null, int? DecimalPrecision = null, bool IsDate = false, bool IsVariant = false,
    bool IsString = false, bool IsList = false, bool IsMap = false, bool IsUnsigned = false, bool IsAdjustedToUtc = true,
    bool IsTime = false, string? Annotation = null, ParquetGeoType? Geo = null);

/// <summary>How a GEOGRAPHY column's edges run between its vertices (Parquet's <c>EdgeInterpolationAlgorithm</c>).</summary>
public enum ParquetEdgeInterpolation
{
    /// <summary>Great-circle arcs on a sphere.</summary>
    Spherical,
    /// <summary>Geodesics on the ellipsoid by Vincenty's formulae.</summary>
    Vincenty,
    /// <summary>Thomas' approximation of geodesics.</summary>
    Thomas,
    /// <summary>Andoyer's approximation of geodesics.</summary>
    Andoyer,
    /// <summary>Exact geodesics (Karney).</summary>
    Karney,
}

/// <summary>A GEOMETRY or GEOGRAPHY annotation: well-known binary geometries in a coordinate reference system.</summary>
/// <param name="IsGeography">GEOGRAPHY (edges on the sphere or ellipsoid) rather than GEOMETRY (planar edges).</param>
/// <param name="Crs">The <c>crs</c> parameter as written (for example <c>srid:5070</c> or <c>projjson:key</c>); null
/// when it names none, which means OGC:CRS84.</param>
/// <param name="Edges">A geography's edge interpolation (spherical when it names none); null for a geometry.</param>
public sealed record ParquetGeoType(bool IsGeography, string? Crs, ParquetEdgeInterpolation? Edges);

/// <summary>The statistics of one column chunk: the raw PLAIN-encoded bounds and the null count, each absent when not written.</summary>
public sealed record ParquetColumnStatistics(byte[]? Min, byte[]? Max, long? NullCount);

/// <summary>One column chunk of a row group.</summary>
/// <param name="Path">The path of the leaf in the schema (top-level name first).</param>
/// <param name="ValueCount">The number of values, nulls included (for repeated leaves: elements); -1 when the chunk's metadata is encrypted with a key that was not given.</param>
/// <param name="Statistics">The chunk statistics, or null when none were written.</param>
public sealed record ParquetColumnChunk(IReadOnlyList<string> Path, long ValueCount, ParquetColumnStatistics? Statistics)
{
    /// <summary>The statistics of a GEOMETRY or GEOGRAPHY chunk, or null when none were written.</summary>
    public ParquetGeospatialStatistics? Geospatial { get; init; }
}

/// <summary>
/// The geospatial statistics of a GEOMETRY or GEOGRAPHY column chunk (Parquet's <c>GeospatialStatistics</c>).
/// </summary>
/// <param name="BoundingBox">The box of the chunk's geometries (X may wrap for a GEOGRAPHY: see <see cref="GeoBox"/>),
/// or null when not written, as when no geometry has both an X and a Y value.</param>
/// <param name="Types">The types of the chunk's geometries, each once, by code; empty when not known (as the
/// statistics say with an empty list, or none, or codes that are no geometry types).</param>
public sealed record ParquetGeospatialStatistics(GeoBox? BoundingBox, IReadOnlyList<WkbType> Types);

/// <summary>One row group.</summary>
public sealed record ParquetRowGroup(long RowCount, IReadOnlyList<ParquetColumnChunk> Columns)
{
    /// <summary>
    /// The order the writer declares the rows of this row group sorted in (<c>sorting_columns</c>), its keys in order;
    /// empty when it declares none, or none that names a column a row has one value of. A declaration says nothing
    /// of the order across row groups (see <see cref="ParquetMetadata.FileOrder"/>), and most writers do not check it.
    /// </summary>
    public IReadOnlyList<ParquetSortingColumn> SortingColumns { get; init; } = [];
}

/// <summary>One key of an order rows are sorted in (Parquet's <c>SortingColumn</c>).</summary>
/// <param name="Path">The path of the leaf column in the Parquet schema (top-level name first), as <see cref="ParquetColumnChunk.Path"/> names it.</param>
/// <param name="Descending">Whether larger values come first.</param>
/// <param name="NullsFirst">Whether nulls come before the values (else after them).</param>
public sealed record ParquetSortingColumn(IReadOnlyList<string> Path, bool Descending = false, bool NullsFirst = false)
{
    /// <summary>A key on a top-level column.</summary>
    public ParquetSortingColumn(string column, bool descending = false, bool nullsFirst = false) : this([column], descending, nullsFirst) { }

    /// <summary>Whether both name the same column (path by path) in the same direction and null placement.</summary>
    public bool Equals(ParquetSortingColumn? other) =>
        other is not null && Descending == other.Descending && NullsFirst == other.NullsFirst && Path.SequenceEqual(other.Path);

    /// <inheritdoc/>
    public override int GetHashCode()
    {
        var hash = new HashCode();
        foreach (string name in Path) hash.Add(name);
        hash.Add(Descending);
        hash.Add(NullsFirst);
        return hash.ToHashCode();
    }

    /// <inheritdoc/>
    public override string ToString() => $"{string.Join('.', Path)} {(Descending ? "DESC" : "ASC")} NULLS {(NullsFirst ? "FIRST" : "LAST")}";
}

/// <summary>
/// The footer of a Parquet file (its <c>FileMetaData</c>): the schema, the row count and the statistics of every
/// column chunk, as a read-only view of the full metadata.
/// </summary>
public sealed class ParquetMetadata
{
    /// <summary>The flattened schema, the root first.</summary>
    public required IReadOnlyList<ParquetSchemaElement> Schema { get; init; }

    /// <summary>The number of rows in the file.</summary>
    public required long RowCount { get; init; }

    /// <summary>The row groups (made from the footer on first use).</summary>
    public IReadOnlyList<ParquetRowGroup> RowGroups
    {
        get => field ??= Thrift is { } meta ? RowGroupsOf(meta) : [];
        init;
    }

    /// <summary>
    /// The order the whole file's rows are sorted in, as far as the footer proves it: the longest prefix of the keys
    /// every row group (holding rows) declares (<see cref="ParquetRowGroup.SortingColumns"/>) that the row groups also
    /// follow each other in, by their statistics. Where the first key's values tie across a boundary, only that key
    /// is proven; statistics missing, a float key that may hold NaN, or keys not alike prove nothing (empty). The
    /// declarations themselves are believed, as every reader that uses them does (made from the footer on first use;
    /// empty for a view built by hand).
    /// </summary>
    public IReadOnlyList<ParquetSortingColumn> FileOrder => field ??= Thrift is { } meta ? Pruning.SortOrders.Proven(meta) : [];

    /// <summary>The application that wrote the file, when it says.</summary>
    public string? CreatedBy { get; init; }

    /// <summary>
    /// The row groups whose geometries in the GEOMETRY or GEOGRAPHY column at <paramref name="path"/> may intersect
    /// <paramref name="query"/>, by the geospatial statistics (see <see cref="ParquetColumnChunk.Geospatial"/>): a row
    /// group is left out when its bounding box does not intersect the query's (either may wrap around the
    /// antimeridian), when the column holds only nulls there, or when it has no rows; it is kept when nothing tells.
    /// Pass the result as <see cref="ParquetReadOptions.RowGroups"/>. The test is on boxes: a row group kept may still
    /// hold no geometry that intersects. A GEOGRAPHY's boxes are in longitude and latitude degrees.
    /// </summary>
    /// <param name="path">The path of the leaf column (top-level name first), as <see cref="ParquetColumnChunk.Path"/> names it.</param>
    /// <param name="query">The box of the area searched.</param>
    /// <exception cref="ArgumentException">No row group has a column at <paramref name="path"/>.</exception>
    public int[] RowGroupsIntersecting(IReadOnlyList<string> path, GeoBox query)
    {
        ArgumentNullException.ThrowIfNull(path);
        List<int> kept = [];
        bool found = RowGroups.Count == 0;
        for (int g = 0; g < RowGroups.Count; g++)
        {
            ParquetRowGroup group = RowGroups[g];
            if (group.RowCount == 0) continue;
            ParquetColumnChunk? chunk = null;
            foreach (ParquetColumnChunk c in group.Columns)
            {
                if (c.Path.SequenceEqual(path, StringComparer.Ordinal))
                {
                    chunk = c;
                    break;
                }
            }
            if (chunk is null)
            {
                if (group.Columns.Any(static c => c.ValueCount < 0)) kept.Add(g); // encrypted chunks name no path
                continue;
            }
            found = true;
            bool onlyNulls = chunk.ValueCount > 0 && chunk.Statistics?.NullCount == chunk.ValueCount;
            bool disjoint = chunk.Geospatial?.BoundingBox is { } box && !box.Intersects(query);
            if (!onlyNulls && !disjoint) kept.Add(g);
        }
        return found ? [.. kept] : throw new ArgumentException($"The file has no column '{string.Join('.', path)}'.", nameof(path));
    }

    /// <summary>The row groups whose geometries in the top-level column <paramref name="column"/> may intersect <paramref name="query"/>.</summary>
    /// <inheritdoc cref="RowGroupsIntersecting(IReadOnlyList{string}, GeoBox)"/>
    public int[] RowGroupsIntersecting(string column, GeoBox query) => RowGroupsIntersecting([column], query);

    /// <summary>The file's key-value metadata, in footer order (keys may repeat; made from the footer on first use).</summary>
    public IReadOnlyList<KeyValuePair<string, string?>> KeyValueMetadata
    {
        get => field ??= Thrift?.KeyValueMetadata is { } kv ? [.. kv.Select(p => KeyValuePair.Create(p.Key, p.Value))] : [];
        init;
    }

    /// <summary>The full footer this view was made from; null for a view built by hand.</summary>
    internal FileMetaData? Thrift { get; init; }

    /// <summary>The length of the footer this was read from (where the file's data ends), when read from a file.</summary>
    internal int? FooterSize { get; init; }

    /// <summary>The encryption of the file this was read from (Parquet modular encryption); null when it is not encrypted.</summary>
    internal EncryptionAlgorithm? Encryption { get; init; }

    /// <summary>Whether the file this was read from is encrypted (Parquet modular encryption).</summary>
    public bool IsEncrypted => Encryption is not null;

    /// <summary>How much of a file's end to read first: enough for almost every footer.</summary>
    public const int TailGuess = 64 * 1024;

    /// <summary>
    /// Where the footer of a file of <paramref name="size"/> bytes lies, from the file's last bytes
    /// (<paramref name="tail"/>, at least 8). When the range falls inside the tail, parse it from there with
    /// <see cref="Parse"/>; otherwise read that range from the file first.
    /// </summary>
    /// <param name="tail">The file's last bytes.</param>
    /// <param name="size">The file's size.</param>
    /// <param name="name">The file's name, for error messages.</param>
    /// <exception cref="ParquetFormatException">The file is not a Parquet file, is encrypted, or its footer length is damaged.</exception>
    public static (long Offset, int Length) FooterRange(ReadOnlySpan<byte> tail, long size, string name)
    {
        if (size < ParquetMagic.Length + ParquetMagic.TailLength || tail.Length < ParquetMagic.TailLength) throw new ParquetFormatException($"{name} is too short to be a Parquet file.");
        int footer = FooterLength(tail[^ParquetMagic.TailLength..], name);
        if (footer + ParquetMagic.TailLength > size - ParquetMagic.Length) throw new ParquetFormatException($"{name} has a footer longer than the file.");
        return (size - ParquetMagic.TailLength - footer, footer);
    }

    /// <summary>Reads the footer of a whole file in memory.</summary>
    /// <exception cref="ParquetFormatException">The bytes are not a Parquet file, the file is encrypted, or its footer is damaged.</exception>
    public static ParquetMetadata FromFile(ReadOnlySpan<byte> file)
    {
        if (file.Length < ParquetMagic.Length + ParquetMagic.TailLength
            || !file[..ParquetMagic.Length].SequenceEqual(ParquetMagic.Plain) && !file[..ParquetMagic.Length].SequenceEqual(ParquetMagic.Encrypted))
            throw new ParquetFormatException("Not a Parquet file.");
        var (offset, length) = FooterRange(file, file.Length, "the file");
        return Parse(file.Slice((int)offset, length));
    }

    /// <summary>The footer length from a file's last 8 bytes (with <paramref name="allowEncrypted"/>, also of an encrypted footer: <c>PARE</c>).</summary>
    internal static int FooterLength(ReadOnlySpan<byte> tail, string name, bool allowEncrypted = false)
    {
        if (tail[ParquetMagic.Length..].SequenceEqual(ParquetMagic.Encrypted))
        {
            if (!allowEncrypted) throw Encrypted(name);
        }
        else if (!tail[ParquetMagic.Length..].SequenceEqual(ParquetMagic.Plain)) throw new ParquetFormatException($"{name} is not a Parquet file (no PAR1 at the end).");
        int length = BinaryPrimitives.ReadInt32LittleEndian(tail);
        if (length <= 0) throw new ParquetFormatException($"{name} has an invalid footer length {length}.");
        return length;
    }

    internal static ParquetFormatException Encrypted(string name) =>
        new($"{name} is encrypted (Parquet modular encryption): open it with ParquetFile.Open and its keys (ParquetDecryptionOptions).");

    /// <summary>Parses the Thrift-encoded <c>FileMetaData</c>.</summary>
    /// <exception cref="ParquetFormatException">The bytes are not a valid footer, or the file is encrypted.</exception>
    public static ParquetMetadata Parse(ReadOnlySpan<byte> footer)
    {
        FileMetaData meta = FileMetaData.Parse(footer);
        if (meta.EncryptionAlgorithm is not null) throw Encrypted("The Parquet file");
        return FromThrift(meta);
    }

    /// <summary>
    /// Reads the footer of a file through <paramref name="source"/> as opening it does (its last 64 KiB, the footer read
    /// apart when longer), for readers of footers alone: an encrypted file is refused, as <see cref="Parse"/> refuses
    /// it. Errors name the file as <paramref name="name"/>; <paramref name="endedEarly"/> makes the failure of a read
    /// that gave fewer bytes than the file's length promised.
    /// </summary>
    /// <exception cref="ParquetFormatException">The file is not a Parquet file, is encrypted, or its footer is damaged.</exception>
    internal static async ValueTask<ParquetMetadata> ReadFooterAsync(IO.IRandomAccess source, string name, Func<long, int, int, Exception> endedEarly, bool useAsync,
        CancellationToken ct)
    {
        using ParquetTail end = await ParquetTail.ReadAsync(source, name, allowEncrypted: false, endedEarly, useAsync, ct).ConfigureAwait(false);
        FileMetaData meta = FileMetaData.Parse(end.Footer.Span);
        if (meta.EncryptionAlgorithm is not null) throw Encrypted(name);
        return FromThrift(meta, end.FooterLength);
    }

    /// <summary>Parses a footer kept from a file read before (its whole Thrift bytes: their length is the footer's).</summary>
    internal static ParquetMetadata ParseFooter(ReadOnlySpan<byte> footer, Schema.FooterInterner? interner = null)
    {
        FileMetaData meta = FileMetaData.Parse(footer, interner);
        if (meta.EncryptionAlgorithm is not null) throw Encrypted("The Parquet file");
        return FromThrift(meta, footer.Length);
    }

    /// <summary>The public view of a footer, after checking that its schema tree and row groups agree.</summary>
    /// <exception cref="ParquetFormatException">The schema tree or the column chunks are inconsistent.</exception>
    internal static ParquetMetadata FromThrift(FileMetaData meta, int? footerLength = null, EncryptionAlgorithm? encryption = null)
    {
        int leaves = meta.Shape?.LeafCount ?? SchemaTree.CountLeaves(meta.Schema);
        for (int g = 0; g < meta.RowGroups.Length; g++)
        {
            RowGroup group = meta.RowGroups[g];
            if (group.Columns.Length != leaves)
                throw new ParquetFormatException($"Row group {g} has {group.Columns.Length} column chunks for {leaves} schema leaves.");
            for (int c = 0; c < group.Columns.Length; c++)
            {
                // Encrypted with a key that was not given, a chunk's metadata stays encrypted.
                if (group.Columns[c] is { MetaData: null, CryptoMetaData: null })
                    throw new ParquetFormatException($"Column chunk {c} of row group {g} has no metadata.");
            }
        }
        // The views of the row groups and the key-value pairs are made on first use (readers use the full footer).
        return new ParquetMetadata
        {
            Schema = meta.Shape?.PublicSchema ?? [.. meta.Schema.Select(SchemaElement)],
            RowCount = meta.NumRows,
            CreatedBy = meta.CreatedBy,
            Thrift = meta,
            FooterSize = footerLength,
            Encryption = encryption,
        };
    }

    /// <summary>The public views of the row groups of a footer checked by <see cref="FromThrift"/>.</summary>
    private static ParquetRowGroup[] RowGroupsOf(FileMetaData meta)
    {
        var rowGroups = new ParquetRowGroup[meta.RowGroups.Length];
        Parquet.Schema.ParquetSchemaTree? tree = null;
        if (meta.RowGroups.Any(g => g.SortingColumns is { Length: > 0 }))
        {
            try
            {
                tree = Parquet.Schema.SchemaShape.Of(meta).Tree;
            }
            catch (ParquetFormatException)
            {
                // a leaf of an unknown type: the declarations read as none (the read reports the type)
            }
        }
        for (int g = 0; g < rowGroups.Length; g++)
        {
            RowGroup group = meta.RowGroups[g];
            var chunks = new ParquetColumnChunk[group.Columns.Length];
            for (int c = 0; c < chunks.Length; c++)
            {
                ColumnChunk chunk = group.Columns[c];
                if (chunk.MetaData is not { } column)
                {
                    chunks[c] = new ParquetColumnChunk(chunk.CryptoMetaData?.Path ?? [], -1, null); // encrypted with a key not given
                    continue;
                }
                // Only min_value / max_value: the legacy min / max used a signed byte order for binary.
                Statistics? s = column.Statistics;
                chunks[c] = new ParquetColumnChunk(column.PathInSchema, column.NumValues, s is null ? null : new(s.MinValue, s.MaxValue, s.NullCount))
                {
                    Geospatial = column.GeospatialStatistics is { } geo ? Geospatial(geo) : null,
                };
            }
            rowGroups[g] = new ParquetRowGroup(group.NumRows, chunks) { SortingColumns = tree is null ? [] : Pruning.SortOrders.Declared(group, tree) };
        }
        return rowGroups;
    }

    internal static ParquetGeospatialStatistics Geospatial(GeospatialStatistics geo)
    {
        GeoBox? box = geo.BoundingBox is { } b
            ? new GeoBox(b.XMin, b.XMax, b.YMin, b.YMax,
                b.ZMax is null ? null : b.ZMin, b.ZMin is null ? null : b.ZMax,
                b.MMax is null ? null : b.MMin, b.MMin is null ? null : b.MMax)
            : null;
        List<WkbType> types = [];
        foreach (int code in geo.GeospatialTypes ?? [])
        {
            if (!WkbType.TryFromCode(code, out WkbType type))
            {
                types.Clear(); // a code that is no type: the list tells nothing
                break;
            }
            if (!types.Contains(type)) types.Add(type);
        }
        return new ParquetGeospatialStatistics(box, [.. types]);
    }

    internal static ParquetSchemaElement SchemaElement(SchemaElement e)
    {
        int? scale = null, precision = null, bitWidth = null;
        ParquetTimeUnit? unit = null;
        bool date = false, variant = false, text = false, list = false, map = false, unsigned = false, adjusted = true, time = false;
        string? annotation = null;
        ParquetGeoType? geo = null;
        if (e.LogicalType is { } logical)
        {
            if (logical.Kind is LogicalTypeKind.Geometry or LogicalTypeKind.Geography)
            {
                bool geography = logical.Kind == LogicalTypeKind.Geography;
                geo = new ParquetGeoType(geography, string.IsNullOrEmpty(logical.Crs) ? null : logical.Crs,
                    geography ? (ParquetEdgeInterpolation)(logical.Algorithm ?? EdgeInterpolationAlgorithm.Spherical) : null);
            }
            variant = logical.Kind == LogicalTypeKind.Variant;
            text = logical.Kind is LogicalTypeKind.String or LogicalTypeKind.Enum or LogicalTypeKind.Json;
            list = logical.Kind == LogicalTypeKind.List;
            map = logical.Kind == LogicalTypeKind.Map;
            time = logical.Kind == LogicalTypeKind.Time;
            if (logical.Kind == LogicalTypeKind.Timestamp) adjusted = logical.IsAdjustedToUtc;
            if (logical.Kind == LogicalTypeKind.Integer) unsigned = !logical.IsSigned;
            annotation = logical.Kind switch
            {
                LogicalTypeKind.Uuid => "UUID",
                LogicalTypeKind.Float16 => "FLOAT16",
                LogicalTypeKind.Bson => "BSON",
                LogicalTypeKind.Unknown => "UNKNOWN",
                LogicalTypeKind.Geometry => "GEOMETRY",
                LogicalTypeKind.Geography => "GEOGRAPHY",
                LogicalTypeKind.File => "FILE",
                LogicalTypeKind.FiniteVector => "FINITE_VECTOR",
                _ => null,
            };
            if (logical.Kind == LogicalTypeKind.Decimal)
            {
                scale = logical.Scale;
                precision = logical.Precision;
            }
            date = logical.Kind == LogicalTypeKind.Date;
            if (logical.Kind == LogicalTypeKind.Timestamp) unit = logical.Unit;
            if (logical.Kind == LogicalTypeKind.Integer) bitWidth = logical.BitWidth;
        }
        ConvertedType? converted = e.ConvertedType;
        if (scale is null && converted == ConvertedType.Decimal)
        {
            scale = e.Scale ?? 0;
            precision = e.Precision;
        }
        if (unit is null && converted == ConvertedType.TimestampMillis) unit = ParquetTimeUnit.Millis;
        if (unit is null && converted == ConvertedType.TimestampMicros) unit = ParquetTimeUnit.Micros;
        date |= converted == ConvertedType.Date;
        text |= converted is ConvertedType.Utf8 or ConvertedType.Enum or ConvertedType.Json;
        list |= converted == ConvertedType.List;
        map |= converted is ConvertedType.Map or ConvertedType.MapKeyValue;
        time |= converted is ConvertedType.TimeMillis or ConvertedType.TimeMicros;
        unsigned |= converted is ConvertedType.UInt8 or ConvertedType.UInt16 or ConvertedType.UInt32 or ConvertedType.UInt64;
        if (converted == ConvertedType.Interval) annotation ??= "INTERVAL";
        if (converted == ConvertedType.Bson) annotation ??= "BSON";
        bitWidth ??= converted switch
        {
            ConvertedType.Int8 or ConvertedType.UInt8 => 8,
            ConvertedType.Int16 or ConvertedType.UInt16 => 16,
            ConvertedType.Int32 or ConvertedType.UInt32 => 32,
            ConvertedType.Int64 or ConvertedType.UInt64 => 64,
            _ => null,
        };
        return new ParquetSchemaElement(
            e.Name, (int?)e.Type, (int?)e.Repetition, e.NumChildren ?? 0, e.TypeLength, scale, unit, e.FieldId,
            bitWidth, precision, date, variant, text, list, map, unsigned, adjusted, time, annotation, geo);
    }
}
