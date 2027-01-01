using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Schema;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using static Kaminari.Seseragi.Lakehouse.Delta.FooterStatistics;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// The <c>stats</c> of a data file, from its Parquet footer: the row count, and for the leaves of the columns (struct
/// fields at any depth, nested as Spark nests them; not arrays or maps) the null count and (not for booleans and
/// binary) the minimum and maximum.
/// </summary>
/// <remarks>
/// Only what the footer proves is written: a bound is left out when a row group with values has no bound, a null
/// count when a row group has none. Bounds follow Spark: timestamps cut to milliseconds, a string minimum cut to
/// <see cref="StringPrefixLength"/> characters, a longer string maximum left out (a cut one would not be an upper
/// bound), NaN and infinite bounds left out.
/// </remarks>
public static class FileStatistics
{
    /// <summary>The longest string kept whole in statistics.</summary>
    public const int StringPrefixLength = 32;

    /// <summary>The stats JSON of a data file, for every leaf of the columns (struct fields at any depth; not arrays or maps).</summary>
    /// <param name="metadata">The file footer.</param>
    /// <param name="dataFields">The table columns the file holds (not the partition columns), found in the file by their physical names.</param>
    public static string FromParquet(ParquetMetadata metadata, IReadOnlyList<StructField> dataFields)
    {
        ArgumentNullException.ThrowIfNull(dataFields);
        return FromParquet(metadata, new StatisticsLeaves(StatisticsColumns.Leaves(dataFields, _ => true)));
    }

    /// <summary>
    /// The stats JSON of a data file for the given leaves: paths of fields from a table column down to a field that
    /// is not a struct (see <see cref="IndexedLeaves(IReadOnlyList{StructField}, IReadOnlyDictionary{string, string}?)"/>). Nested fields' statistics nest under their structs, keyed
    /// by physical names, as Spark writes them. A leaf inside a struct counts as null where the struct is null.
    /// </summary>
    /// <param name="metadata">The file footer.</param>
    /// <param name="leaves">The leaves to give statistics for; arrays and maps get none.</param>
    public static string FromParquet(ParquetMetadata metadata, IReadOnlyList<StructField[]> leaves)
    {
        ArgumentNullException.ThrowIfNull(leaves);
        return FromParquet(metadata, new StatisticsLeaves(leaves));
    }

    /// <summary>
    /// <see cref="FromParquet(ParquetMetadata, IReadOnlyList{StructField[]})"/> with the leaves prepared once for the
    /// files of a write.
    /// </summary>
    internal static string FromParquet(ParquetMetadata metadata, StatisticsLeaves leaves)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(leaves);
        LeafPlacement placement = LeafPlacement.Placed(leaves, metadata.Schema, topLevel: false);
        LeafStatistics[] results = Rent(placement.Count);
        try
        {
            GatherParsed(metadata, placement, results);
            return StatisticsText.Render(metadata.RowCount, leaves, results, []);
        }
        finally
        {
            results.AsSpan(0, placement.Count).Clear(); // let the footer's bound arrays go
        }
    }

    /// <summary>
    /// The stats JSON of a data file from its footer as its writer wrote it: read in place from the Thrift bytes (the
    /// schema, shared by the files of a write and placed once; the row counts; the statistics of the leaves' chunks;
    /// nothing else read, nothing parsed into objects). A footer read elsewhere, or bytes not as a valid footer has
    /// them, is read from its metadata (parsed, with the errors of parsing).
    /// </summary>
    internal static string FromFooter(ParquetFooter footer, StatisticsLeaves leaves)
    {
        ArgumentNullException.ThrowIfNull(footer);
        ArgumentNullException.ThrowIfNull(leaves);
        if (footer.HasBytes)
        {
            ReadOnlySpan<byte> thrift = footer.Thrift;
            if (GatherBytes(thrift, leaves, topLevel: false, out _, out LeafStatistics[]? results, out long rows))
                return StatisticsText.Render(rows, leaves, results, thrift);
        }
        return FromParquet(footer.Metadata, leaves);
    }

    /// <summary>The table property naming the columns that get statistics; it takes precedence over the count.</summary>
    public const string StatsColumnsKey = StatisticsColumns.StatsColumnsKey;

    /// <summary>The table property counting the leading leaf columns that get statistics (32 by default, -1 for all).</summary>
    public const string NumIndexedColsKey = StatisticsColumns.NumIndexedColsKey;

    /// <summary>
    /// The leaves whose statistics are written, as Spark selects them: the columns <see cref="StatsColumnsKey"/>
    /// names (dotted for nested fields; a struct names all its fields), else the first <see cref="NumIndexedColsKey"/>
    /// leaves of the data schema in order (32 by default, -1 for all), where every struct field is a leaf and an
    /// array or map is one. Arrays and maps are counted but left out (their statistics cannot be read from a footer).
    /// </summary>
    /// <param name="dataFields">The table columns that are not partition columns, in schema order.</param>
    /// <param name="configuration">The table properties.</param>
    /// <returns>Paths of fields from a column down to the leaf, in schema order.</returns>
    public static List<StructField[]> IndexedLeaves(IReadOnlyList<StructField> dataFields, IReadOnlyDictionary<string, string>? configuration) =>
        StatisticsColumns.IndexedLeaves(dataFields, configuration, includeContainers: false);

    /// <summary>
    /// The entries of <see cref="StatsColumnsKey"/>: comma-separated dotted names, each part possibly in backticks
    /// (a backticked part may hold dots); blank entries skipped.
    /// </summary>
    public static List<IReadOnlyList<string>> StatsColumns(string property) => StatisticsColumns.StatsColumns(property);

    /// <summary>The null count of every top-level column the footer has statistics for, summed over row groups.</summary>
    public static IReadOnlyDictionary<string, long> NullCounts(ParquetMetadata metadata)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        LeafPlacement placement = LeafPlacement.Place(metadata.Schema, metadata.Schema, leaves: null);
        LeafStatistics[] results = Rent(placement.Count);
        GatherParsed(metadata, placement, results);
        return Counts(placement, results);
    }

    /// <summary>
    /// <see cref="NullCounts(ParquetMetadata)"/> of a footer as its writer wrote it, read in place as
    /// <see cref="FromFooter"/> reads it (the schema placed once per write of <paramref name="leaves"/>).
    /// </summary>
    internal static Dictionary<string, long> NullCounts(ParquetFooter footer, StatisticsLeaves leaves)
    {
        ArgumentNullException.ThrowIfNull(footer);
        ArgumentNullException.ThrowIfNull(leaves);
        if (footer.HasBytes && GatherBytes(footer.Thrift, leaves, topLevel: true, out LeafPlacement? placement, out LeafStatistics[]? results, out _))
            return Counts(placement, results);
        ParquetMetadata metadata = footer.Metadata;
        LeafPlacement parsed = LeafPlacement.Placed(leaves, metadata.Schema, topLevel: true);
        LeafStatistics[] counted = Rent(parsed.Count);
        GatherParsed(metadata, parsed, counted);
        return Counts(parsed, counted);
    }

    private static Dictionary<string, long> Counts(LeafPlacement placement, LeafStatistics[] results)
    {
        var counts = new Dictionary<string, long>(StringComparer.Ordinal);
        for (int i = 0; i < placement.Count; i++)
        {
            if (results[i].HasNullCount) counts[placement.Paths[i][0]] = results[i].NullCount;
        }
        results.AsSpan(0, placement.Count).Clear();
        return counts;
    }
}
