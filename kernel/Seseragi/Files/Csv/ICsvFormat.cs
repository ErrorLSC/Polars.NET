using Apache.Arrow.Types;

namespace Kaminari.Seseragi.Files.Csv;

/// <summary>
/// How delimited text is written, and how its values are read whatever is read of them: what the options of one file
/// (<see cref="CsvReadOptions"/>) and of many (<see cref="CsvDatasetOptions"/>) both say, under the same names. What a read reads
/// (columns, rows, a filter) is not in it.
/// </summary>
internal interface ICsvFormat
{
    /// <inheritdoc cref="CsvReadOptions.Separator"/>
    char Separator { get; }

    /// <inheritdoc cref="CsvReadOptions.Quote"/>
    char? Quote { get; }

    /// <inheritdoc cref="CsvReadOptions.LineEnd"/>
    char? LineEnd { get; }

    /// <inheritdoc cref="CsvReadOptions.HasHeader"/>
    bool HasHeader { get; }

    /// <inheritdoc cref="CsvReadOptions.CommentPrefix"/>
    string? CommentPrefix { get; }

    /// <inheritdoc cref="CsvReadOptions.SkipLines"/>
    long SkipLines { get; }

    /// <inheritdoc cref="CsvReadOptions.SkipRows"/>
    long SkipRows { get; }

    /// <inheritdoc cref="CsvReadOptions.SkipRowsAfterHeader"/>
    long SkipRowsAfterHeader { get; }

    /// <inheritdoc cref="CsvReadOptions.NullValues"/>
    IReadOnlyList<string>? NullValues { get; }

    /// <inheritdoc cref="CsvReadOptions.MissingIsNull"/>
    bool MissingIsNull { get; }

    /// <inheritdoc cref="CsvReadOptions.TruncateRaggedLines"/>
    bool TruncateRaggedLines { get; }

    /// <inheritdoc cref="CsvReadOptions.DecimalComma"/>
    bool DecimalComma { get; }

    /// <inheritdoc cref="CsvReadOptions.ThousandsSeparator"/>
    string? ThousandsSeparator { get; }

    /// <inheritdoc cref="CsvReadOptions.TrueValues"/>
    IReadOnlyList<string>? TrueValues { get; }

    /// <inheritdoc cref="CsvReadOptions.FalseValues"/>
    IReadOnlyList<string>? FalseValues { get; }

    /// <inheritdoc cref="CsvReadOptions.TryParseDates"/>
    bool TryParseDates { get; }

    /// <inheritdoc cref="CsvReadOptions.Encoding"/>
    System.Text.Encoding? Encoding { get; }

    /// <inheritdoc cref="CsvReadOptions.InvalidText"/>
    CsvInvalidText InvalidText { get; }

    /// <inheritdoc cref="CsvReadOptions.SchemaOverrides"/>
    IReadOnlyDictionary<string, IArrowType>? SchemaOverrides { get; }

    /// <inheritdoc cref="CsvReadOptions.InferSchemaLength"/>
    int? InferSchemaLength { get; }

    /// <inheritdoc cref="CsvReadOptions.IgnoreErrors"/>
    bool IgnoreErrors { get; }

    /// <inheritdoc cref="CsvReadOptions.RaiseIfEmpty"/>
    bool RaiseIfEmpty { get; }

    /// <inheritdoc cref="CsvReadOptions.ViewTypes"/>
    bool ViewTypes { get; }
}
