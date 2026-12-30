using Apache.Arrow.Types;

namespace Kaminari.Seseragi.Files.Csv;

/// <summary>
/// How <see cref="CsvDataset.Open(string, CsvDatasetOptions?)"/> finds and describes a dataset's files (see
/// <see cref="DatasetOptions"/>), and how they are written, every file alike, each with its own header, skipped lines and
/// comments. What a read reads of them (columns, a filter, rows, batches, threads) is the reader's to be told
/// (<see cref="CsvDataset.OpenReader"/>). The columns are given
/// (<see cref="DatasetOptions.Schema"/>), or inferred from the first records of the first <see cref="InferSchemaFiles"/>
/// files (<see cref="DatasetSchemaMode.FirstFile"/>) or of every file (<see cref="DatasetSchemaMode.UnionByName"/>),
/// united as if they were one file: integers with floats are floats, dates with datetimes datetimes, other mixes strings.
/// Each file's columns are matched by name (their order is free; without a header they are numbered
/// <c>column_1</c>, <c>column_2</c> …) and its values decoded into the dataset's types: a dataset's column a file lacks is an
/// error unless <see cref="DatasetOptions.AllowMissingColumns"/> (then nulls; with it the inferred columns are those
/// of every file inferred, in the order first seen), a file's column the dataset lacks is an error unless
/// <see cref="IgnoreExtraColumns"/>. <see cref="DatasetOptions.AllowLossyCasts"/> and
/// <see cref="DatasetOptions.UnifyDictionaries"/> do not apply.
/// </summary>
public sealed record CsvDatasetOptions : DatasetOptions, ICsvFormat
{
    /// <inheritdoc cref="CsvReadOptions.Separator"/>
    public char Separator { get; init; } = ',';

    /// <inheritdoc cref="CsvReadOptions.Quote"/>
    public char? Quote { get; init; } = '"';

    /// <inheritdoc cref="CsvReadOptions.LineEnd"/>
    public char? LineEnd { get; init; }

    /// <inheritdoc cref="CsvReadOptions.HasHeader"/>
    public bool HasHeader { get; init; } = true;

    /// <inheritdoc cref="CsvReadOptions.CommentPrefix"/>
    public string? CommentPrefix { get; init; }

    /// <inheritdoc cref="CsvReadOptions.SkipLines"/>
    public long SkipLines { get; init; }

    /// <inheritdoc cref="CsvReadOptions.SkipRows"/>
    public long SkipRows { get; init; }

    /// <inheritdoc cref="CsvReadOptions.SkipRowsAfterHeader"/>
    public long SkipRowsAfterHeader { get; init; }

    /// <inheritdoc cref="CsvReadOptions.NullValues"/>
    public IReadOnlyList<string>? NullValues { get; init; }

    /// <inheritdoc cref="CsvReadOptions.MissingIsNull"/>
    public bool MissingIsNull { get; init; } = true;

    /// <inheritdoc cref="CsvReadOptions.TruncateRaggedLines"/>
    public bool TruncateRaggedLines { get; init; }

    /// <inheritdoc cref="CsvReadOptions.DecimalComma"/>
    public bool DecimalComma { get; init; }

    /// <inheritdoc cref="CsvReadOptions.ThousandsSeparator"/>
    public string? ThousandsSeparator { get; init; }

    /// <inheritdoc cref="CsvReadOptions.TrueValues"/>
    public IReadOnlyList<string>? TrueValues { get; init; }

    /// <inheritdoc cref="CsvReadOptions.FalseValues"/>
    public IReadOnlyList<string>? FalseValues { get; init; }

    /// <inheritdoc cref="CsvReadOptions.TryParseDates"/>
    public bool TryParseDates { get; init; } = true;

    /// <inheritdoc cref="CsvReadOptions.Encoding"/>
    public CsvEncoding Encoding { get; init; }

    /// <inheritdoc cref="CsvReadOptions.ViewTypes"/>
    public bool ViewTypes { get; init; } = true;

    /// <summary>Types of some inferred columns, by name (names the files lack are passed over). Cannot be combined with <see cref="DatasetOptions.Schema"/>.</summary>
    public IReadOnlyDictionary<string, IArrowType>? SchemaOverrides { get; init; }

    /// <summary>The records of a file the types are inferred from (100 by default); null reads the whole file first; 0 makes every column a string. A column with a number written with a leading zero there (<c>0001</c>) is text (<see cref="CsvReadOptions.InferSchemaLength"/>).</summary>
    public int? InferSchemaLength { get; init; } = 100;

    /// <summary>
    /// Whether a value that does not fit its column's type is a null instead of an error (off by default; input that is no CSV still is an error). A read's
    /// own options may ask for it too (<see cref="CsvReadOptions.IgnoreErrors"/>).
    /// </summary>
    public bool IgnoreErrors { get; init; }

    /// <summary>Whether files without any record (not even a header) are an error (true) or an empty frame.</summary>
    public bool RaiseIfEmpty { get; init; } = true;

    /// <summary>
    /// The files the columns are inferred from, first in order (10 by default, as dataframe engines take); values of a
    /// later file the types cannot hold are errors. <see cref="DatasetSchemaMode.UnionByName"/> takes every file.
    /// </summary>
    public int InferSchemaFiles { get; init; } = 10;

    /// <summary>Whether a file's columns the dataset does not have are left out (false, the default: an error naming the file and the column).</summary>
    public bool IgnoreExtraColumns { get; init; }

    /// <summary>Whether inference takes numbers with leading zeros as numbers (<see cref="CsvReadOptions.LeadingZerosAreNumbers"/>).</summary>
    internal bool LeadingZerosAreNumbers { get; init; }

    /// <summary>What errors call the options they suggest (<see cref="CsvReadOptions.Names"/>).</summary>
    internal Reading.CsvOptionNames Names { get; init; } = new(nameof(SchemaOverrides), nameof(InferSchemaLength));

    /// <summary>Whether the columns are the members of rows (<see cref="CsvReadOptions.MembersByName"/>).</summary>
    internal bool MembersByName { get; init; }

    /// <summary>The options one file is read with, all of it.</summary>
    internal CsvReadOptions FileOptions() => new()
    {
        Separator = Separator,
        Quote = Quote,
        LineEnd = LineEnd,
        HasHeader = HasHeader,
        CommentPrefix = CommentPrefix,
        SkipLines = SkipLines,
        SkipRows = SkipRows,
        SkipRowsAfterHeader = SkipRowsAfterHeader,
        NullValues = NullValues,
        MissingIsNull = MissingIsNull,
        TruncateRaggedLines = TruncateRaggedLines,
        DecimalComma = DecimalComma,
        ThousandsSeparator = ThousandsSeparator,
        TrueValues = TrueValues,
        FalseValues = FalseValues,
        TryParseDates = TryParseDates,
        Encoding = Encoding,
        SchemaOverrides = SchemaOverrides,
        InferSchemaLength = InferSchemaLength,
        IgnoreErrors = IgnoreErrors,
        RaiseIfEmpty = RaiseIfEmpty,
        ViewTypes = ViewTypes,
        LeadingZerosAreNumbers = LeadingZerosAreNumbers,
        Names = Names,
        MembersByName = MembersByName,
    };

    internal override void Validate()
    {
        base.Validate();
        CsvReader.Check(FileOptions());
        if (Schema is not null && SchemaOverrides is not null) throw new ArgumentException("Give either a schema or schema overrides, not both.", nameof(SchemaOverrides));
        if (InferSchemaFiles < 1) throw new ArgumentOutOfRangeException(nameof(InferSchemaFiles), InferSchemaFiles, "At least one file's records are taken in.");
        if (AllowLossyCasts) throw new ArgumentException("CSV values are decoded into the dataset's types: there is no conversion to allow.", nameof(AllowLossyCasts));
        if (UnifyDictionaries) throw new ArgumentException("CSV values are decoded into the dataset's types: there is no file's dictionary to unify.", nameof(UnifyDictionaries));
    }
}

/// <summary>A file of a CSV dataset (see <see cref="DatasetFile"/>).</summary>
/// <param name="Path">The path, as the store spells it.</param>
/// <param name="Size">The size in bytes, when known (else the store is asked).</param>
/// <param name="PartitionValues">The file's partition values by column (see <see cref="DatasetFile.PartitionValues"/>).</param>
/// <param name="Defaults">The values of columns this file lacks (see <see cref="DatasetFile.Defaults"/>).</param>
public sealed record CsvDatasetFile(string Path, long? Size = null, IReadOnlyDictionary<string, object?>? PartitionValues = null,
    IReadOnlyList<ColumnDefault>? Defaults = null) : DatasetFile(Path, Size, PartitionValues, Defaults);
