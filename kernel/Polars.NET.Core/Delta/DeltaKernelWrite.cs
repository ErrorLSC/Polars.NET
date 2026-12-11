using System.Globalization;
using System.Text;
using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Parquet;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Wrappers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Text;

namespace Polars.NET.Core.Delta;

/// <summary>How a write treats a table that already exists.</summary>
internal enum KernelWriteMode
{
    /// <summary>Fail when the table exists.</summary>
    ErrorIfExists,
    /// <summary>Add the rows to the table.</summary>
    Append,
    /// <summary>Replace the rows of the table.</summary>
    Overwrite,
    /// <summary>Write nothing when the table exists.</summary>
    Ignore,
}

/// <summary>How a write lays out its data files.</summary>
/// <param name="MaxRowsPerFile">The most rows in one file; 0 for no limit.</param>
/// <param name="ApproxBytesPerFile">The approximate in-memory size of the rows of one file (on disk the file is
/// smaller, being compressed); null for the table's <c>delta.targetFileSize</c>, else 128 MiB; 0 for no limit.</param>
/// <param name="Compression">The Parquet compression.</param>
/// <param name="CompressionLevel">The compression level; -1 for the codec's default.</param>
/// <param name="RowGroupSize">Rows per row group; 0 for the engine's default.</param>
/// <param name="DataPageSize">Bytes per data page; 0 for the engine's default.</param>
/// <param name="KeysPreGrouped">The rows come grouped by partition already (lets the sink buffer less).</param>
/// <param name="MaintainOrder">Keep the order of the rows within each file.</param>
/// <param name="SyncOnClose">Sync local files to disk when they are closed.</param>
internal sealed record KernelWriteOptions(
    ulong MaxRowsPerFile = 0,
    ulong? ApproxBytesPerFile = null,
    PlParquetCompression Compression = PlParquetCompression.Snappy,
    int CompressionLevel = -1,
    int RowGroupSize = 0,
    int DataPageSize = 0,
    bool KeysPreGrouped = false,
    bool MaintainOrder = true,
    PlSyncOnClose SyncOnClose = PlSyncOnClose.None,
    Apache.Arrow.Types.TimeUnit? TimeOfDayUnit = null)
{
    /// <summary>The defaults.</summary>
    public static KernelWriteOptions Default { get; } = new();

    /// <summary>The file size Spark compacts toward, and the default here.</summary>
    public const long DefaultTargetFileSize = 128L * 1024 * 1024;
}

/// <summary>
/// Writes rows to a Delta table through the managed kernel: the engine streams the data files (split by partition
/// and size) at paths the kernel names, the kernel reads their statistics from the footers and commits them. The
/// public Delta API and the row-level operations call it.
/// </summary>
internal static class DeltaKernelWrite
{
    /// <summary>The longest string kept whole in statistics; a longer minimum is cut to this many characters.</summary>
    private const int StringStatsLength = 32;

    /// <summary>Writes the rows of <paramref name="data"/> and returns the version committed.</summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="data">The rows; consumed.</param>
    /// <param name="mode">What to do when the table exists.</param>
    /// <param name="partitionBy">Partition columns for a new table; for an existing one they must be its own, or null.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    /// <param name="configuration">Table properties for a new table.</param>
    /// <param name="canEvolve">Schema evolution, as Spark: an append adds the data's new columns (and, with type
    /// widening on, widens column types); an overwrite replaces the schema and partitioning with the data's.</param>
    /// <param name="catalogFeatures">For version 0 of a catalog-managed table at the location its catalog staged (as
    /// Spark's CREATE TABLE AS SELECT): the table features the catalog asks for, on top of those the schema and
    /// properties bring; the caller registers the table afterwards. Null for a table written by path.</param>
    public static long Write(
        string tablePath, LazyFrameHandle data, KernelWriteMode mode, string[]? partitionBy = null, CloudArgs? cloud = null,
        IReadOnlyDictionary<string, string>? configuration = null, bool canEvolve = false, KernelWriteOptions? options = null,
        string[]? clusterBy = null, IReadOnlyList<string>? catalogFeatures = null) =>
        DualMode.Sync(WriteAsync(tablePath, data, mode, partitionBy, cloud, configuration, canEvolve, options, clusterBy, catalogFeatures,
            async: false, default));

    /// <inheritdoc cref="Write"/>
    /// <param name="async">
    /// Whether to run asynchronously: the log read and the commit awaited, the engine's streaming of the files run on a
    /// thread of its own (<see cref="EngineWork"/>). False: all on the calling thread.
    /// </param>
    /// <param name="cancellationToken">
    /// Cancels the write until its commit is sent (the files written are then deleted); a commit sent is not cancelled.
    /// </param>
    public static async ValueTask<long> WriteAsync(
        string tablePath, LazyFrameHandle data, KernelWriteMode mode, string[]? partitionBy, CloudArgs? cloud,
        IReadOnlyDictionary<string, string>? configuration, bool canEvolve, KernelWriteOptions? options,
        string[]? clusterBy, IReadOnlyList<string>? catalogFeatures, bool async, CancellationToken cancellationToken)
    {
        options ??= KernelWriteOptions.Default;
        using LazyFrameHandle owned = data; // consumed by the sink; disposed here when the write fails before it
        IWritableFileSystem store = TableStorage.Open(tablePath, cloud).Store;
        // Data files are deleted again if the write fails before its commit lands.
        var fileSystem = new TrackingFileSystem(store);
        try
        {
            Snapshot? existing = await TryLoadAsync(fileSystem, async, cancellationToken).ConfigureAwait(false);
            if (existing is not null && catalogFeatures is not null)
                throw new DeltaException($"A table already exists at {tablePath}, the location the catalog staged for a new table.");
            if (existing is not null && mode == KernelWriteMode.ErrorIfExists)
                throw new DeltaException($"Table already exists at {tablePath} (a Delta table; the save mode is ErrorIfExists).");

            if (existing is not null && mode == KernelWriteMode.Ignore) return existing.Version;

            // The data's columns and fields spelled as the table spells them, as Spark matches names without regard to
            // case (normalizeColumnNames); an overwrite that may replace the schema keeps the data's.
            using LazyFrameHandle? renamed = existing is null || (mode == KernelWriteMode.Overwrite && canEvolve) ? null : TableNames(data, existing.Schema);
            data = renamed ?? data;

            // Identity columns the data lacks are generated (one the data has is checked to allow it).
            IReadOnlyList<IdentityColumn> identity = existing is null ? [] : IdentityColumns.Of(existing.Schema);
            List<IdentityColumn> generated = [];
            using LazyFrameHandle? withIdentity = identity.Count == 0
                ? null
                : DeltaKernelIdentity.Fill(PolarsWrapper.LazyClone(data), identity, SchemaOf(data), out generated);
            LazyFrameHandle rows = withIdentity ?? data;
            StructType incoming = SchemaOf(rows);
            if (existing is not null) incoming = WithTableMaps(WithTableNames(incoming, existing.Schema), existing.Schema);

            StructType schema;
            string[] partitions;
            Transaction transaction;
            MetadataAction? changed = null; // the metadata change of a write to an existing table
            MetadataAction? created = null; // the metadata of a new table
            if (existing is null)
            {
                partitions = partitionBy ?? [];
                MetadataAction metadata;
                ProtocolAction protocol;
                (metadata, schema, protocol) = NewTableMetadata(incoming, partitions, configuration);
                created = metadata;
                List<StructField[]> clustered = Clustering.Resolve(schema, clusterBy ?? [], partitions, metadata.Configuration);
                if (clustered.Count > 0) protocol = TableFeatures.WithFeatures(protocol, [Clustering.Feature]);
                if (catalogFeatures is not null) protocol = TableFeatures.WithFeatures(protocol, catalogFeatures);
                transaction = catalogFeatures is null
                    ? Transaction.Create(fileSystem, protocol, metadata, "WRITE")
                    // As Spark's saveAsTable through the catalog: an overwrite records itself as a replace.
                    : Transaction.CreateCatalogManaged(
                        fileSystem, protocol, metadata, mode == KernelWriteMode.Overwrite ? "CREATE OR REPLACE TABLE AS SELECT" : "CREATE TABLE AS SELECT")
                        .WithParameter("isManaged", "true");
                if (clustered.Count > 0) transaction.Add(Clustering.DomainFor(clustered.Select(Clustering.PhysicalPath)));
            }
            else
            {
                transaction = Transaction.Start(fileSystem, existing, "WRITE");
                if (mode == KernelWriteMode.Overwrite && canEvolve && !SameShape(existing, incoming, partitionBy ?? []))
                {
                    // overwriteSchema, as Spark: the data's schema replaces the table's, and so does the partitioning:
                    // partitionBy, or none when it is not given (checked against delta-spark 4.4).
                    partitions = partitionBy ?? [];
                    foreach (string column in partitions)
                    {
                        StructField field = incoming.Field(column) ?? throw new DeltaException($"The partition column '{column}' is not in the data.");
                        if (!IsPartitionable(field.Type))
                            throw new DeltaException($"The column '{column}' of type {field.Type} cannot be a partition column.");
                    }
                    changed = SchemaEvolution.Replace(existing.Metadata, incoming, partitions);
                    schema = StructType.Parse(changed.SchemaString);
                    SchemaEvolution.EnsureSupported(existing.Protocol, schema);
                    // The clustering columns stay; under column mapping they now have new physical names.
                    if (ClusteringNames(existing) is { Length: > 0 } names)
                        transaction.Add(Clustering.DomainFor(
                            Clustering.Resolve(schema, names, partitions, changed.Configuration).Select(Clustering.PhysicalPath)));
                }
                else
                {
                    partitions = [.. existing.PartitionColumns];
                    if (partitionBy is not null && !partitionBy.SequenceEqual(partitions))
                        throw new DeltaException(
                            $"The table is partitioned by [{string.Join(", ", partitions)}], not [{string.Join(", ", partitionBy)}]" +
                            (mode == KernelWriteMode.Overwrite ? "; overwrite with schema evolution to change it." : "."));
                    schema = SchemaEvolution.Merge(existing.Metadata, existing.Protocol, incoming, canEvolve, out changed);
                }
            }
            if (existing is not null && clusterBy is { Length: > 0 }
                && !(ClusteringNames(existing) ?? []).SequenceEqual(clusterBy, StringComparer.OrdinalIgnoreCase))
                throw new DeltaException(
                    $"The table is clustered by [{string.Join(", ", ClusteringNames(existing) ?? [])}], not [{string.Join(", ", clusterBy)}]; " +
                    "change the clustering columns with Delta.ClusterBy.");
            transaction.WithParameter("mode", mode switch
            {
                KernelWriteMode.Overwrite => "Overwrite",
                KernelWriteMode.Append => "Append",
                KernelWriteMode.Ignore => "Ignore",
                _ => "ErrorIfExists",
            })
                       .WithParameter("partitionBy", JsonText.StringArray(partitions));

            // The rows streamed in the table's column order and exact types, split by partition and size.
            long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            // The table's properties as of this commit (where files go, which statistics they get).
            IReadOnlyDictionary<string, string> tableProperties = (changed ?? created ?? existing!.Metadata).Configuration;
            List<AddAction> adds = await EngineWork.RunAsync(
                token => StreamFiles(fileSystem, rows, schema, partitions, now, options, tableProperties, token),
                async, cancellationToken).ConfigureAwait(false);
            foreach (AddAction add in adds) transaction.Add(add);
            if (existing is not null)
            {
                // The metadata goes in once the files are written: the identity values generated move the high water marks.
                MetadataAction? final = DeltaKernelIdentity.WithMarks(changed, existing.Metadata, DeltaKernelIdentity.Marks(generated, DeltaKernelIdentity.RowsOf(adds)));
                if (final is not null) transaction.SetMetadata(final);
            }

            if (mode == KernelWriteMode.Overwrite && existing is not null)
            {
                // Replacing the table depends on all of it: a concurrent change to it is a conflict.
                transaction.ReadPredicate(null).ReadFiles(existing.Files);
                foreach (AddAction old in existing.Files)
                {
                    transaction.Add(new RemoveAction
                    {
                        Path = old.Path,
                        DeletionTimestamp = now,
                        DataChange = true,
                        ExtendedFileMetadata = true,
                        PartitionValues = old.PartitionValues,
                        Size = old.Size,
                        DeletionVector = old.DeletionVector,
                        BaseRowId = old.BaseRowId,
                        DefaultRowCommitVersion = old.DefaultRowCommitVersion,
                    });
                }
            }
            long version = await transaction.CommitAsync(null, async, cancellationToken).ConfigureAwait(false);
            await TryCheckpointAsync(fileSystem, tablePath, version, async).ConfigureAwait(false);
            return version;
        }
        finally
        {
            try
            {
                await fileSystem.RollbackAsync(async, CancellationToken.None).ConfigureAwait(false);
            }
            finally
            {
                fileSystem.Dispose();
            }
        }
    }

    /// <summary>
    /// Writes a checkpoint when one is due at <paramref name="version"/>. A checkpoint only speeds up reading: when it
    /// cannot be written the commit stands, and a later commit writes the next one.
    /// </summary>
    /// <remarks>After the commit: not cancelled (the commit stands either way, and a checkpoint begun is finished).</remarks>
    internal static async ValueTask TryCheckpointAsync(IWritableFileSystem fileSystem, string tablePath, long version, bool async)
    {
        CancellationToken none = CancellationToken.None;
        try
        {
            Snapshot snapshot = await Snapshot.LoadAsync(fileSystem, version, async, none).ConfigureAwait(false);
            if (!Checkpoints.IsDue(snapshot)) return;
            await Checkpoints.WriteAsync(fileSystem, snapshot, null, async, none).ConfigureAwait(false);
            // With a new checkpoint, older log files may have become unnecessary.
            await LogCleanup.RunAsync(fileSystem, snapshot, null, async, none).ConfigureAwait(false);
        }
        catch (Exception e) when (e is DeltaException or PolarsException or IOException)
        {
            System.Diagnostics.Trace.TraceWarning($"No checkpoint was written at version {version} of {tablePath}: {e.Message}");
        }
    }

    internal static async ValueTask<Snapshot?> TryLoadAsync(IFileSystem fileSystem, bool async,
        CancellationToken cancellationToken)
    {
        try
        {
            return await Snapshot.LoadAsync(fileSystem, null, async, cancellationToken).ConfigureAwait(false);
        }
        catch (DeltaTableNotFoundException)
        {
            return null;
        }
    }

    /// <summary>The logical names of a table's clustering columns; null when it is not clustered.</summary>
    internal static string[]? ClusteringNames(Snapshot table) =>
        Clustering.PhysicalColumns(table.DomainMetadata) is { } columns
            ? [.. Clustering.Fields(table.Schema, columns).Select(Clustering.LogicalName)]
            : null;

    /// <summary>Whether data of <paramref name="incoming"/> written with <paramref name="partitionBy"/> leaves the table as it is.</summary>
    private static bool SameShape(Snapshot existing, StructType incoming, string[] partitionBy) =>
        partitionBy.SequenceEqual(existing.PartitionColumns)
        && incoming.Fields.Count == existing.Schema.Fields.Count
        && incoming.Fields.Zip(existing.Schema.Fields).All(p => p.First.Name == p.Second.Name && p.First.Type.ToString() == p.Second.Type.ToString());

    /// <summary>
    /// The lowest protocol for the schema and table properties: reader 1 / writer 2, writer 4 for the change data
    /// feed, reader 3 / writer 7 with features listed once a type or property needs a table feature. The protocol
    /// properties (<c>delta.feature.*</c>, <c>delta.minReaderVersion</c>, <c>delta.minWriterVersion</c>) raise it, as
    /// Spark's CREATE TABLE takes them, and are left out of <paramref name="kept"/>, the properties the table keeps.
    /// </summary>
    internal static ProtocolAction ProtocolFor(StructType schema, IReadOnlyDictionary<string, string> configuration, out Dictionary<string, string> kept) =>
        AlterTable.WithProtocolProperties(TypesAndProperties(schema, configuration), configuration, out kept);

    private static ProtocolAction TypesAndProperties(StructType schema, IReadOnlyDictionary<string, string> configuration)
    {
        bool On(string key) => TableFeatures.IsTrue(configuration, key);
        bool ntz = AnyType(schema, t => t is PrimitiveType { Name: PrimitiveType.TimestampNtz });
        bool vectors = On(TableFeatures.EnableDeletionVectorsKey);
        bool changeFeed = On(ChangeFeed.EnableKey);
        bool mapping = TableFeatures.ColumnMappingModeOf(configuration) != ColumnMappingMode.None;
        bool widening = On(SchemaEvolution.EnableTypeWideningKey);
        bool inCommitTimestamps = On(Kaminari.Seseragi.Lakehouse.Delta.Log.CommitTimeline.InCommitTimestampsKey);
        bool v2Checkpoint = configuration.TryGetValue(Checkpoints.PolicyKey, out string? policy) && policy == "v2";
        bool rowTracking = On(RowTracking.EnableKey);
        string[] compat = [.. IcebergCompat.RequiredFeatures(configuration)];

        if (!ntz && !vectors && !widening && !inCommitTimestamps && !v2Checkpoint && !rowTracking && compat.Length == 0)
            return mapping
                ? new ProtocolAction { MinReaderVersion = 2, MinWriterVersion = 5 } // column mapping implies the change data feed's writer 4
                : new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = changeFeed ? 4 : 2 };

        // A feature no legacy version implies: table features, listed from 1/2 up as an ALTER would list them
        // (writer-only features keep reader 1, column mapping alone reader 2).
        List<string> features = [];
        if (changeFeed) features.Add(TableFeatures.ChangeDataFeed);
        if (ntz) features.Add(TableFeatures.TimestampNtz);
        if (vectors) features.Add(TableFeatures.DeletionVectors);
        if (mapping) features.Add(TableFeatures.ColumnMapping);
        if (widening) features.Add(TableFeatures.TypeWidening);
        if (inCommitTimestamps) features.Add(TableFeatures.InCommitTimestamp);
        if (v2Checkpoint) features.Add(TableFeatures.V2Checkpoint);
        if (rowTracking) features.Add(RowTracking.Feature);
        foreach (string feature in compat)
        {
            if (!features.Contains(feature)) features.Add(feature);
        }
        return TableFeatures.WithFeatures(new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 2 }, features);
    }

    /// <summary>
    /// The metadata of a new table, its schema as the table keeps it and its protocol (<see cref="ProtocolFor"/>):
    /// partition columns checked, row tracking columns named when it is on, ids and physical names given under
    /// column mapping.
    /// </summary>
    /// <param name="schema">The columns.</param>
    /// <param name="partitions">The partition columns.</param>
    /// <param name="configuration">The table properties.</param>
    /// <param name="replaced">The metadata of the table this one replaces: its column ids go on (and are kept for
    /// unchanged columns), and its constraints, carried in <paramref name="configuration"/>, are allowed; null for a
    /// new table, whose properties hold no constraint.</param>
    /// <param name="id">The table id; null for a new one.</param>
    internal static (MetadataAction Metadata, StructType Schema, ProtocolAction Protocol) NewTableMetadata(
        StructType schema, string[] partitions, IReadOnlyDictionary<string, string>? configuration,
        MetadataAction? replaced = null, string? id = null)
    {
        if (replaced is null) RefuseConstraintProperties(configuration);
        // IcebergCompat brings what it needs and was not given (column mapping by name, row tracking for version 3).
        configuration = IcebergCompat.ForNewTable(configuration ?? new Dictionary<string, string>(), replaced?.Configuration);
        ProtocolAction protocol = ProtocolFor(schema, configuration, out Dictionary<string, string> kept);
        foreach (string column in partitions)
        {
            StructField field = schema.Field(column) ?? throw new DeltaException($"The partition column '{column}' is not in the data.");
            if (!IsPartitionable(field.Type))
                throw new DeltaException($"The column '{column}' of type {field.Type} cannot be a partition column.");
        }
        var metadata = new MetadataAction
        {
            Id = id ?? Guid.NewGuid().ToString(),
            SchemaString = schema.ToJson(),
            PartitionColumns = partitions,
            Configuration = WithRowTrackingNames(kept),
            CreatedTime = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        };
        FilePrefixes.Validate(metadata.Configuration);
        Intervals.ValidateSet(metadata.Configuration);
        if (TableFeatures.ColumnMappingModeOf(metadata) != ColumnMappingMode.None)
        {
            // Column mapping from the start: every column gets an id and a physical name.
            metadata = replaced is null
                ? SchemaEvolution.Replace(metadata, schema, partitions)
                : SchemaEvolution.Redefine(metadata, schema, partitions, replaced);
            schema = StructType.Parse(metadata.SchemaString);
        }
        return (metadata, schema, protocol);
    }

    /// <summary>
    /// Refuses a constraint given as a table property: it would not be checked (Spark stores it so); AddConstraint
    /// checks it.
    /// </summary>
    internal static void RefuseConstraintProperties(IReadOnlyDictionary<string, string>? configuration)
    {
        if (configuration?.Keys.FirstOrDefault(k => k.StartsWith(Constraints.ConfigurationPrefix, StringComparison.OrdinalIgnoreCase)) is { } constraint)
            throw new DeltaException(AlterTable.ConstraintPropertyRefused(constraint));
    }

    /// <summary>A new table's properties: with row tracking on, the names of its materialized columns too (as Spark).</summary>
    private static IReadOnlyDictionary<string, string> WithRowTrackingNames(IReadOnlyDictionary<string, string> configuration) =>
        configuration.TryGetValue(RowTracking.EnableKey, out string? on) && string.Equals(on, "true", StringComparison.OrdinalIgnoreCase)
            ? RowTracking.WithMaterializedColumnNames(configuration)
            : configuration;

    private static bool AnyType(DeltaType type, Func<DeltaType, bool> test) => test(type) || type switch
    {
        StructType s => s.Fields.Any(f => AnyType(f.Type, test)),
        ArrayType a => AnyType(a.ElementType, test),
        MapType m => AnyType(m.KeyType, test) || AnyType(m.ValueType, test),
        _ => false,
    };

    private static bool IsPartitionable(DeltaType type) =>
        type is DecimalType || type is PrimitiveType { Name: not (PrimitiveType.Binary or PrimitiveType.Variant) };

    // ------------------------------------------------------------------
    // Schema: engine types to Delta types
    // ------------------------------------------------------------------

    internal static StructType SchemaOf(DataFrameHandle df)
    {
        using LazyFrameHandle lf = PolarsWrapper.DataFrameToLazy(PolarsWrapper.CloneDataFrame(df));
        return SchemaOf(lf);
    }

    /// <summary>The Delta schema of a lazy frame's columns, from its plan (nothing is computed).</summary>
    internal static StructType SchemaOf(LazyFrameHandle lf)
    {
        List<StructField> fields = [];
        foreach (var (name, type) in PolarsSchemaExtractor.GetFields(lf))
        {
            using (type)
                fields.Add(new StructField { Name = name, Type = DeltaTypeOf(type, name) });
        }
        return new StructType(fields);
    }

    /// <summary>The Delta type that holds the values of an engine type; the column is cast to it on write.</summary>
    internal static DeltaType DeltaTypeOf(DataTypeHandle type, string column)
    {
        PlDataType kind = PolarsWrapper.GetDataTypeKind(type);
        switch (kind)
        {
            case PlDataType.Boolean: return new PrimitiveType(PrimitiveType.Boolean);
            case PlDataType.Int8: return new PrimitiveType(PrimitiveType.Byte);
            case PlDataType.Int16 or PlDataType.UInt8: return new PrimitiveType(PrimitiveType.Short);
            case PlDataType.Int32 or PlDataType.UInt16: return new PrimitiveType(PrimitiveType.Integer);
            case PlDataType.Int64 or PlDataType.UInt32: return new PrimitiveType(PrimitiveType.Long);
            case PlDataType.Float16 or PlDataType.Float32: return new PrimitiveType(PrimitiveType.Float);
            case PlDataType.Float64: return new PrimitiveType(PrimitiveType.Double);
            case PlDataType.String or PlDataType.Categorical or PlDataType.Enum: return new PrimitiveType(PrimitiveType.String);
            case PlDataType.Binary: return new PrimitiveType(PrimitiveType.Binary);
            case PlDataType.Date: return new PrimitiveType(PrimitiveType.Date);
            case PlDataType.Datetime:
                return new PrimitiveType(string.IsNullOrEmpty(PolarsWrapper.GetTimeZone(type)) ? PrimitiveType.TimestampNtz : PrimitiveType.Timestamp);
            case PlDataType.Decimal:
            {
                PolarsWrapper.GetDecimalInfo(type, out int precision, out int scale);
                if (precision > 38) throw new DeltaException($"The column '{column}' has decimal precision {precision}; Delta allows up to 38.");
                return new DecimalType(precision, scale);
            }
            case PlDataType.List or PlDataType.Array:
            {
                using DataTypeHandle inner = PolarsWrapper.GetInnerType(type);
                return new ArrayType(DeltaTypeOf(inner, column), containsNull: true);
            }
            case PlDataType.Map:
            {
                using DataTypeHandle key = PolarsWrapper.GetMapKeyType(type);
                using DataTypeHandle value = PolarsWrapper.GetMapValueType(type);
                return new MapType(DeltaTypeOf(key, $"{column}.key"), DeltaTypeOf(value, $"{column}.value"), valueContainsNull: true);
            }
            case PlDataType.Struct:
            {
                List<StructField> fields = [];
                ulong count = PolarsWrapper.GetStructLen(type);
                for (ulong i = 0; i < count; i++)
                {
                    PolarsWrapper.GetStructField(type, i, out string name, out DataTypeHandle fieldType);
                    using (fieldType)
                        fields.Add(new StructField { Name = name, Type = DeltaTypeOf(fieldType, $"{column}.{name}") });
                }
                return new StructType(fields);
            }
            default:
                throw new DeltaException(
                    $"The column '{column}' has the type {PolarsWrapper.GetDataTypeString(type)}, which no Delta type holds.");
        }
    }

    /// <summary>
    /// Rejects rows with a null in a column the schema declares <c>nullable: false</c>. A nested field counts only
    /// where the struct holding it is not null, as Spark checks it. Arrays and maps are not checked.
    /// </summary>
    internal static void EnsureNotNull(DataFrameHandle df, StructType schema)
    {
        List<(string Path, Func<ExprHandle> Violation)> checks = [];
        foreach (StructField field in schema.Fields)
            Collect(field, [field.Name], parentsPresent: null);
        if (checks.Count == 0 || PolarsWrapper.DataFrameHeight(df) == 0) return;

        ExprHandle[] exprs = [.. checks.Select((c, i) => PolarsWrapper.Alias(PolarsWrapper.Any(c.Violation(), ignoreNulls: true), $"c{i}"))];
        using JsonDocument row = OneRow(df, exprs);
        string[] violated = [.. checks.Where((_, i) => row.RootElement.GetProperty($"c{i}").ValueKind == JsonValueKind.True).Select(c => c.Path)];
        if (violated.Length > 0)
            throw new DeltaNotNullViolationException(violated);

        void Collect(StructField field, string[] path, Func<ExprHandle>? parentsPresent)
        {
            ExprHandle column() => Access(path);
            if (!field.Nullable)
            {
                Func<ExprHandle>? present = parentsPresent;
                checks.Add((string.Join('.', path), present is null
                    ? () => PolarsWrapper.IsNull(column())
                    : () => PolarsWrapper.And(present(), PolarsWrapper.IsNull(column()))));
            }
            if (field.Type is StructType nested)
            {
                Func<ExprHandle> here = parentsPresent is null
                    ? () => PolarsWrapper.IsNotNull(column())
                    : () => PolarsWrapper.And(parentsPresent(), PolarsWrapper.IsNotNull(column()));
                foreach (StructField child in nested.Fields)
                    Collect(child, [.. path, child.Name], here);
            }
        }

        static ExprHandle Access(string[] path)
        {
            ExprHandle e = PolarsWrapper.Col(path[0]);
            for (int i = 1; i < path.Length; i++) e = PolarsWrapper.StructFieldByName(e, [path[i]]);
            return e;
        }
    }

    /// <summary>The rows in the table's column order, every column cast to the exact type the table reads.</summary>
    internal static DataFrameHandle Normalize(DataFrameHandle df, StructType schema)
    {
        StructType data = SchemaOf(df);
        var exprs = new ExprHandle[schema.Fields.Count];
        for (int i = 0; i < exprs.Length; i++)
        {
            StructField field = schema.Fields[i];
            // A column the data lacks is null (the schema check allowed it).
            ExprHandle value = ByName(data, field.Name) is { } given ? Conformed(PolarsWrapper.Col(given.Name), field.Type, given.Type) : PolarsWrapper.LitNull();
            exprs[i] = PolarsWrapper.Alias(
                DeltaKernelScan.CastTo(value, field.Type, physicalNames: false),
                field.Name);
        }
        LazyFrameHandle lf = PolarsWrapper.DataFrameToLazy(PolarsWrapper.CloneDataFrame(df));
        return PolarsWrapper.LazyCollect(PolarsWrapper.LazySelect(lf, exprs), PlEngine.Auto);
    }

    // ------------------------------------------------------------------
    // Data files
    // ------------------------------------------------------------------

    /// <summary>
    /// Streams the rows of <paramref name="data"/> (consumed) into data files: the engine's partitioned sink splits
    /// them by partition and size and writes each file at a path chosen here; the statistics come from the file
    /// footers afterwards. Nothing is collected, except to check NOT NULL fields inside structs. Columns the data lacks
    /// take their defaults, then generated columns it lacks are computed (one it has is checked, as every constraint).
    /// </summary>
    private static List<AddAction> StreamFiles(
        TrackingFileSystem fileSystem, LazyFrameHandle data, StructType schema, string[] partitions, long now,
        KernelWriteOptions options, IReadOnlyDictionary<string, string>? tableProperties, CancellationToken cancellationToken = default)
    {
        var defaults = DeltaColumnDefaults.Of(schema, DateTimeOffset.UtcNow);
        var generated = DeltaGeneratedColumns.Of(schema);
        string[] present = [.. SchemaOf(data).Fields.Select(f => f.Name)];
        LazyFrameHandle rows = generated.Compute(defaults.Fill(NormalizeLazy(data, schema), defaults.Missing(present)), generated.Missing(present));
        return DataFiles(
            fileSystem, rows, schema, partitions, now, tableProperties,
            checkNotNull: true, options, options.ApproxBytesPerFile ?? TargetFileSize(tableProperties), materialized: null,
            cancellationToken: cancellationToken);
    }

    /// <summary>
    /// Streams the rows of a row-level operation or optimize (table columns, logical names; consumed) into data
    /// files, split by partition and size as a write splits them; statistics from the file footers. No rows, no
    /// files. Under row tracking the rows carry <see cref="DmlTable.RowIdColumns"/>, written as the table's
    /// materialized columns (null where a row takes the file's base id or the commit's version).
    /// </summary>
    /// <param name="schema">The table's schema after the operation (a merge may evolve it).</param>
    /// <param name="checkNotNull">Check the table's NOT NULL columns (rows with new values); rows kept as they
    /// were need no check.</param>
    /// <param name="maxRowsPerFile">The most rows in one file; 0 for no limit.</param>
    /// <param name="approxBytesPerFile">The approximate in-memory size of the rows of one file; null for the
    /// table's <c>delta.targetFileSize</c>, else 128 MiB; 0 for no limit.</param>
    /// <param name="bucketColumn">A column of the rows (not of the table) whose values split the rows into files, as
    /// a partition column would but without directories or partition values (clustering's buckets); null for none.</param>
    /// <param name="properties">The table's properties as of the commit, when the commit changes them (where files go,
    /// which statistics they get); null for the table's current ones.</param>
    /// <param name="checkConstraints">Check the table's CHECK constraints and column invariants on the rows (all but
    /// the rows a DELETE keeps).</param>
    internal static List<AddAction> WriteFiles(
        DmlTable table, LazyFrameHandle rows, StructType schema, long now, bool checkNotNull,
        ulong maxRowsPerFile = 0, ulong? approxBytesPerFile = null, string? bucketColumn = null,
        IReadOnlyDictionary<string, string>? properties = null, bool checkConstraints = true, CancellationToken cancellationToken = default)
    {
        properties ??= table.Snapshot.Metadata.Configuration;
        string[] extra = bucketColumn is null ? table.RowIdColumns : [.. table.RowIdColumns, bucketColumn];
        return DataFiles(
            table.FileSystem, NormalizeLazy(rows, schema, extra), schema, table.PartitionColumns, now, properties, checkNotNull,
            KernelWriteOptions.Default with { MaxRowsPerFile = maxRowsPerFile }, approxBytesPerFile ?? TargetFileSize(properties),
            table.MaterializedRowColumns, bucketColumn, checkConstraints, cancellationToken);
    }

    /// <summary>
    /// Streams change rows (table columns, logical names, then <see cref="DeltaKernelScan.ChangeTypeColumn"/>;
    /// consumed) into change data files under <c>_change_data</c> (or random prefixes, see <see cref="FilePrefixes"/>),
    /// split by partition and size. No rows, no files.
    /// </summary>
    internal static List<CdcAction> WriteChangeFiles(DmlTable table, LazyFrameHandle rows, StructType schema, CancellationToken cancellationToken = default)
    {
        string[] partitions = table.PartitionColumns;
        IReadOnlyDictionary<string, string> properties = table.Snapshot.Metadata.Configuration;
        List<SunkFile> files = SinkFiles(
            table.FileSystem, NormalizeLazy(rows, schema, [.. table.RowIdColumns, DeltaKernelScan.ChangeTypeColumn]), schema, partitions,
            changeData: true, KernelWriteOptions.Default, TargetFileSize(properties), FilePrefixes.ForDataFiles(properties),
            table.MaterializedRowColumns, tableProperties: properties, cancellationToken: cancellationToken);
        try
        {
            return [.. files.Select(f => new CdcAction { Path = EncodeLogPath(f.Relative), PartitionValues = Logged(f.Values, schema, partitions), Size = f.Size })];
        }
        finally
        {
            foreach (SunkFile file in files) file.Footer.Dispose();
        }
    }

    /// <summary>
    /// Data files of normalized rows (consumed), with statistics and NOT NULL checks from their footers, and, with
    /// <paramref name="checkConstraints"/>, the table's CHECK constraints and column invariants checked on every row
    /// as it streams (Spark checks every row it writes, a rewrite's too, except the rows a DELETE keeps).
    /// </summary>
    private static List<AddAction> DataFiles(
        TrackingFileSystem fileSystem, LazyFrameHandle rows, StructType schema, string[] partitions, long now,
        IReadOnlyDictionary<string, string>? tableProperties, bool checkNotNull, KernelWriteOptions options, ulong approxBytesPerFile,
        (string RowId, string CommitVersion)? materialized, string? bucketColumn = null, bool checkConstraints = true,
        CancellationToken cancellationToken = default)
    {
        if (checkConstraints) rows = DeltaConstraintCheck.Apply(rows, schema, tableProperties);
        if (checkNotNull && schema.Fields.Any(f => (f.Type is StructType s && HasNotNullInside(s)) || (!f.Nullable && f.Type is StructType or ArrayType or MapType)))
        {
            // Footers count nulls of primitive columns only (and a null inside a null struct is fine, which they
            // cannot tell apart): check NOT NULL nested columns on the rows.
            using DataFrameHandle collected = PolarsWrapper.LazyCollect(rows, PlEngine.Auto);
            EnsureNotNull(collected, schema);
            rows = PolarsWrapper.DataFrameToLazy(PolarsWrapper.CloneDataFrame(collected));
        }

        int prefixLength = tableProperties is null ? 0 : FilePrefixes.ForDataFiles(tableProperties);
        List<SunkFile> files = SinkFiles(
            fileSystem, rows, schema, partitions, changeData: false, options, approxBytesPerFile, prefixLength, materialized,
            bucketColumn, tableProperties, cancellationToken);

        var adds = new List<AddAction>(files.Count);
        try
        {
            StructField[] dataFields = [.. schema.Fields.Where(f => !partitions.Contains(f.Name))];
            // NOT NULL primitive columns are checked on the footers' null counts (nested ones were checked on the rows).
            StructField[] notNullLeaves = checkNotNull
                ? [.. dataFields.Where(f => !f.Nullable && f.Type is not (StructType or ArrayType or MapType))]
                : [];
            var indexed = new StatisticsLeaves(FileStatistics.IndexedLeaves(dataFields, tableProperties)); // prepared once for the files
            IReadOnlyDictionary<string, string?>? tags = tableProperties is null ? null : IcebergCompat.TagsFor(tableProperties);
            foreach (SunkFile file in files)
            {
                if (notNullLeaves.Length > 0)
                {
                    Dictionary<string, long> nulls = FileStatistics.NullCounts(file.Footer, indexed);
                    string[] violated = [.. notNullLeaves.Where(f => !nulls.TryGetValue(f.PhysicalName, out long n) || n > 0).Select(f => f.Name)];
                    if (violated.Length > 0)
                        throw new DeltaNotNullViolationException(violated);
                }
                adds.Add(new AddAction
                {
                    Path = EncodeLogPath(file.Relative),
                    PartitionValues = Logged(file.Values, schema, partitions),
                    Size = file.Size,
                    ModificationTime = now,
                    DataChange = true,
                    Stats = FileStatistics.FromFooter(file.Footer, indexed),
                    Tags = tags,
                });
            }
        }
        finally
        {
            foreach (SunkFile file in files) file.Footer.Dispose(); // the managed sink's footers: native bytes
        }
        return adds;
    }

    /// <summary>A file the sink wrote: its table-relative path, partition values (logical names), size and footer (disposed once read).</summary>
    private readonly record struct SunkFile(string Relative, Dictionary<string, string?> Values, long Size, ParquetFooter Footer);

    /// <summary>
    /// Sinks normalized rows (consumed; for change data followed by the change type column) as Parquet files named
    /// and placed the way Spark names and places them, each tracked before it is written, and reads back their sizes
    /// and footers. The sink writes no file for no rows.
    /// </summary>
    /// <param name="prefixLength">The length of the random directory of each file, which then replaces the partition
    /// directories and <c>_change_data</c>; 0 for those (see <see cref="FilePrefixes.ForDataFiles"/>).</param>
    private static List<SunkFile> SinkFiles(
        TrackingFileSystem fileSystem, LazyFrameHandle rows, StructType schema, string[] partitions, bool changeData,
        KernelWriteOptions options, ulong approxBytesPerFile, int prefixLength, (string RowId, string CommitVersion)? materialized,
        string? bucketColumn = null, IReadOnlyDictionary<string, string>? tableProperties = null,
        CancellationToken cancellationToken = default)
    {
        StructField[] dataFields = [.. schema.Fields.Where(f => !partitions.Contains(f.Name))];
        // IcebergCompat 2 and 3 (as Delta writes them): the partition columns are in the files too, after the data
        // columns, and materialized row tracking columns carry Iceberg's row lineage field ids.
        bool icebergFiles = tableProperties is not null && IcebergCompat.WritesIcebergFiles(tableProperties);
        StructField[] partitionFields = icebergFiles ? [.. partitions.Select(p => schema.Field(p)!)] : [];
        // The sink keys: the partition columns under their names, or, when they are also written, under names of
        // their own (a physical name may be the logical one).
        string[] keyColumns = icebergFiles ? [.. partitions.Select((_, i) => $"\u0001partition{i}")] : partitions;
        StructField[] lineage = icebergFiles && materialized is var (idColumn, versionColumn)
            ? [IdField(idColumn, IcebergCompat.RowIdFieldId), IdField(versionColumn, IcebergCompat.RowCommitVersionFieldId)]
            : [];
        StructField[] fileFields = [.. dataFields, .. partitionFields, .. lineage];
        // Partition columns under their key names (the sink keys on them and leaves them out of the files), data
        // columns under their physical names (then the partition columns written too), then the materialized row
        // tracking columns, then the change type.
        ExprHandle[] columns =
        [
            .. partitions.Select((p, i) => icebergFiles ? PolarsWrapper.Alias(PolarsWrapper.Col(p), keyColumns[i]) : PolarsWrapper.Col(p)),
            // A bucket column is a sink key like the partition columns: it splits files and is left out of them.
            .. bucketColumn is null ? (ExprHandle[])[] : [PolarsWrapper.Col(bucketColumn)],
            .. dataFields.Select(f => PolarsWrapper.Alias(DeltaKernelScan.Renamed(PolarsWrapper.Col(f.Name), f.Type, toPhysical: true), f.PhysicalName)),
            .. partitionFields.Select(f => PolarsWrapper.Alias(DeltaKernelScan.Renamed(PolarsWrapper.Col(f.Name), f.Type, toPhysical: true), f.PhysicalName)),
            .. materialized is var (rowId, commitVersion)
                ? [PolarsWrapper.Alias(PolarsWrapper.Col(DeltaKernelScan.RowIdColumn), rowId),
                   PolarsWrapper.Alias(PolarsWrapper.Col(DeltaKernelScan.RowCommitVersionColumn), commitVersion)]
                : (ExprHandle[])[],
            .. changeData ? [PolarsWrapper.Col(DeltaKernelScan.ChangeTypeColumn)] : (ExprHandle[])[],
        ];
        using LazyFrameHandle shaped = PolarsWrapper.LazySelect(rows, columns); // consumed by the sink

        List<(string Relative, Dictionary<string, string?> Values)> written = [];
        string suffix = CodecSuffix(options.Compression);
        string[] notNullPartitions = [.. partitions.Where(p => !schema.Field(p)!.Nullable)];
        string[] sinkKeys = bucketColumn is null ? keyColumns : [.. keyColumns, bucketColumn];
        // The managed writer, into any store (one that cannot stream holds each file in native memory until it is
        // published, counted against the sink's memory budget): files paired with their partition values by path.
        ManagedSink.SinkResult sunk = ManagedSink.Sink(
            fileSystem, shaped, sinkKeys, options.KeysPreGrouped, fileFields, Describe, PathFor, options, approxBytesPerFile, cancellationToken);
        if (sunk.ClosedForMemory > 0)
            System.Diagnostics.Trace.TraceInformation($"{sunk.ClosedForMemory} data files were closed before their target size to hold the memory the open files take.");
        Dictionary<string, Dictionary<string, string?>> valuesOf = written.ToDictionary(w => w.Relative, w => w.Values, StringComparer.Ordinal);
        try
        {
            return [.. sunk.Files.Select(f => new SunkFile(f.Relative, valuesOf[f.Relative], f.Size, f.Footer!))]; // Parquet files: footers
        }
        catch
        {
            foreach (ManagedSink.Written file in sunk.Files) file.Footer?.Dispose();
            throw;
        }

        // The partition values of the rows whose key values are the one row of `keys` (none without sink keys),
        // checked against the table's NOT NULL partition columns.
        Dictionary<string, string?> Describe(DataFrameHandle? keys)
        {
            Dictionary<string, string?> values = PartitionValues(keys, schema, partitions, keyColumns);
            foreach (string p in notNullPartitions)
            {
                if (values[p] is null)
                    throw new DeltaNotNullViolationException([p]);
            }
            return values;
        }

        // Names file `index` of the partition of these values, tracked before it is written (deleted again if the
        // operation fails).
        string PathFor(Dictionary<string, string?> values, long index)
        {
            string directory = prefixLength > 0
                ? FilePrefixes.New(prefixLength) + "/"
                : (changeData ? "_change_data/" : "") + string.Concat(partitions.Select(p =>
                    $"{HivePaths.Escape(schema.Field(p)!.PhysicalName)}={HivePaths.Escape(values[p] ?? HivePaths.NullValue)}/"));
            // Spark's names: part-00000-UUID-c000.snappy.parquet, in a partitioned table (Spark's dynamic
            // partition writer) part-00000-UUID.c000.snappy.parquet, and cdc-00000-UUID.c000.snappy.parquet.
            string relative = changeData
                ? $"{directory}cdc-{index:D5}-{Guid.NewGuid()}.c000{suffix}"
                : $"{directory}part-{index:D5}-{Guid.NewGuid()}{(partitions.Length > 0 ? '.' : '-')}c000{suffix}";
            fileSystem.Track(relative);
            written.Add((relative, values));
            return relative;
        }
    }

    /// <summary>A long column of the files with a Parquet field id of its own (a materialized row tracking column).</summary>
    private static StructField IdField(string name, int id) => new()
    {
        Name = name, Type = new PrimitiveType(PrimitiveType.Long), Nullable = true,
        Metadata = new Dictionary<string, string> { [StructField.ColumnIdKey] = id.ToString(System.Globalization.CultureInfo.InvariantCulture) },
    };

    /// <summary>
    /// The data's schema with maps where the table has them: where the table has a map (at any depth) and the data a
    /// list of two-field structs (how data without a map type holds one), the data's is taken as a map of the fields'
    /// types (by position, whatever their names); the data's own maps are looked into. Other types are left as they
    /// are, for the schema check to judge.
    /// </summary>
    internal static StructType WithTableMaps(StructType data, StructType table) => (StructType)Shaped(data, table);

    /// <summary>
    /// The data's top-level columns renamed (null when none is) to the table's spelling where they match one without
    /// regard to case; nested fields are matched so by <see cref="WithTableNames"/> and <see cref="NormalizeLazy"/>.
    /// </summary>
    private static LazyFrameHandle? TableNames(LazyFrameHandle data, StructType table)
    {
        StructType given = SchemaOf(data);
        StructType named = WithTableNames(given, table);
        int[] changed = [.. Enumerable.Range(0, given.Fields.Count).Where(i => given.Fields[i].Name != named.Fields[i].Name)];
        return changed.Length == 0
            ? null
            : PolarsWrapper.LazyRename(PolarsWrapper.LazyClone(data), [.. changed.Select(i => given.Fields[i].Name)], [.. changed.Select(i => named.Fields[i].Name)], strict: true);
    }

    /// <summary>
    /// The data's schema with its column and field names spelled as the table spells them, at any depth (Spark's
    /// normalizeColumnNames: names match without regard to case); names the table lacks stay as they are.
    /// </summary>
    /// <exception cref="DeltaException">Two columns or fields of one struct differ only in case.</exception>
    internal static StructType WithTableNames(StructType data, StructType table) => (StructType)Named(data, table, null);

    private static DeltaType Named(DeltaType data, DeltaType table, string? path)
    {
        switch (data, table)
        {
            case (StructType fields, StructType tableFields):
                if (fields.Fields.GroupBy(f => f.Name, StringComparer.OrdinalIgnoreCase).FirstOrDefault(g => g.Count() > 1) is { } twins)
                    throw new DeltaException(
                        $"The data has the columns {string.Join(" and ", twins.Select(f => Shown(f.Name)))}, which differ only in case: Delta matches "
                        + "column names without regard to case; rename one of them.");
                return new StructType([.. fields.Fields.Select(f => ByName(tableFields, f.Name) is { } t
                    ? new StructField { Name = t.Name, Type = Named(f.Type, t.Type, Path(t.Name)), Nullable = f.Nullable, Metadata = f.Metadata, JsonMetadataKeys = f.JsonMetadataKeys }
                    : f)]);
            case (ArrayType array, ArrayType tableArray):
                return new ArrayType(Named(array.ElementType, tableArray.ElementType, path), array.ContainsNull);
            case (MapType map, MapType tableMap):
                return new MapType(Named(map.KeyType, tableMap.KeyType, path), Named(map.ValueType, tableMap.ValueType, path), map.ValueContainsNull);
            default:
                return data;
        }

        string Path(string name) => path is null ? name : $"{path}.{name}";
        string Shown(string name) => $"'{Path(name)}'";
    }

    /// <summary>A struct's field by name: as spelled, else in any case.</summary>
    private static StructField? ByName(StructType type, string name) =>
        type.Field(name) ?? type.Fields.FirstOrDefault(f => string.Equals(f.Name, name, StringComparison.OrdinalIgnoreCase));

    private static DeltaType Shaped(DeltaType data, DeltaType table) => (data, table) switch
    {
        (ArrayType { ElementType: StructType { Fields.Count: 2 } entry }, MapType map) =>
            new MapType(Shaped(entry.Fields[0].Type, map.KeyType), Shaped(entry.Fields[1].Type, map.ValueType), map.ValueContainsNull),
        (MapType dataMap, MapType map) =>
            new MapType(Shaped(dataMap.KeyType, map.KeyType), Shaped(dataMap.ValueType, map.ValueType), dataMap.ValueContainsNull),
        (ArrayType array, ArrayType tableArray) => new ArrayType(Shaped(array.ElementType, tableArray.ElementType), array.ContainsNull),
        (StructType fields, StructType tableFields) => new StructType([.. fields.Fields.Select(f => tableFields.Field(f.Name) is { } t
            ? new StructField { Name = f.Name, Type = Shaped(f.Type, t.Type), Nullable = f.Nullable, Metadata = f.Metadata, JsonMetadataKeys = f.JsonMetadataKeys }
            : f)]),
        _ => data,
    };

    /// <summary>
    /// A column's data in the shape of the table's type, for the strict cast to it: a list of two-field structs where
    /// the table has a map becomes a map of entries named <c>key</c> and <c>value</c> by position (a write takes it as a
    /// map, whatever the fields' names, while the cast matches struct fields by name; a key repeated in a list keeps
    /// its last value, as Polars builds maps), maps are rebuilt through their entries where their contents need it,
    /// and each struct rebuilt in the table's fields and
    /// their order, a field the data lacks null (schema evolution added it; the engine's strict cast takes only the same
    /// fields in the same order). At any depth: array elements, map values, struct fields.
    /// </summary>
    private static ExprHandle Conformed(ExprHandle column, DeltaType table, DeltaType data)
    {
        if (!Reshaped(table, data)) return column;
        switch (table, data)
        {
            case (MapType m, ArrayType { ElementType: StructType { Fields: [var k, var v] } }):
            {
                ExprHandle entry = PolarsWrapper.StructRenameFields(PolarsWrapper.Col(""), ["key", "value"]);
                ExprHandle key = PolarsWrapper.Alias(Conformed(PolarsWrapper.StructFieldByName(PolarsWrapper.CloneExpr(entry), ["key"]), m.KeyType, k.Type), "key");
                ExprHandle value = PolarsWrapper.Alias(Conformed(PolarsWrapper.StructFieldByName(entry, ["value"]), m.ValueType, v.Type), "value");
                return PolarsWrapper.ListEval(column, PolarsWrapper.AsStruct([key, value]));
            }
            case (MapType m, MapType d):
            {
                ExprHandle key = PolarsWrapper.Alias(Conformed(PolarsWrapper.StructFieldByName(PolarsWrapper.Col(""), ["key"]), m.KeyType, d.KeyType), "key");
                ExprHandle value = PolarsWrapper.Alias(Conformed(PolarsWrapper.StructFieldByName(PolarsWrapper.Col(""), ["value"]), m.ValueType, d.ValueType), "value");
                return PolarsWrapper.ListToMap(PolarsWrapper.ListEval(PolarsWrapper.MapEntries(column), PolarsWrapper.AsStruct([key, value])));
            }
            case (ArrayType a, ArrayType d):
                return PolarsWrapper.ListEval(column, Conformed(PolarsWrapper.Col(""), a.ElementType, d.ElementType));
            case (StructType s, StructType d):
            {
                ExprHandle[] fields =
                [
                    .. s.Fields.Select(f => PolarsWrapper.Alias(
                        ByName(d, f.Name) is { } given
                            ? Conformed(PolarsWrapper.StructFieldByName(PolarsWrapper.CloneExpr(column), [given.Name]), f.Type, given.Type)
                            : NullOf(f.Type),
                        f.Name)),
                ];
                // Rebuilt field by field, so a null struct is put back explicitly.
                return PolarsWrapper.IfElse(PolarsWrapper.IsNull(column), PolarsWrapper.LitNull(), PolarsWrapper.AsStruct(fields));
            }
            default:
                return column;
        }

        static ExprHandle NullOf(DeltaType type)
        {
            using DataTypeHandle t = DeltaKernelScan.EngineType(type);
            return PolarsWrapper.ExprCast(PolarsWrapper.LitNull(), PolarsWrapper.DataTypeExprFromDataType(t), strict: true, wrapNumerical: false);
        }
    }

    /// <summary>
    /// Whether the data must be reshaped for the table's type (see <see cref="Conformed"/>): a map in the table's type,
    /// or a struct whose fields are not the table's, in its order.
    /// </summary>
    private static bool Reshaped(DeltaType table, DeltaType data) => (table, data) switch
    {
        (MapType m, MapType d) => Reshaped(m.KeyType, d.KeyType) || Reshaped(m.ValueType, d.ValueType),
        (MapType, _) => true,
        (ArrayType a, ArrayType d) => Reshaped(a.ElementType, d.ElementType),
        (StructType s, StructType d) =>
            !s.Fields.Select(f => f.Name).SequenceEqual(d.Fields.Select(f => f.Name), StringComparer.Ordinal)
            || s.Fields.Any(f => Reshaped(f.Type, ByName(d, f.Name)!.Type)),
        _ => false,
    };

    /// <summary>Partition values as the log keys them: by physical column name.</summary>
    private static Dictionary<string, string?> Logged(Dictionary<string, string?> values, StructType schema, string[] partitions) =>
        partitions.ToDictionary(p => schema.Field(p)!.PhysicalName, p => values[p]);

    private static bool HasNotNullInside(StructType type) =>
        type.Fields.Any(f => !f.Nullable || (f.Type is StructType s && HasNotNullInside(s)));

    /// <summary>
    /// The file size the table aims at: <c>delta.targetFileSize</c> as a byte count (delta-rs) or a size such as
    /// <c>128mb</c> (as Spark reads a size: 1024-based), else 128 MiB.
    /// </summary>
    /// <exception cref="DeltaException">The property is set to something that is not a positive size.</exception>
    internal static ulong TargetFileSize(IReadOnlyDictionary<string, string>? properties)
    {
        if (properties is null || !properties.TryGetValue("delta.targetFileSize", out string? text))
            return KernelWriteOptions.DefaultTargetFileSize;
        if (!ByteSizes.TryParseSpark(text, out long bytes) || bytes == 0)
            throw new DeltaException($"The table property delta.targetFileSize is '{text}', which is not a size (such as 134217728 or 128mb).");
        return (ulong)bytes;
    }

    /// <summary>The file name ending Spark gives a codec.</summary>
    private static string CodecSuffix(PlParquetCompression compression) => compression switch
    {
        PlParquetCompression.Uncompressed => ".parquet",
        PlParquetCompression.Snappy => ".snappy.parquet",
        PlParquetCompression.Gzip => ".gz.parquet",
        PlParquetCompression.Brotli => ".br.parquet",
        PlParquetCompression.ZSTD => ".zstd.parquet",
        PlParquetCompression.Lz4Raw => ".lz4raw.parquet",
        _ => ".parquet",
    };

    /// <summary>
    /// The rows (consumed) in the table's column order, every column cast to the exact type the table reads,
    /// followed by the <paramref name="extraColumns"/> as they are.
    /// </summary>
    internal static LazyFrameHandle NormalizeLazy(LazyFrameHandle lf, StructType schema, string[]? extraColumns = null)
    {
        StructType data = SchemaOf(lf);
        var exprs = new ExprHandle[schema.Fields.Count + (extraColumns?.Length ?? 0)];
        for (int i = 0; i < schema.Fields.Count; i++)
        {
            StructField field = schema.Fields[i];
            // A column the data lacks is null (the schema check allowed it).
            ExprHandle value = ByName(data, field.Name) is { } given ? Conformed(PolarsWrapper.Col(given.Name), field.Type, given.Type) : PolarsWrapper.LitNull();
            exprs[i] = PolarsWrapper.Alias(
                DeltaKernelScan.CastTo(value, field.Type, physicalNames: false),
                field.Name);
        }
        for (int i = 0; i < (extraColumns?.Length ?? 0); i++) exprs[schema.Fields.Count + i] = PolarsWrapper.Col(extraColumns![i]);
        return PolarsWrapper.LazySelect(lf, exprs);
    }

    /// <summary>A table-relative file path as the log writes it: a URI path, percent-encoded.</summary>
    private static string EncodeLogPath(string relative) =>
        string.Join('/', relative.Split('/').Select(segment => Uri.EscapeDataString(segment).Replace("%3D", "=")));

    /// <summary>The partition values of one group in the text form of the log; null for a null value.</summary>
    private static Dictionary<string, string?> PartitionValues(DataFrameHandle? group, StructType schema, string[] partitions, string[]? columns = null)
    {
        var values = new Dictionary<string, string?>(StringComparer.Ordinal);
        if (partitions.Length == 0 || group is null) return values;

        // The frame's column of each partition column: under its own name, or the one given.
        columns ??= partitions;
        string ColumnOf(string p) => columns[Array.IndexOf(partitions, p)];
        string[] floating = [.. partitions.Where(p => schema.Field(p)!.Type is PrimitiveType { Name: PrimitiveType.Float or PrimitiveType.Double })];
        ExprHandle[] exprs =
        [
            .. partitions.Select(p => PolarsWrapper.Alias(PolarsWrapper.First(Comparable(ColumnOf(p), schema.Field(p)!.Type), ignoreNulls: false), p)),
            .. floating.Select(p => PolarsWrapper.Alias(PolarsWrapper.First(NonFinite(ColumnOf(p)), ignoreNulls: false), NonFiniteKey(p))),
        ];
        using JsonDocument row = OneRow(group, exprs);
        foreach (string p in partitions)
        {
            JsonElement v = row.RootElement.GetProperty(p);
            values[p] = v.ValueKind == JsonValueKind.Null ? null : FormatValue(v, schema.Field(p)!.Type, forStatistics: false);
            if (values[p] is { Length: 0 }) values[p] = null; // an empty string partition is null, as Spark writes it
        }
        // NaN and the infinities, which JSON has no number for (the engine writes them as null), as Spark writes them.
        foreach (string p in floating)
        {
            if (row.RootElement.GetProperty(NonFiniteKey(p)).GetString() is { } text) values[p] = text;
        }
        return values;

        static string NonFiniteKey(string p) => "\u0001nonfinite:" + p;
    }

    /// <summary>
    /// A floating column's NaN and infinities as Spark writes them in partition values (Java's <c>Double.toString</c>:
    /// <c>NaN</c>, <c>Infinity</c>, <c>-Infinity</c>), null for every other value.
    /// </summary>
    private static ExprHandle NonFinite(string column) =>
        PolarsWrapper.IfElse(PolarsWrapper.ExprIsNan(PolarsWrapper.Col(column)), PolarsWrapper.Lit("NaN"),
            PolarsWrapper.IfElse(PolarsWrapper.Eq(PolarsWrapper.Col(column), PolarsWrapper.Lit(double.PositiveInfinity)), PolarsWrapper.Lit("Infinity"),
                PolarsWrapper.IfElse(PolarsWrapper.Eq(PolarsWrapper.Col(column), PolarsWrapper.Lit(double.NegativeInfinity)), PolarsWrapper.Lit("-Infinity"),
                    PolarsWrapper.LitNull())));

    /// <summary>The <c>stats</c> JSON of a data file: row count, and per column minimum, maximum and null count.</summary>
    internal static string Statistics(DataFrameHandle group, StructField[] fields)
    {
        List<ExprHandle> exprs = [];
        List<StructField> withBounds = [];
        List<StructField> leaves = [];
        foreach (StructField field in fields)
        {
            if (field.Type is StructType or ArrayType or MapType) continue; // statistics of top-level leaves only
            leaves.Add(field);
            exprs.Add(PolarsWrapper.Alias(PolarsWrapper.NullCount(PolarsWrapper.Col(field.Name)), "n:" + field.Name));
            if (field.Type is DecimalType || field.Type is PrimitiveType { Name: not (PrimitiveType.Boolean or PrimitiveType.Binary) })
            {
                withBounds.Add(field);
                exprs.Add(PolarsWrapper.Alias(PolarsWrapper.Min(Comparable(field.Name, field.Type)), "lo:" + field.Name));
                exprs.Add(PolarsWrapper.Alias(PolarsWrapper.Max(Comparable(field.Name, field.Type)), "hi:" + field.Name));
            }
        }

        long rows = PolarsWrapper.DataFrameHeight(group);
        using var buffer = new Kaminari.Sazanami.Buffers.NativeBufferWriter(1024);
        using (var json = new Utf8JsonWriter(buffer, Kaminari.Seseragi.Lakehouse.Delta.Actions.ActionWriter.JsonOptions))
        {
            json.WriteStartObject();
            json.WriteNumber("numRecords", rows);
            if (exprs.Count > 0)
            {
                using JsonDocument row = OneRow(group, [.. exprs]);
                JsonElement r = row.RootElement;
                WriteBounds(json, "minValues", withBounds, f => r.GetProperty("lo:" + f.Name), isMax: false);
                WriteBounds(json, "maxValues", withBounds, f => r.GetProperty("hi:" + f.Name), isMax: true);
                json.WriteStartObject("nullCount");
                foreach (StructField f in leaves) json.WriteNumber(f.PhysicalName, r.GetProperty("n:" + f.Name).GetInt64());
                json.WriteEndObject();
            }
            json.WriteEndObject();
        }
        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    private static void WriteBounds(Utf8JsonWriter json, string section, List<StructField> fields, Func<StructField, JsonElement> value, bool isMax)
    {
        json.WriteStartObject(section);
        foreach (StructField field in fields)
        {
            JsonElement v = value(field);
            if (v.ValueKind == JsonValueKind.Null) continue;
            if (field.Type is PrimitiveType { Name: PrimitiveType.String })
            {
                string s = v.GetString()!;
                // A cut minimum is still a lower bound; a cut maximum would not be an upper bound, so it is left out.
                if (s.Length > StringStatsLength)
                {
                    if (isMax) continue;
                    s = s[..StringStatsLength];
                    if (char.IsHighSurrogate(s[^1])) s = s[..^1];
                }
                json.WriteString(field.PhysicalName, s);
                continue;
            }
            if (v.ValueKind == JsonValueKind.Number && field.Type is PrimitiveType { Name: PrimitiveType.Float or PrimitiveType.Double }
                && !double.IsFinite(v.GetDouble()))
                continue;
            string? text = FormatValue(v, field.Type, forStatistics: true);
            if (text is null) continue;
            json.WritePropertyName(field.PhysicalName);
            if (field.Type is DecimalType || field.Type is PrimitiveType { Name: PrimitiveType.Byte or PrimitiveType.Short or PrimitiveType.Integer or PrimitiveType.Long or PrimitiveType.Float or PrimitiveType.Double })
                json.WriteRawValue(text);
            else
                json.WriteStringValue(text);
        }
        json.WriteEndObject();
    }

    /// <summary>A column in a form whose JSON is exact: dates as day numbers, timestamps as microseconds.</summary>
    private static ExprHandle Comparable(string column, DeltaType type)
    {
        PlDataType? as_ = type switch
        {
            PrimitiveType { Name: PrimitiveType.Date } => PlDataType.Int32,
            PrimitiveType { Name: PrimitiveType.Timestamp or PrimitiveType.TimestampNtz } => PlDataType.Int64,
            _ => null,
        };
        ExprHandle col = PolarsWrapper.Col(column);
        if (as_ is not PlDataType target) return col;
        using DataTypeHandle t = PolarsWrapper.NewPrimitiveType((int)target);
        return PolarsWrapper.ExprCast(col, PolarsWrapper.DataTypeExprFromDataType(t), strict: true, wrapNumerical: false);
    }

    /// <summary>A value as the log writes it, from the JSON of its <see cref="Comparable"/> form.</summary>
    private static string? FormatValue(JsonElement v, DeltaType type, bool forStatistics)
    {
        switch (type)
        {
            case PrimitiveType { Name: PrimitiveType.Date }:
                return SparkDates.FormatDate(v.GetInt32());
            case PrimitiveType { Name: PrimitiveType.Timestamp } when !forStatistics:
                // As Delta writes a partition instant since 3.3: UTC with its zone, all microseconds.
                return SparkDates.FormatUtcPartition(v.GetInt64());
            case PrimitiveType { Name: PrimitiveType.TimestampNtz } when !forStatistics:
                return SparkDates.FormatNtzPartition(v.GetInt64());
            case PrimitiveType { Name: PrimitiveType.Timestamp or PrimitiveType.TimestampNtz } p:
            {
                DateTime t = DateTime.UnixEpoch.AddTicks(v.GetInt64() * 10);
                bool utc = p.Name == PrimitiveType.Timestamp;
                // Statistics keep milliseconds (readers allow for the cut).
                return t.AddTicks(-(t.Ticks % TimeSpan.TicksPerMillisecond)).ToString(utc ? "yyyy-MM-dd'T'HH:mm:ss.fff'Z'" : "yyyy-MM-dd'T'HH:mm:ss.fff", CultureInfo.InvariantCulture);
            }
            case PrimitiveType { Name: PrimitiveType.Boolean }:
                return v.GetBoolean() ? "true" : "false";
            default:
                return v.ValueKind == JsonValueKind.String ? v.GetString() : v.GetRawText();
        }
    }

    internal static JsonDocument OneRow(DataFrameHandle df, ExprHandle[] exprs)
    {
        LazyFrameHandle lf = PolarsWrapper.LazySelect(PolarsWrapper.DataFrameToLazy(PolarsWrapper.CloneDataFrame(df)), exprs);
        using DataFrameHandle result = PolarsWrapper.LazyCollect(lf, PlEngine.Auto);
        using NativeBuffer buffer = Json.ManagedJson.WriteJsonNativeMemory(result, PlJsonFormat.JsonLines);
        return JsonDocument.Parse(buffer.Memory.ToArray()); // the document keeps its memory; the buffer does not outlive this call
    }
}
