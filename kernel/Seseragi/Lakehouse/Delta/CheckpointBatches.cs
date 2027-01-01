using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// The rows of a classic checkpoint appended action by action straight into native Arrow builders (one row per
/// action, its own column set, the others null), exported as batches of at most <see cref="BatchRows"/> rows: no row
/// dictionaries, no boxed values, no managed buffers.
/// </summary>
internal sealed class CheckpointBatches : IDisposable
{
    /// <summary>The rows of one batch (a batch's buffers are held until the writer has encoded them).</summary>
    public const int BatchRows = 16_384;

    private readonly Apache.Arrow.Schema _schema;
    private readonly NativeStructBuilder _root;
    private readonly ProtocolColumns _protocol;
    private readonly MetadataColumns _metadata;
    private readonly TxnColumns _txn;
    private readonly DomainColumns _domain;
    private readonly AddColumns _add;
    private readonly RemoveColumns _remove;
    private readonly CheckpointStatistics.NativeWriter? _typed;

    /// <param name="schema">The checkpoint's Arrow schema (of its Parquet nodes); its columns are found by name, here and only here.</param>
    /// <param name="typed">The typed columns of add, when it has them.</param>
    public CheckpointBatches(Apache.Arrow.Schema schema, CheckpointStatistics? typed)
    {
        _schema = schema;
        _root = (NativeStructBuilder)NativeColumnBuilder.Create(new Apache.Arrow.Types.StructType([.. schema.FieldsList]));
        _protocol = new(_root.Child<NativeStructBuilder>("protocol"));
        _metadata = new(_root.Child<NativeStructBuilder>("metaData"));
        _txn = new(_root.Child<NativeStructBuilder>("txn"));
        _domain = new(_root.Child<NativeStructBuilder>("domainMetadata"));
        var add = _root.Child<NativeStructBuilder>("add");
        _add = new(add);
        _remove = new(_root.Child<NativeStructBuilder>("remove"));
        if (typed is not null)
        {
            _typed = new CheckpointStatistics.NativeWriter(typed,
                add.Find<NativeStructBuilder>(CheckpointStatistics.PartitionsName), add.Child<NativeStructBuilder>(CheckpointStatistics.StatsName));
        }
    }

    /// <summary>The rows appended since the last export.</summary>
    public long Rows => _root.Length;

    /// <summary>The rows appended since the last export, as a batch over native memory; the builders start over.</summary>
    public RecordBatch Export() => _root.ExportBatch(_schema);

    public void Dispose()
    {
        _typed?.Dispose();
        _root.Dispose();
    }

    /// <summary>Opens a row of the column: every other top-level column is null in it.</summary>
    private void Begin(NativeStructBuilder column)
    {
        foreach (NativeColumnBuilder other in _root.Children)
        {
            if (other != column) other.AppendNull();
        }
    }

    private void End(NativeStructBuilder action)
    {
        action.EndStruct();
        _root.EndStruct();
    }

    public void AppendProtocol(ProtocolAction p)
    {
        ProtocolColumns c = _protocol;
        Begin(c.Row);
        I32(c.MinReaderVersion, p.MinReaderVersion);
        I32(c.MinWriterVersion, p.MinWriterVersion);
        Strings(c.ReaderFeatures, p.ReaderFeatures);
        Strings(c.WriterFeatures, p.WriterFeatures);
        End(c.Row);
    }

    public void AppendMetadata(MetadataAction m)
    {
        MetadataColumns c = _metadata;
        Begin(c.Row);
        Str(c.Id, m.Id);
        Str(c.Name, m.Name);
        Str(c.Description, m.Description);
        Str(c.FormatProvider, m.FormatProvider);
        Map(c.FormatOptions, m.FormatOptions);
        c.Format.EndStruct();
        Str(c.SchemaString, m.SchemaString);
        Strings(c.PartitionColumns, m.PartitionColumns);
        Map(c.Configuration, m.Configuration);
        I64(c.CreatedTime, m.CreatedTime);
        End(c.Row);
    }

    public void AppendTxn(TxnAction t)
    {
        TxnColumns c = _txn;
        Begin(c.Row);
        Str(c.AppId, t.AppId);
        I64(c.Version, t.Version);
        I64(c.LastUpdated, t.LastUpdated);
        End(c.Row);
    }

    public void AppendDomain(DomainMetadataAction d)
    {
        DomainColumns c = _domain;
        Begin(c.Row);
        Str(c.Domain, d.Domain);
        Str(c.Configuration, d.Configuration);
        Bool(c.Removed, d.Removed);
        End(c.Row);
    }

    /// <summary>A file of the table; files in a checkpoint do not change data (dataChange false).</summary>
    public void AppendAdd(AddAction a)
    {
        AddColumns c = _add;
        Begin(c.Row);
        Str(c.Path, a.Path);
        Map(c.PartitionValues, a.PartitionValues);
        I64(c.Size, a.Size);
        I64(c.ModificationTime, a.ModificationTime);
        Bool(c.DataChange, false);
        Map(c.Tags, a.Tags);
        DeletionVector(c.DeletionVector, a.DeletionVector);
        I64(c.BaseRowId, a.BaseRowId);
        I64(c.DefaultRowCommitVersion, a.DefaultRowCommitVersion);
        Str(c.ClusteringProvider, a.ClusteringProvider);
        if (c.Stats is not null) Str(c.Stats, a.Stats);
        if (_typed is not null)
        {
            _typed.AppendPartitionValues(a);
            _typed.AppendStats(a.Stats);
        }
        End(c.Row);
    }

    /// <summary>A tombstone; dataChange false, as for files.</summary>
    public void AppendRemove(RemoveAction r)
    {
        RemoveColumns c = _remove;
        Begin(c.Row);
        Str(c.Path, r.Path);
        I64(c.DeletionTimestamp, r.DeletionTimestamp);
        Bool(c.DataChange, false);
        Bool(c.ExtendedFileMetadata, r.ExtendedFileMetadata);
        Map(c.PartitionValues, r.PartitionValues);
        I64(c.Size, r.Size);
        DeletionVector(c.DeletionVector, r.DeletionVector);
        I64(c.BaseRowId, r.BaseRowId);
        I64(c.DefaultRowCommitVersion, r.DefaultRowCommitVersion);
        End(c.Row);
    }

    private static void DeletionVector(DeletionVectorColumns c, DeletionVectorDescriptor? dv)
    {
        if (dv is null)
        {
            c.Row.AppendNull();
            return;
        }
        Str(c.StorageType, dv.StorageType);
        Str(c.PathOrInlineDv, dv.PathOrInlineDv);
        I32(c.Offset, dv.Offset);
        I32(c.SizeInBytes, dv.SizeInBytes);
        I64(c.Cardinality, dv.Cardinality);
        c.MaxRowIndex.AppendNull(); // not tracked
        c.Row.EndStruct();
    }

    private static void Str(NativeBinaryBuilder builder, string? value)
    {
        if (value is null) builder.AppendNull();
        else builder.AppendUtf8(value);
    }

    private static void I64(NativeFixedWidthBuilder<long> builder, long? value)
    {
        if (value is { } v) builder.Append(v);
        else builder.AppendNull();
    }

    private static void I32(NativeFixedWidthBuilder<int> builder, int? value)
    {
        if (value is { } v) builder.Append(v);
        else builder.AppendNull();
    }

    private static void Bool(NativeBooleanBuilder builder, bool? value)
    {
        if (value is { } v) builder.Append(v);
        else builder.AppendNull();
    }

    private static void Strings(NativeListBuilder list, IEnumerable<string>? values)
    {
        if (values is null)
        {
            list.AppendNull();
            return;
        }
        var items = (NativeBinaryBuilder)list.Values;
        foreach (string value in values) items.AppendUtf8(value);
        list.EndList();
    }

    /// <summary>A map of strings (a list of key / value structs); null for no map.</summary>
    private static void Map<TValue>(NativeListBuilder list, IEnumerable<KeyValuePair<string, TValue>>? map) where TValue : class?
    {
        if (map is null)
        {
            list.AppendNull();
            return;
        }
        var entries = (NativeStructBuilder)list.Values;
        var (keys, texts) = ((NativeBinaryBuilder)entries.Children[0], (NativeBinaryBuilder)entries.Children[1]);
        // Parsed maps are dictionaries: their struct enumerator allocates nothing (the interface's would, per map).
        if (map is Dictionary<string, TValue> dictionary)
        {
            foreach (var (key, value) in dictionary) Entry(key, value);
        }
        else if (map is not IReadOnlyCollection<KeyValuePair<string, TValue>> { Count: 0 })
        {
            foreach (var (key, value) in map) Entry(key, value);
        }
        list.EndList();

        void Entry(string key, TValue value)
        {
            keys.AppendUtf8(key);
            Str(texts, value as string);
            entries.EndStruct();
        }
    }

    // ------------------------------------------------------------------
    // The columns of each action, found in the checkpoint's schema by name
    // ------------------------------------------------------------------

    private sealed class ProtocolColumns(NativeStructBuilder row)
    {
        public readonly NativeStructBuilder Row = row;
        public readonly NativeFixedWidthBuilder<int> MinReaderVersion = row.Child<NativeFixedWidthBuilder<int>>("minReaderVersion");
        public readonly NativeFixedWidthBuilder<int> MinWriterVersion = row.Child<NativeFixedWidthBuilder<int>>("minWriterVersion");
        public readonly NativeListBuilder ReaderFeatures = row.Child<NativeListBuilder>("readerFeatures");
        public readonly NativeListBuilder WriterFeatures = row.Child<NativeListBuilder>("writerFeatures");
    }

    private sealed class MetadataColumns
    {
        public readonly NativeStructBuilder Row, Format;
        public readonly NativeBinaryBuilder Id, Name, Description, FormatProvider, SchemaString;
        public readonly NativeListBuilder FormatOptions, PartitionColumns, Configuration;
        public readonly NativeFixedWidthBuilder<long> CreatedTime;

        public MetadataColumns(NativeStructBuilder row)
        {
            Row = row;
            Id = row.Child<NativeBinaryBuilder>("id");
            Name = row.Child<NativeBinaryBuilder>("name");
            Description = row.Child<NativeBinaryBuilder>("description");
            Format = row.Child<NativeStructBuilder>("format");
            FormatProvider = Format.Child<NativeBinaryBuilder>("provider");
            FormatOptions = Format.Child<NativeListBuilder>("options");
            SchemaString = row.Child<NativeBinaryBuilder>("schemaString");
            PartitionColumns = row.Child<NativeListBuilder>("partitionColumns");
            Configuration = row.Child<NativeListBuilder>("configuration");
            CreatedTime = row.Child<NativeFixedWidthBuilder<long>>("createdTime");
        }
    }

    private sealed class TxnColumns(NativeStructBuilder row)
    {
        public readonly NativeStructBuilder Row = row;
        public readonly NativeBinaryBuilder AppId = row.Child<NativeBinaryBuilder>("appId");
        public readonly NativeFixedWidthBuilder<long> Version = row.Child<NativeFixedWidthBuilder<long>>("version");
        public readonly NativeFixedWidthBuilder<long> LastUpdated = row.Child<NativeFixedWidthBuilder<long>>("lastUpdated");
    }

    private sealed class DomainColumns(NativeStructBuilder row)
    {
        public readonly NativeStructBuilder Row = row;
        public readonly NativeBinaryBuilder Domain = row.Child<NativeBinaryBuilder>("domain");
        public readonly NativeBinaryBuilder Configuration = row.Child<NativeBinaryBuilder>("configuration");
        public readonly NativeBooleanBuilder Removed = row.Child<NativeBooleanBuilder>("removed");
    }

    /// <summary>The columns of add but the typed ones, which <see cref="CheckpointStatistics.NativeWriter"/> fills.</summary>
    private sealed class AddColumns(NativeStructBuilder row)
    {
        public readonly NativeStructBuilder Row = row;
        public readonly NativeBinaryBuilder Path = row.Child<NativeBinaryBuilder>("path");
        public readonly NativeListBuilder PartitionValues = row.Child<NativeListBuilder>("partitionValues");
        public readonly NativeFixedWidthBuilder<long> Size = row.Child<NativeFixedWidthBuilder<long>>("size");
        public readonly NativeFixedWidthBuilder<long> ModificationTime = row.Child<NativeFixedWidthBuilder<long>>("modificationTime");
        public readonly NativeBooleanBuilder DataChange = row.Child<NativeBooleanBuilder>("dataChange");
        public readonly NativeListBuilder Tags = row.Child<NativeListBuilder>("tags");
        public readonly DeletionVectorColumns DeletionVector = new(row.Child<NativeStructBuilder>("deletionVector"));
        public readonly NativeFixedWidthBuilder<long> BaseRowId = row.Child<NativeFixedWidthBuilder<long>>("baseRowId");
        public readonly NativeFixedWidthBuilder<long> DefaultRowCommitVersion = row.Child<NativeFixedWidthBuilder<long>>("defaultRowCommitVersion");
        public readonly NativeBinaryBuilder ClusteringProvider = row.Child<NativeBinaryBuilder>("clusteringProvider");
        /// <summary>The statistics as JSON text; null when the table does not ask for them.</summary>
        public readonly NativeBinaryBuilder? Stats = row.Find<NativeBinaryBuilder>("stats");
    }

    private sealed class RemoveColumns(NativeStructBuilder row)
    {
        public readonly NativeStructBuilder Row = row;
        public readonly NativeBinaryBuilder Path = row.Child<NativeBinaryBuilder>("path");
        public readonly NativeFixedWidthBuilder<long> DeletionTimestamp = row.Child<NativeFixedWidthBuilder<long>>("deletionTimestamp");
        public readonly NativeBooleanBuilder DataChange = row.Child<NativeBooleanBuilder>("dataChange");
        public readonly NativeBooleanBuilder ExtendedFileMetadata = row.Child<NativeBooleanBuilder>("extendedFileMetadata");
        public readonly NativeListBuilder PartitionValues = row.Child<NativeListBuilder>("partitionValues");
        public readonly NativeFixedWidthBuilder<long> Size = row.Child<NativeFixedWidthBuilder<long>>("size");
        public readonly DeletionVectorColumns DeletionVector = new(row.Child<NativeStructBuilder>("deletionVector"));
        public readonly NativeFixedWidthBuilder<long> BaseRowId = row.Child<NativeFixedWidthBuilder<long>>("baseRowId");
        public readonly NativeFixedWidthBuilder<long> DefaultRowCommitVersion = row.Child<NativeFixedWidthBuilder<long>>("defaultRowCommitVersion");
    }

    private sealed class DeletionVectorColumns(NativeStructBuilder row)
    {
        public readonly NativeStructBuilder Row = row;
        public readonly NativeBinaryBuilder StorageType = row.Child<NativeBinaryBuilder>("storageType");
        public readonly NativeBinaryBuilder PathOrInlineDv = row.Child<NativeBinaryBuilder>("pathOrInlineDv");
        public readonly NativeFixedWidthBuilder<int> Offset = row.Child<NativeFixedWidthBuilder<int>>("offset");
        public readonly NativeFixedWidthBuilder<int> SizeInBytes = row.Child<NativeFixedWidthBuilder<int>>("sizeInBytes");
        public readonly NativeFixedWidthBuilder<long> Cardinality = row.Child<NativeFixedWidthBuilder<long>>("cardinality");
        public readonly NativeFixedWidthBuilder<long> MaxRowIndex = row.Child<NativeFixedWidthBuilder<long>>("maxRowIndex");
    }
}
