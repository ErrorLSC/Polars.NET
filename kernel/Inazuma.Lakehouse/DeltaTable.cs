using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Data.Generated;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Scan;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Storage;

namespace Kaminari.Inazuma.Lakehouse;

/// <summary>
/// The Delta table in a directory, whatever its version: the newest is looked for each time the table is looked up, by listing its log, and the log is read again where there is another.
/// A version that was named is looked for once.
/// </summary>
internal sealed class DeltaTable : OutsideTable
{
    private sealed record Opened(DeltaVersions.Found Found, ILogicalTableSource Table);

    private static readonly LocalFileStore s_files = new();

    private readonly string _path;
    private readonly LocalFileSystem _fileSystem;
    private readonly DeltaVersions _versions;
    private readonly Func<DeltaTable, Snapshot, ILogicalTableSource> _open;
    private volatile Opened? _opened;

    private DeltaTable(string path, long? version, DateTimeOffset? asOf, Func<DeltaTable, Snapshot, ILogicalTableSource> open)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        string directory = StorageLocations.TableLocation(path);
        if (StorageLocations.IsUrl(directory)) throw new NotSupportedException($"A Delta table is read from a directory of this machine, not from '{path}': those of object stores are not read yet.");
        _path = path;
        _fileSystem = new(directory);
        _versions = new(_fileSystem, version, asOf);
        _open = open;
    }

    public override ILogicalTableSource Known => _opened!.Table;

    public override async ValueTask LookAsync(bool async, CancellationToken cancellationToken)
    {
        Opened? opened = _opened;
        DeltaVersions.Found found;
        Snapshot? snapshot;
        try
        {
            (found, snapshot) = await _versions.LookAsync(opened?.Found, async, cancellationToken).ConfigureAwait(false);
        }
        catch (DeltaTableNotFoundException)
        {
            throw new DeltaTableNotFoundException($"There is no Delta table at '{_path}': {(Directory.Exists(_fileSystem.Root) ? "the directory has no log (_delta_log) with a commit in it" : "there is no such directory")}.");
        }
        if (snapshot is not null) _opened = new(found, _open(this, snapshot));
    }

    /// <summary>All columns of the table.</summary>
    public static ValueTask<DeltaTable> OpenAsync(string path, long? version, DateTimeOffset? asOf, bool async, CancellationToken cancellationToken) =>
        LookedUpAsync(new(path, version, asOf, static (table, snapshot) =>
        {
            DeltaScan scan = table.ScanOf(snapshot);
            return new DeltaBatchSource(table.Name, scan, [.. scan.Columns.FieldsList.Select(static f => new TableColumn(f.Name, f.Name))]);
        }), async, cancellationToken);

    /// <summary>The members of a row type (<see cref="MemberColumns"/>).</summary>
    public static ValueTask<DeltaTable> OpenAsync<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(string path, long? version, DateTimeOffset? asOf, bool async, CancellationToken cancellationToken) =>
        LookedUpAsync(new(path, version, asOf, static (table, snapshot) =>
        {
            var members = MemberColumns.Of<T>();
            string source = $"Delta table at '{table._path}'";
            DeltaScan scan = table.ScanOf(snapshot);
            // The values of partition columns are given by the log: they are made in the members' types at once, where those hold them.
            if (scan.Dataset.PartitionSchema is not null)
            {
                string?[] found = MemberColumns.Find(typeof(T), members, scan.Columns, source);
                scan = table.ScanOf(snapshot, own => System.Array.IndexOf(found, own.Name) is >= 0 and var m && members[m].Node.EnumType is null && members[m].Field.DataType is var type and not (TimestampType or StringType or StringViewType)
                    && Partitions.Supported(type) && ArrowWidening.CanConvert(own.DataType, type, default) ? type : own.DataType);
            }
            var (columns, retyped) = MemberColumns.Match(typeof(T), members, scan.Dataset.Schema, scan.Dataset.FileSchema, scan.Dataset.PartitionSchema, options: null, source);
            return new DeltaBatchSource(table.Name, retyped is null ? scan : scan.Retyped(retyped), columns);
        }), async, cancellationToken);

    private string Name => Path.GetFileName(_fileSystem.Root.TrimEnd('/', '\\')) is { Length: > 0 } name ? name : _path;

    private DeltaScan ScanOf(Snapshot snapshot, Func<Field, IArrowType>? typeOfPartition = null) => DeltaScan.Of(_fileSystem, s_files, _fileSystem.Root, snapshot, typeOfPartition);

    private static async ValueTask<DeltaTable> LookedUpAsync(DeltaTable table, bool async, CancellationToken cancellationToken)
    {
        await table.LookAsync(async, cancellationToken).ConfigureAwait(false);
        return table;
    }
}
