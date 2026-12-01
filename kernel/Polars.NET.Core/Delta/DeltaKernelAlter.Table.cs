using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Wrappers;
using Kaminari.Sazanami.Concurrency;

namespace Polars.NET.Core.Delta;

/// <summary>A column to add (<see cref="DeltaKernelAlter.AddColumns"/>): its type as the engine gives it.</summary>
internal sealed record KernelNewColumn(string Column, DataTypeHandle Type, string? Comment, string? After, bool First);

internal static partial class DeltaKernelAlter
{
    /// <summary>Adds columns (Spark's <c>ALTER TABLE … ADD COLUMNS</c>); returns the version committed.</summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="columns">The columns, dotted for nested fields; their types are borrowed.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static long AddColumns(string tablePath, IReadOnlyList<KernelNewColumn> columns, CloudArgs? cloud = null) =>
        DualMode.Sync(AddColumnsAsync(tablePath, columns, cloud, async: false, default));

    /// <inheritdoc cref="AddColumns"/>
    public static async ValueTask<long> AddColumnsAsync(string tablePath, IReadOnlyList<KernelNewColumn> columns, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(columns);
        // Types as data of these types would be written (the engine's Int64 is Delta's long, and so on).
        NewColumn[] added =
        [
            .. columns.Select(c => new NewColumn(c.Column, DeltaKernelWrite.DeltaTypeOf(c.Type, c.Column), c.Comment, c.After, c.First)),
        ];
        return (await RunAsync(tablePath, cloud, async (table, a, ct) => await AlterTable.AddColumnsAsync(table.FileSystem, table.Snapshot, added, null, a, ct).ConfigureAwait(false), async, cancellationToken).ConfigureAwait(false))!.Value;
    }

    /// <summary>Removes table properties (Spark's <c>ALTER TABLE … UNSET TBLPROPERTIES</c>); returns the version
    /// committed, or null when nothing is removed.</summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="keys">The properties.</param>
    /// <param name="ifExists">Skip properties the table does not have.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static long? UnsetProperties(string tablePath, IReadOnlyList<string> keys, bool ifExists = false, CloudArgs? cloud = null) =>
        DualMode.Sync(UnsetPropertiesAsync(tablePath, keys, ifExists, cloud, async: false, default));

    /// <inheritdoc cref="UnsetProperties"/>
    public static async ValueTask<long?> UnsetPropertiesAsync(string tablePath, IReadOnlyList<string> keys, bool ifExists, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(keys);
        return await RunAsync(tablePath, cloud, (table, a, ct) => AlterTable.UnsetPropertiesAsync(table.FileSystem, table.Snapshot, keys, ifExists, null, a, ct), async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>What Spark's <c>DESCRIBE DETAIL</c> tells about the table (read only: any table that can be read).</summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    /// <exception cref="DeltaTableNotFoundException">There is no table at the path.</exception>
    public static TableDetail Detail(string tablePath, CloudArgs? cloud = null) =>
        DualMode.Sync(DetailAsync(tablePath, cloud, async: false, default));

    /// <inheritdoc cref="Detail"/>
    public static async ValueTask<TableDetail> DetailAsync(string tablePath, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        var (fileSystem, _) = TableStorage.Open(tablePath, cloud);
        try
        {
            Snapshot table = await DeltaKernelWrite.TryLoadAsync(fileSystem, tablePath, cloud, async, cancellationToken).ConfigureAwait(false)
                ?? throw new DeltaTableNotFoundException($"No Delta table at {tablePath}.");
            string location = ManagedStores.IsUrl(tablePath) ? tablePath.TrimEnd('/') : Path.GetFullPath(tablePath).TrimEnd(Path.DirectorySeparatorChar);
            return await TableDetail.OfAsync(fileSystem, table, location, async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            (fileSystem as IDisposable)?.Dispose();
        }
    }
}
