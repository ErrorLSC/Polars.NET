using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Delta;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// A table's storage as writes use it: rooted at its location, that location as the metadata names it, the settings to
/// read and write its files with, and the location as the caller named it (for messages); a store rooted elsewhere, for
/// files the table's properties place outside its location, is opened when first asked for and disposed with it.
/// </summary>
internal sealed class IcebergTableFiles(IWritableFileSystem store, string root, CloudArgs cloud, string location) : IDisposable
{
    private readonly Dictionary<string, IWritableFileSystem> _others = new(StringComparer.Ordinal);

    public IWritableFileSystem Store => store;

    public string Root => root;

    public CloudArgs Cloud => cloud;

    public string Location => location;

    /// <summary>The storage the table's new files are written through: rooted at <see cref="TableLocations.Root"/>.</summary>
    public IWritableFileSystem Files(TableLocations locations)
    {
        if (PathTables.SameLocation(locations.Root, root)) return store;
        if (!_others.TryGetValue(locations.Root, out IWritableFileSystem? other))
            _others[locations.Root] = other = TableStorage.Open(DeltaKernelScan.Combine("", locations.Root), cloud).Store;
        return other;
    }

    public void Dispose()
    {
        foreach (IWritableFileSystem other in _others.Values) (other as IDisposable)?.Dispose();
        (store as IDisposable)?.Dispose();
    }
}
