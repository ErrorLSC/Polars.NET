using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Lakehouse.Engine;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;

namespace Polars.NET.Core.Storage;

/// <summary>
/// The store of files given by URLs (<c>s3://bucket/dir/x.json</c>): each bucket's (or container's) files through an
/// <see cref="ObjectStoreFileSystem"/> (the managed clients where they serve the location, else the native store), as
/// datasets read and write them; files in several buckets of one provider through one store that routes each to its
/// bucket. Local paths need none.
/// </summary>
internal static class ManagedStores
{
    /// <summary>
    /// The store of <paramref name="paths"/> (and of the other files of their buckets' provider a read comes to) and
    /// what to dispose once done with it; both null for local paths.
    /// </summary>
    /// <exception cref="PolarsException">Local paths and URLs are mixed.</exception>
    public static (IWritableFileStore? Store, IDisposable? Owner) Open(string[] paths, CloudArgs cloud)
    {
        if (paths.Length == 0 || !StoragePaths.IsUrl(paths[0])) return (null, null);
        if (paths.FirstOrDefault(p => !StoragePaths.IsUrl(p)) is { } local)
            throw new PolarsException($"The files of one read are local ({local}) and in a bucket ({paths[0]}): read them apart.");
        var store = new RoutingFileStore(bucket =>
        {
            var fileSystem = new ObjectStoreFileSystem(bucket, ForBucket(bucket, cloud));
            return (new FileSystemStore(fileSystem, bucket), fileSystem);
        });
        return (store, store);
    }

    /// <summary>
    /// The settings that read <paramref name="bucket"/>: <paramref name="cloud"/>'s, which must be of the bucket's provider
    /// (one set of settings reads a table's buckets).
    /// </summary>
    /// <exception cref="PolarsException">The bucket is another provider's.</exception>
    public static CloudArgs ForBucket(string bucket, CloudArgs cloud)
    {
        PlCloudProvider provider = CloudArgs.Local.WithProviderFrom(bucket).Provider;
        if (cloud.Provider != PlCloudProvider.None && provider != PlCloudProvider.None && provider != cloud.Provider)
            throw new PolarsException($"'{bucket}' is a {provider} location, and the other files read with it are {cloud.Provider}'s: "
                                      + "one read takes one provider's settings, so the files of one table must lie with one provider.");
        return cloud.WithProviderFrom(bucket);
    }

}

/// <summary>
/// The store the managed reader reads data files from: the local file system for local paths (null: the
/// dataset's default), else the table's object store at the URL's bucket or container (a file of a shallow clone
/// may lie outside the table), with the table's credentials.
/// </summary>
internal sealed class ManagedStorage(IFileStore? store, IDisposable? owner) : IDisposable
{
    /// <summary>Tests only: wraps every store managed scans read through (to count their reads).</summary>
    internal static Func<IFileStore, IFileStore>? WrapForTests;

    public IFileStore? Store { get; } = store;

    public static ManagedStorage Open(string[] paths, CloudArgs cloud)
    {
        var storage = OpenStore(paths, cloud);
        return WrapForTests is { } wrap ? new(wrap(storage.Store ?? new LocalFileStore()), storage) : storage;
    }

    private static ManagedStorage OpenStore(string[] paths, CloudArgs cloud)
    {
        var (store, owner) = ManagedStores.Open(paths, cloud);
        return new(store, owner);
    }

    public void Dispose() => owner?.Dispose();
}
