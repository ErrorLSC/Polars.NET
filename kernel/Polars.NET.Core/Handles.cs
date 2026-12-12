using System.Runtime.InteropServices;
using Polars.NET.Core.Native;
using Polars.NET.Core.Storage;

namespace Polars.NET.Core;

// Base Class
public abstract class PolarsHandle : SafeHandle
{
    protected PolarsHandle() : base(IntPtr.Zero, true) { }

    public override bool IsInvalid => handle == IntPtr.Zero;

    // This means Rust will take care of this piece of memory，C# won't free this。
    public IntPtr TransferOwnership()
    {
        IntPtr ptr = handle;
        SetHandle(IntPtr.Zero);
        return ptr;
    }
}

// 2. Expr Handle
public class ExprHandle : PolarsHandle
{
    protected override bool ReleaseHandle()
    {
        NativeBindings.pl_expr_free(handle);
        return true;
    }
    internal ExprHandle(IntPtr ptr) => SetHandle(ptr);

    public ExprHandle()
    {
    }

}

public class DataTypeExprHandle : PolarsHandle
{
    protected override bool ReleaseHandle()
    {
        NativeBindings.pl_datatype_expr_free(handle);
        return true;
    }
    internal DataTypeExprHandle(IntPtr ptr) => SetHandle(ptr);

    public DataTypeExprHandle()
    {
    }

}

// 3. DataFrame Handle
public class DataFrameHandle : PolarsHandle
{
    internal DataFrameHandle(IntPtr ptr) => SetHandle(ptr);

    public DataFrameHandle()
    {
    }

    protected override bool ReleaseHandle()
    {
        NativeBindings.pl_dataframe_free(handle);
        return true;
    }
}

// 4. LazyFrame Handle
public class LazyFrameHandle : PolarsHandle
{
    /// <summary>
    /// The Delta table this frame scans as it is (no operation applied since), to be scanned again with the rows a
    /// query keeps, so files that hold none are left out; null for any other frame (a clone has none either).
    /// </summary>
    internal Delta.DeltaScanOrigin? DeltaOrigin { get; set; }

    protected override bool ReleaseHandle()
    {
        NativeBindings.pl_lazy_frame_free(handle);
        return true;
    }
}

// 5. Selector Handle
public class SelectorHandle : PolarsHandle
{
    protected override bool ReleaseHandle()
    {
        NativeBindings.pl_selector_free(handle);
        return true;
    }
}

public class SqlContextHandle : PolarsHandle
{
    protected override bool ReleaseHandle()
    {
        NativeBindings.pl_sql_context_free(handle);
        return true;
    }
}

public class SeriesHandle : PolarsHandle
{
    public SeriesHandle() : base() { }

    protected override bool ReleaseHandle()
    {
        if (!IsInvalid)
        {
            NativeBindings.pl_series_free(handle);
        }
        return true;
    }
}

public class ArrowArrayContextHandle : PolarsHandle
{
    public ArrowArrayContextHandle() : base() { }

    protected override bool ReleaseHandle()
    {
        if (!IsInvalid)
        {
            NativeBindings.pl_arrow_array_free(handle);
        }
        return true;
    }
}

public class DataTypeHandle : PolarsHandle
{
    public DataTypeHandle() : base() { }
    protected override bool ReleaseHandle()
    {
        if (!IsInvalid)
        {
            NativeBindings.pl_datatype_free(handle);
        }
        return true;
    }
}

public class SchemaHandle : PolarsHandle
{
    public SchemaHandle() : base() { }

    protected override bool ReleaseHandle()
    {
        if (!IsInvalid)
        {
            NativeBindings.pl_schema_free(handle);
        }
        return true;
    }
}

/// <summary>An opened object store rooted at one location, for listing and reading files.</summary>
public class StorageHandle : PolarsHandle
{
    protected override bool ReleaseHandle()
    {
        if (!IsInvalid)
        {
            NativeBindings.pl_storage_free(handle);
        }
        return true;
    }
}

/// <summary>
/// A Unity Catalog connection. Unlike the other handles it owns no native memory: it holds the managed client.
/// </summary>
public sealed class CatalogHandle : IDisposable
{
    // The renewable credentials of each table (and access) resolved through this handle, by table id.
    private readonly System.Collections.Concurrent.ConcurrentDictionary<(string TableId, bool Write), ulong> _credentials = new();
    // The renewable credentials of each staged table written through this handle, by staging table id.
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, ulong> _stagingCredentials = new();
    private volatile bool _disposed;

    internal Kaminari.Seseragi.Lakehouse.Catalog.Unity.UnityCatalogClient Client { get; }

    internal CatalogHandle(Kaminari.Seseragi.Lakehouse.Catalog.Unity.UnityCatalogClient client) => Client = client;

    /// <summary>
    /// The id of the renewable credential source of a table, for <see cref="Storage.HostCredentials.Key"/>: one per
    /// table and access, taking the credentials just vended. Renewal asks the catalog again; after this handle is
    /// disposed the credentials held are used until they expire.
    /// </summary>
    internal ulong RenewableCredentials(string tableId, bool write, Kaminari.Seseragi.Lakehouse.Catalog.Unity.TemporaryCredentials vended)
    {
        var current = Vended(vended);
        ulong id = _credentials.GetOrAdd((tableId, write), key =>
            Storage.HostCredentials.Register(new Kaminari.Seseragi.Lakehouse.Storage.RenewableCredentials((a, ct) => FetchAsync(key.TableId, key.Write, a, ct), current)));
        Storage.HostCredentials.Get(id).Offer(current);
        return id;
    }

    /// <summary>
    /// The id of the renewable credential source of a staged table (whose version 0 is being written), as
    /// <see cref="RenewableCredentials"/> for a table: renewal asks the catalog's Delta API for the staged table's
    /// credentials, as Delta Spark's connector does.
    /// </summary>
    internal ulong RenewableStagingCredentials(string stagingTableId, string location, Kaminari.Seseragi.Lakehouse.Catalog.Unity.TemporaryCredentials vended)
    {
        var current = Vended(vended);
        ulong id = _stagingCredentials.GetOrAdd(stagingTableId, key =>
            Storage.HostCredentials.Register(new Kaminari.Seseragi.Lakehouse.Storage.RenewableCredentials((a, ct) => FetchStagingAsync(key, location, a, ct), current)));
        Storage.HostCredentials.Get(id).Offer(current);
        return id;
    }

    private async ValueTask<Kaminari.Seseragi.Lakehouse.Storage.VendedCredentials> FetchStagingAsync(string stagingTableId, string location, bool async,
        CancellationToken cancellationToken)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(CatalogHandle), "The Unity Catalog connection is closed, so the staged table's credentials cannot be renewed.");
        return Vended(await Client.GetStagingTableCredentialsCore(stagingTableId, location, async, cancellationToken).ConfigureAwait(false));
    }

    private async ValueTask<Kaminari.Seseragi.Lakehouse.Storage.VendedCredentials> FetchAsync(string tableId, bool write, bool async,
        CancellationToken cancellationToken)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(CatalogHandle), "The Unity Catalog connection is closed, so the table's credentials cannot be renewed.");
        return Vended(await Client.GetTableCredentialsCore(tableId, write, async, cancellationToken).ConfigureAwait(false));
    }

    private static Kaminari.Seseragi.Lakehouse.Storage.VendedCredentials Vended(Kaminari.Seseragi.Lakehouse.Catalog.Unity.TemporaryCredentials credentials) =>
        new(credentials.ToStorageOptions(), credentials.ExpiresAt);

    public void Dispose()
    {
        _disposed = true;
        Client.Dispose();
    }
}

public class CategoriesHandle : PolarsHandle
{
    protected override bool ReleaseHandle()
    {
        if (!IsInvalid)
        {
            NativeBindings.pl_categories_free(handle);
        }
        return true;
    }
}

public class FrozenCategoriesHandle : PolarsHandle
{
    protected override bool ReleaseHandle()
    {
        if (!IsInvalid)
        {
            NativeBindings.pl_frozencategories_free(handle);
        }
        return true;
    }
}

public class CollectBatchesHandle : PolarsHandle
{
    protected override bool ReleaseHandle()
    {
        if (!IsInvalid)
        {
            NativeBindings.pl_collect_batches_free(handle);
        }
        return true;
    }
}
/// <summary>The Parquet scan options beyond the plain arguments (cast rules, hidden prefixes, decryption).</summary>
public sealed class ParquetScanExtrasHandle : PolarsHandle
{
    protected override bool ReleaseHandle()
    {
        if (!IsInvalid) NativeBindings.pl_parquet_scan_extras_free(handle);
        return true;
    }
}

/// <summary>The Parquet write options beyond the plain arguments (metadata, Arrow schema, encryption).</summary>
public sealed class ParquetWriteExtrasHandle : PolarsHandle
{
    protected override bool ReleaseHandle()
    {
        if (!IsInvalid) NativeBindings.pl_parquet_write_extras_free(handle);
        return true;
    }
}
