using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Json;
using static Kaminari.Sazanami.Concurrency.DualMode;

namespace Kaminari.Inazuma.Files;

/// <summary>
/// What paths name as a table, whatever files there are: they are listed anew each time the table is looked up, and opened again where there are others or one was written since. What was read of them
/// (footers, statistics) is kept as long as they are the same.
/// </summary>
/// <param name="list">Lists the files.</param>
/// <param name="open">Opens those of a listing.</param>
internal sealed class FileTable(Func<CancellationToken, ValueTask<DatasetListing>> list, Func<DatasetListing, bool, CancellationToken, ValueTask<ILogicalTableSource>> open) : OutsideTable
{
    private sealed record Opened(DatasetListing Listing, ILogicalTableSource Table);

    private volatile Opened? _opened;

    public override ILogicalTableSource Known => _opened!.Table;

    public override async ValueTask LookAsync(bool async, CancellationToken cancellationToken)
    {
        DatasetListing listing = async ? await list(cancellationToken).ConfigureAwait(false) : Sync(list(cancellationToken));
        if (_opened is { } opened && opened.Listing.IsSame(listing)) return;
        _opened = new(listing, await open(listing, async, cancellationToken).ConfigureAwait(false));
    }

    /// <summary>The files of a dataset.</summary>
    public static ValueTask<FileTable> OpenAsync<TOptions>(FilePaths paths, TOptions options, Func<TOptions, bool, CancellationToken, ValueTask<ILogicalTableSource>> open, bool async, CancellationToken cancellationToken)
        where TOptions : DatasetOptions =>
        LookedUpAsync(new(ct => DatasetFiles.ListAsync(paths.All, options, ct), (listing, async, ct) => open(options with { Listing = listing }, async, ct)), async, cancellationToken);

    /// <summary>One file of this machine.</summary>
    public static ValueTask<FileTable> OpenAsync(string path, Func<bool, CancellationToken, ValueTask<ILogicalTableSource>> open, bool async, CancellationToken cancellationToken) =>
        LookedUpAsync(new(ct => DatasetFiles.ListAsync(path, ct), (_, async, ct) => open(async, ct)), async, cancellationToken);

    /// <summary>Files themselves: their paths, their contents, the JSON values in them. Of a path or a pattern that names none there are no rows, but of JSON, whose files are a table's.</summary>
    public static ValueTask<FileTable> OpenAsync(FilePaths paths, FileContentOptions options, bool async, CancellationToken cancellationToken) =>
        LookedUpAsync(new(ct => options.Content == FileContent.Json ? DatasetFiles.ListAsync(paths.All, new JsonDatasetOptions(), ct) : DatasetFiles.NamedAsync(paths.All, ct),
            (listing, _, _) => new(new FileContentSource(listing, options))), async, cancellationToken);

    private static async ValueTask<FileTable> LookedUpAsync(FileTable table, bool async, CancellationToken cancellationToken)
    {
        await table.LookAsync(async, cancellationToken).ConfigureAwait(false);
        return table;
    }
}
