using System.Runtime.ExceptionServices;
using Kaminari.Seseragi.Files.Parquet.Metadata;

namespace Kaminari.Seseragi.Files.Parquet.Reading;

/// <summary>
/// The dictionary of a column chunk whose slices decode side by side: its page read, checked, decompressed and loaded
/// into entries once, by the first slice that comes to it (the others wait for that load, which a running thread
/// does), the page released then; the entries are read by every slice that takes them and stay valid until this is
/// disposed, after the slices are done. A chunk without one gives none; a failure reaches every slice that takes it.
/// </summary>
internal sealed class SharedDictionary(Func<PageReader> open) : IDisposable
{
    private readonly object _lock = new();
    private DictionaryEntries? _entries;
    private bool _read, _has;
    private ExceptionDispatchInfo? _failure;

    /// <summary>
    /// The chunk's dictionary as <paramref name="reader"/>'s kind loads it (the slices of a chunk are of one kind),
    /// loaded by the first slice to ask; false when the chunk has none.
    /// </summary>
    public bool TryLoad(LeafReader reader, out DictionaryEntries? entries)
    {
        lock (_lock)
        {
            if (!_read)
            {
                _read = true;
                try
                {
                    using PageReader pages = open();
                    if (pages.TryNext(out Page page) && page.Header.Type == PageType.DictionaryPage)
                    {
                        _entries = reader.LoadEntries(page);
                        _has = true;
                    }
                }
                catch (Exception e)
                {
                    _failure = ExceptionDispatchInfo.Capture(e);
                }
            }
            _failure?.Throw();
            entries = _entries;
            return _has;
        }
    }

    public void Dispose()
    {
        lock (_lock)
        {
            _entries?.Dispose();
            _entries = null;
            _has = false;
        }
    }
}
