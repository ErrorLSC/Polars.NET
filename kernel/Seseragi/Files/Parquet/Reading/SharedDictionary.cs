using System.Runtime.ExceptionServices;
using Kaminari.Seseragi.Files.Parquet.Metadata;

namespace Kaminari.Seseragi.Files.Parquet.Reading;

/// <summary>
/// The dictionary page of a column chunk whose slices decode side by side: read, checked and decompressed once, by
/// the first slice that comes to it (the others wait for that read, which a running thread does), and handed to each
/// slice as its first page; its body stays valid until this is disposed, after the slices are done. A chunk without
/// one gives none; a failure reaches every slice.
/// </summary>
internal sealed class SharedDictionary(Func<PageReader> open) : IDisposable
{
    private readonly object _lock = new();
    private PageReader? _reader;
    private Page _page;
    private bool _read, _has;
    private ExceptionDispatchInfo? _failure;

    /// <summary>The chunk's dictionary page; false when it has none.</summary>
    public bool TryGet(out Page page)
    {
        lock (_lock)
        {
            if (!_read)
            {
                _read = true;
                try
                {
                    _reader = open();
                    _has = _reader.TryNext(out _page) && _page.Header.Type == PageType.DictionaryPage;
                }
                catch (Exception e)
                {
                    _failure = ExceptionDispatchInfo.Capture(e);
                }
            }
            _failure?.Throw();
            page = _page;
            return _has;
        }
    }

    public void Dispose()
    {
        lock (_lock)
        {
            _reader?.Dispose();
            _reader = null;
            _page = default;
            _has = false;
        }
    }
}
