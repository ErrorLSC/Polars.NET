using Kaminari.Sazanami.Buffers;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// A stream of a stripe read front to back, its chunks decompressed into a window as the reading reaches them instead
/// of the whole stream at once (a column's stream decompressed whole leaves the core's caches for memory, and comes
/// back from there to be decoded); an uncompressed stream is read in place. Reused from stripe to stripe
/// (<see cref="Begin"/>).
/// </summary>
internal sealed class OrcStreamWindow : IDisposable
{
    private readonly NativeByteBuffer _window = new(0, pooled: true);
    private OrcStripe _stripe = null!;
    private int _column;
    private OrcStreamKind _kind;
    private string? _what;
    private bool _inPlace; // not compressed: the stored stream is read where it lies
    private int _rawAt;    // compressed: the next chunk's header in the stored stream
    private int _rawLength;
    private int _at, _end; // the bytes not read yet: of the window, or of the stored stream in place

    /// <summary>Starts reading stream <paramref name="kind"/> of <paramref name="column"/> (none: an empty stream).</summary>
    public void Begin(OrcStripe stripe, int column, OrcStreamKind kind)
    {
        (_stripe, _column, _kind, _what) = (stripe, column, kind, null);
        _inPlace = stripe.Codec == OrcCompression.None;
        _rawLength = stripe.Raw(column, kind).Length;
        _rawAt = 0;
        (_at, _end) = (0, _inPlace ? _rawLength : 0);
    }

    /// <summary>
    /// The bytes not read yet, when all of them are known (the stream in place, or every chunk decompressed); else null.
    /// </summary>
    public int? Left => _inPlace || _rawAt >= _rawLength ? _end - _at : null;

    /// <summary>
    /// The most bytes the stream holds decompressed (exact when not compressed; else each compressed chunk counted as a
    /// block, as writers fill every chunk but the last).
    /// </summary>
    public long LengthAtMost()
    {
        ReadOnlySpan<byte> raw = _stripe.Raw(_column, _kind);
        if (_inPlace) return raw.Length;
        long most = 0;
        for (int at = 0; at < raw.Length;)
        {
            var (length, original) = OrcCodec.Header(raw, at, _what ??= _stripe.What(_column, _kind));
            most += original ? length : _stripe.BlockSize;
            at += 3 + length;
        }
        return most;
    }

    /// <summary>
    /// The bytes not read yet, at least <paramref name="need"/> of them (fewer only at the stream's end); valid until the
    /// next <see cref="Ahead"/> or <see cref="Take"/>. Reading them does not move on: <see cref="Advance"/> does.
    /// </summary>
    /// <exception cref="OrcFormatException">A chunk is damaged.</exception>
    public ReadOnlySpan<byte> Ahead(int need)
    {
        if (_inPlace) return _stripe.Raw(_column, _kind)[_at.._end];
        if (_end - _at < need && _rawAt < _rawLength) Fill(need);
        return _window.Span[_at.._end];
    }

    /// <summary>Moves on past <paramref name="bytes"/> bytes of those <see cref="Ahead"/> gave.</summary>
    public void Advance(int bytes) => _at += bytes;

    /// <summary>The next <paramref name="bytes"/> bytes, read (valid as <see cref="Ahead"/>'s).</summary>
    /// <exception cref="InvalidDataException">The stream ends before them.</exception>
    /// <exception cref="OrcFormatException">A chunk is damaged.</exception>
    public ReadOnlySpan<byte> Take(int bytes)
    {
        ReadOnlySpan<byte> ahead = Ahead(bytes);
        if (ahead.Length < bytes) throw new InvalidDataException($"The stream ends {bytes - ahead.Length} bytes short of the {bytes} read.");
        _at += bytes;
        return ahead[..bytes];
    }

    /// <summary>The bytes not read yet moved to the window's start, then chunks decompressed after them until there are <paramref name="need"/> (or none is left).</summary>
    private void Fill(int need)
    {
        ReadOnlySpan<byte> raw = _stripe.Raw(_column, _kind);
        int left = _end - _at;
        if (_at > 0)
        {
            Span<byte> window = _window.Span;
            window[_at.._end].CopyTo(window);
            (_at, _end) = (0, left);
        }
        while (_end < need && _rawAt < raw.Length)
        {
            string what = _what ??= _stripe.What(_column, _kind);
            var (length, original) = OrcCodec.Header(raw, _rawAt, what);
            long room = (long)_end + (original ? length : _stripe.BlockSize);
            if (room > Array.MaxLength) throw new OrcFormatException($"The ORC {what} needs more than 2 GB decompressed at once.");
            _window.EnsureCapacity(room);
            _end += OrcCodec.Chunk(_stripe.Codec, _stripe.BlockSize, raw.Slice(_rawAt + 3, length), original, _window.Span[_end..], what, _rawAt);
            _rawAt += 3 + length;
        }
    }

    public void Dispose() => _window.Release();
}
