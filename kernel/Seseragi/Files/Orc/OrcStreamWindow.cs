using System.Diagnostics.CodeAnalysis;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// A stream of a stripe read front to back, its chunks decompressed into a window as the reading reaches them instead
/// of the whole stream at once (a column's stream decompressed whole leaves the core's caches for memory, and comes
/// back from there to be decoded); an uncompressed stream is read in place. Reused from stripe to stripe
/// (<see cref="Begin(OrcStripe, int, OrcStreamKind)"/>). Read from a row group's position, it holds the bytes read for
/// the groups decoded: a chunk the bytes read cut short (past where the groups' values may end) is not decompressed, and
/// reading past it fails. Begun again on the same stream of the same stripe (the stripe's next run of groups), a start
/// in a chunk still in the window is read from there, not decompressed again.
/// </summary>
internal sealed class OrcStreamWindow : IDisposable
{
    private readonly NativeByteBuffer _window = new(0, pooled: true);
    // The chunks in the window: the byte of the stream each starts at, where its first byte is (or would be: the head
    // of the window let go), its length decompressed, and the byte of the stream after it.
    private readonly List<(long Chunk, int Start, int Length, long Next)> _chunks = [];
    private OrcStripe _stripe = null!;
    private int _column;
    private OrcStreamKind _kind;
    private bool _inPlace; // not compressed: the stored stream is read where it lies
    private long _rawFrom; // the byte of the stream the stored bytes at hand start at
    private bool _toEnd;   // whether they reach the stream's end
    private int _rawAt;    // compressed: the next chunk's header in the stored bytes
    private int _rawLength; // compressed: the stored bytes of whole chunks
    private int _at, _end; // the bytes not read yet: of the window, or of the stored stream in place

    /// <summary>Starts reading stream <paramref name="kind"/> of <paramref name="column"/> (none: an empty stream).</summary>
    public void Begin(OrcStripe stripe, int column, OrcStreamKind kind) => Begin(stripe, column, kind, default);

    /// <summary>
    /// Starts reading stream <paramref name="kind"/> of <paramref name="column"/> at <paramref name="at"/> (its
    /// <see cref="OrcSeekPosition.Chunk"/> and <see cref="OrcSeekPosition.Offset"/>; the rest is the caller's).
    /// </summary>
    /// <exception cref="OrcFormatException">The offset lies past the chunk's bytes, or a chunk is damaged.</exception>
    public void Begin(OrcStripe stripe, int column, OrcStreamKind kind, OrcSeekPosition at)
    {
        bool same = ReferenceEquals(stripe, _stripe) && column == _column && kind == _kind;
        (_stripe, _column, _kind, What) = (stripe, column, kind, null);
        _inPlace = stripe.Codec == OrcCompression.None;
        _rawFrom = at.Chunk;
        ReadOnlySpan<byte> raw = stripe.Raw(column, kind, _rawFrom, out _toEnd);
        _rawLength = _inPlace ? raw.Length : OrcCodec.WholeChunks(raw, _toEnd);
        if (!_inPlace && same && Reuse(at)) return;
        _chunks.Clear();
        _rawAt = 0;
        (_at, _end) = (0, _inPlace ? _rawLength : 0);
        if (at.Offset == 0) return;
        if (_inPlace) throw new OrcFormatException($"The ORC {What} is not compressed, yet a row index gives an offset in a chunk of it.");
        Fill(at.Offset);
        if (_end < at.Offset) throw new OrcFormatException($"The ORC {What} has {_end} bytes from byte {_rawFrom}, fewer than the offset {at.Offset} a row index gives.");
        _at = at.Offset;
    }

    /// <summary>
    /// Whether <paramref name="at"/> lies in a chunk the window still holds from there on: then read from it, the
    /// stored bytes now the new start's, read on after the window's last chunk.
    /// </summary>
    private bool Reuse(OrcSeekPosition at)
    {
        foreach (var (chunk, start, length, _) in _chunks)
        {
            if (chunk != at.Chunk || at.Offset > length || start + at.Offset < 0) continue;
            _at = start + at.Offset;
            _rawAt = (int)Math.Min(_chunks[^1].Next - _rawFrom, _rawLength);
            _stripe.ChunkReused();
            return true;
        }
        return false;
    }

    [AllowNull] private string What { get => field ??= _stripe.What(_column, _kind); set; } // named when first needed (null: not yet)

    /// <summary>The stored bytes at hand (whole chunks when compressed).</summary>
    private ReadOnlySpan<byte> Raw => _stripe.Raw(_column, _kind, _rawFrom, out _)[.._rawLength];

    /// <summary>
    /// The bytes not read yet, when all of them are known (the stream in place, or every chunk decompressed); else null.
    /// </summary>
    public int? Left => _toEnd && (_inPlace || _rawAt >= _rawLength) ? _end - _at : null;

    /// <summary>
    /// The most bytes the stream holds decompressed (exact when not compressed; else each compressed chunk counted as a
    /// block, as writers fill every chunk but the last); from a row group's position, of the bytes at hand.
    /// </summary>
    public long LengthAtMost()
    {
        ReadOnlySpan<byte> raw = Raw;
        if (_inPlace) return raw.Length;
        long most = 0;
        for (int at = 0; at < raw.Length;)
        {
            var (length, original) = OrcCodec.Header(raw, at, What);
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
        if (_inPlace) return Raw[_at.._end];
        if (_end - _at < need && _rawAt < _rawLength) Fill(need);
        return _window.Span[_at.._end];
    }

    /// <summary>
    /// The bytes not read yet, with the chunks starting up to the stream's byte <paramref name="last"/> decompressed and
    /// <paramref name="more"/> after them (as far as there are); valid as <see cref="Ahead"/>'s.
    /// </summary>
    /// <exception cref="OrcFormatException">A chunk is damaged.</exception>
    public ReadOnlySpan<byte> Through(long last, int more)
    {
        if (_inPlace) return Raw[_at.._end];
        Compact();
        ReadOnlySpan<byte> raw = Raw;
        int beyond = 0;
        while (_rawAt < raw.Length && (_rawFrom + _rawAt <= last || beyond++ < more)) Decompress(raw);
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
        if (ahead.Length < bytes)
        {
            throw new InvalidDataException(_toEnd
                ? $"The stream ends {bytes - ahead.Length} bytes short of the {bytes} read."
                : $"The bytes read for the row groups decoded end {bytes - ahead.Length} bytes short of the {bytes} read (from byte {_rawFrom} of the stream).");
        }
        _at += bytes;
        return ahead[..bytes];
    }

    /// <summary>The bytes not read yet moved to the window's start, then chunks decompressed after them until there are <paramref name="need"/> (or none is left).</summary>
    private void Fill(int need)
    {
        Compact();
        ReadOnlySpan<byte> raw = Raw;
        while (_end < need && _rawAt < raw.Length) Decompress(raw);
    }

    /// <summary>The bytes not read yet moved to the window's start (the chunks' places with them).</summary>
    private void Compact()
    {
        if (_at == 0) return;
        Span<byte> window = _window.Span;
        window[_at.._end].CopyTo(window);
        for (int i = _chunks.Count - 1; i >= 0; i--)
        {
            var (chunk, start, length, next) = _chunks[i];
            if (start + length <= _at) _chunks.RemoveAt(i); // let go whole
            else _chunks[i] = (chunk, start - _at, length, next);
        }
        (_at, _end) = (0, _end - _at);
    }

    /// <summary>Decompresses the next chunk of <paramref name="raw"/> after the window's bytes.</summary>
    private void Decompress(ReadOnlySpan<byte> raw)
    {
        string what = What;
        var (length, original) = OrcCodec.Header(raw, _rawAt, what);
        long room = (long)_end + (original ? length : _stripe.BlockSize);
        if (room > Array.MaxLength) throw new OrcFormatException($"The ORC {what} needs more than 2 GB decompressed at once.");
        _window.EnsureCapacity(room);
        int written = OrcCodec.Chunk(_stripe.Codec, _stripe.BlockSize, raw.Slice(_rawAt + 3, length), original, _window.Span[_end..], what, _rawAt);
        _chunks.Add((_rawFrom + _rawAt, _end, written, _rawFrom + _rawAt + 3 + length));
        _end += written;
        _rawAt += 3 + length;
    }

    public void Dispose() => _window.Release();
}
