using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Json;

/// <summary>How the JSON values of a file lie in it.</summary>
internal enum JsonLayout
{
    /// <summary>One array's items where the file is one array; else one value behind another.</summary>
    Auto,

    /// <summary>A value on each line.</summary>
    Lines,

    /// <summary>The items of one array.</summary>
    Array,

    /// <summary>One value behind another, white space or none between them.</summary>
    Values,
}

/// <summary>
/// The JSON values of a file, each as it is written there and checked to be one. The file is mapped, or held in native memory where it is compressed; a value has 2 GB at most.
/// </summary>
internal sealed class JsonTexts : IDisposable
{
    private readonly string _path;
    private readonly IRandomAccess _source;
    private readonly NativeByteBuffer? _held;
    private readonly bool _ignoresErrors;
    private readonly unsafe byte* _bytes;
    private readonly long _length;
    private readonly JsonLayout _layout;
    private long _at; // behind the last value
    private bool _isBegun; // whether the array's bracket was passed
    private long _start;
    private int _size;

    private unsafe JsonTexts(string path, IRandomAccess source, NativeByteBuffer? held, int heldLength, JsonLayout layout, bool ignoresErrors)
    {
        (_path, _source, _held, _ignoresErrors) = (path, source, held, ignoresErrors);
        _length = held is null ? source.Length : heldLength;
        if (held is not null) _bytes = held.Pointer;
        else if ((source as ILocalSource)?.Map(out long start) is { } map) _bytes = map.At(start, _length);
        if (Window(0).StartsWith(Utf8Text.ByteOrderMark)) _at = Utf8Text.ByteOrderMark.Length;
        _layout = layout == JsonLayout.Auto ? Found() : layout;
    }

    /// <summary>The value the last <see cref="MoveNext"/> found.</summary>
    public unsafe ReadOnlySpan<byte> Value => new(_bytes + _start, _size);

    /// <summary>Whether it was a line that is no JSON.</summary>
    public bool IsNull { get; private set; }

    /// <summary>Opens a file; without <paramref name="useAsync"/> it is done when it returns.</summary>
    public static async ValueTask<JsonTexts> OpenAsync(IFileStore store, string path, JsonLayout layout, bool ignoresErrors, bool useAsync, CancellationToken ct)
    {
        IRandomAccess source = await store.OpenAsync(path, ct).ConfigureAwait(false) ?? throw new FileNotFoundException($"'{path}' does not exist.", path);
        NativeByteBuffer? held = null;
        try
        {
            byte[] head = await StreamInput.HeadAsync(new RandomAccessStream(source, 0), useAsync, ct).ConfigureAwait(false);
            int length = 0;
            using Stream stream = StreamInput.Decompressed(new RandomAccessStream(source, 0), head, out bool isCompressed);
            if (isCompressed || source.Length > 0 && (source as ILocalSource)?.Map(out _) is null)
            {
                held = new(checked((int)Math.Clamp(source.Length * 2, 4096, 1 << 30)), pooled: true);
                while (true)
                {
                    if (length == held.Capacity) held.EnsureCapacity(length + 1L);
                    Memory<byte> room = held.Memory[length..held.Capacity];
                    int read = useAsync ? await stream.ReadAsync(room, ct).ConfigureAwait(false) : stream.Read(room.Span);
                    if (read == 0) break;
                    length += read;
                }
            }
            return new(path, source, held, length, layout, ignoresErrors);
        }
        catch
        {
            (held as IDisposable)?.Dispose();
            await DatasetFiles.CloseAsync(source, useAsync).ConfigureAwait(false);
            throw;
        }
    }

    // What a value that begins at a place may take.
    private unsafe ReadOnlySpan<byte> Window(long at) => new(_bytes + at, (int)Math.Min(_length - at, int.MaxValue));

    // The byte at a place, 0 at the end.
    private byte At(long at) => at < _length ? Window(at)[0] : (byte)0;

    private long PastWhite(long at)
    {
        while (at < _length)
        {
            ReadOnlySpan<byte> window = Window(at);
            int white = JsonScan.White(window, 0);
            at += white;
            if (white < window.Length) break;
        }
        return at;
    }

    // An array alone is one of rows; of lines that each hold an array these are the values.
    private JsonLayout Found()
    {
        long first = PastWhite(_at);
        if (At(first) != '[') return JsonLayout.Values;
        ReadOnlySpan<byte> rest = Window(first);
        int line = rest.IndexOf((byte)'\n');
        return line >= 0 && PastWhite(first + line) < _length && JsonScan.IsValid(rest[..line]) ? JsonLayout.Values : JsonLayout.Array;
    }

    public bool MoveNext()
    {
        IsNull = false;
        return _layout switch
        {
            JsonLayout.Lines => NextLine(),
            JsonLayout.Array => NextItem(),
            _ => NextValue(),
        };
    }

    private bool NextValue()
    {
        _at = PastWhite(_at);
        if (_at == _length) return false;
        Take(Window(_at));
        return true;
    }

    private bool NextLine()
    {
        _at = PastWhite(_at);
        if (_at == _length) return false;
        ReadOnlySpan<byte> rest = Window(_at);
        int end = rest.IndexOf((byte)'\n');
        if (end < 0) end = rest.Length;
        ReadOnlySpan<byte> line = rest[..end].TrimEnd(" \t\r"u8);
        if (JsonScan.IsValid(line) && Utf8Text.FirstInvalid(line) < 0) (_start, _size) = (_at, line.Length);
        else if (_ignoresErrors) (IsNull, _size) = (true, 0);
        else throw Wrong(line, _at);
        _at += end;
        return true;
    }

    private bool NextItem()
    {
        _at = PastWhite(_at);
        byte next = At(_at);
        if (!_isBegun)
        {
            if (_at == _length) return false;
            if (next != '[') throw new JsonFormatException($"{_path}: the file is to be one array, and begins with '{Utf8Text.Shown(Window(_at)[..1])}' (byte {_at}). format := 'auto' reads values one behind another too.");
            _isBegun = true;
            _at = PastWhite(_at + 1);
            if (At(_at) == ']') return Ended();
        }
        else if (next == ']') return Ended();
        else if (next == ',') _at = PastWhite(_at + 1);
        else throw new JsonFormatException($"{_path}: ',' or ']' is to stand behind an item of the array, at byte {_at}.");
        Take(Window(_at));
        return true;
    }

    // Nothing stands behind the array.
    private bool Ended()
    {
        long behind = PastWhite(_at + 1);
        return behind == _length ? false : throw new JsonFormatException($"{_path}: there is more behind the array, at byte {behind}.");
    }

    private void Take(ReadOnlySpan<byte> rest)
    {
        int end = JsonScan.Value(rest, 0, 0);
        if (end < 0 || Utf8Text.FirstInvalid(rest[..end]) >= 0) throw Wrong(end < 0 ? rest : rest[..end], _at);
        (_start, _size) = (_at, end);
        _at += end;
    }

    private JsonFormatException Wrong(ReadOnlySpan<byte> text, long at) => new($"{_path}: what begins at byte {at} is no JSON: {JsonScan.Failure(text)}");

    public void Dispose()
    {
        (_held as IDisposable)?.Dispose();
        DatasetFiles.Close(_source);
    }
}
