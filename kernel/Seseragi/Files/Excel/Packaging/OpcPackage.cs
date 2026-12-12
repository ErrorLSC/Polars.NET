using System.IO.Compression;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Text.Xml;
using Kaminari.Seseragi.Files.Excel.Xml;

namespace Kaminari.Seseragi.Files.Excel.Packaging;

/// <summary>A relationship of an OPC part: id, type URI and the target part name (resolved, without a leading slash).</summary>
internal readonly record struct OpcRelationship(string Id, string Type, string Target)
{
    /// <summary>Whether the type URI ends with <c>/</c><paramref name="suffix"/> (transitional and strict URIs differ
    /// only before the last segment).</summary>
    public bool IsType(string suffix) =>
        Type.EndsWith(suffix, StringComparison.Ordinal) && Type.Length > suffix.Length && Type[^(suffix.Length + 1)] == '/';
}

/// <summary>
/// The zip (Open Packaging Conventions) container of an xlsx or xlsb workbook: part lookup (part names are
/// case-insensitive), relationships, and the small parts read whole.
/// </summary>
internal sealed class OpcPackage : IDisposable
{
    private readonly ZipArchive _zip;
    private readonly Dictionary<string, ZipArchiveEntry> _entries = new(StringComparer.OrdinalIgnoreCase);
    private readonly NativeByteBuffer? _copy;

    private OpcPackage(Stream stream, bool leaveOpen, NativeByteBuffer? copy)
    {
        _copy = copy;
        try
        {
            _zip = new ZipArchive(stream, ZipArchiveMode.Read, leaveOpen);
        }
        catch (InvalidDataException e)
        {
            Dispose();
            throw new ExcelFormatException("The workbook is not a valid zip archive.", e);
        }
        foreach (var e in _zip.Entries) _entries.TryAdd(e.FullName.Replace('\\', '/').TrimStart('/'), e);
    }

    /// <summary>Opens a package over a seekable stream; <paramref name="copy"/> is the native memory behind the
    /// stream when the workbook was copied there (released on dispose).</summary>
    public static OpcPackage Open(Stream stream, bool leaveOpen, NativeByteBuffer? copy) => new(stream, leaveOpen, copy);

    public bool HasPart(string name) => _entries.ContainsKey(name);

    /// <summary>Opens a part for streaming (decompressing) reads; a corrupt entry is an <see cref="ExcelFormatException"/>.</summary>
    public Stream OpenPart(string name)
    {
        if (!_entries.TryGetValue(name, out var e)) throw new ExcelFormatException($"The workbook lacks the part '{name}'.");
        try
        {
            return new CorruptionStream(e.Open(), name);
        }
        catch (InvalidDataException x)
        {
            throw Corrupt(name, x);
        }
    }

    /// <summary>Reads a small XML part whole into native memory (a UTF-8 byte order mark dropped).</summary>
    public PartBytes ReadPart(string name)
    {
        var part = ReadBinaryPart(name);
        int start = XmlText.Utf8Start(part.Span);
        if (start < 0)
        {
            part.Dispose();
            throw ExcelXml.Utf16Part();
        }
        return part.From(start);
    }

    /// <summary>Reads a small part whole into native memory, as stored.</summary>
    public PartBytes ReadBinaryPart(string name)
    {
        if (!_entries.TryGetValue(name, out var e)) throw new ExcelFormatException($"The workbook lacks the part '{name}'.");
        if (e.Length > int.MaxValue) throw new ExcelFormatException($"The part '{name}' is larger than 2 GiB.");
        var buffer = new NativeByteBuffer((int)e.Length);
        try
        {
            using var s = e.Open();
            s.ReadExactly(buffer.Span[..(int)e.Length]);
            return new PartBytes(buffer, 0, (int)e.Length);
        }
        catch (Exception x)
        {
            buffer.Release();
            if (x is InvalidDataException or EndOfStreamException) throw Corrupt(name, x);
            throw;
        }
    }

    private static ExcelFormatException Corrupt(string name, Exception inner) =>
        new($"The workbook's part '{name}' is corrupt: {inner.Message}", inner);

    // A part's stream whose decompression failures name the part.
    private sealed class CorruptionStream(Stream inner, string name) : Stream
    {
        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override int Read(Span<byte> buffer)
        {
            try
            {
                return inner.Read(buffer);
            }
            catch (InvalidDataException x)
            {
                throw Corrupt(name, x);
            }
        }

        public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            try
            {
                return await inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
            }
            catch (InvalidDataException x)
            {
                throw Corrupt(name, x);
            }
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void Flush() { }

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (disposing) inner.Dispose();
            base.Dispose(disposing);
        }

        public override ValueTask DisposeAsync() => inner.DisposeAsync();
    }

    /// <summary>The relationships of a part (the package itself for <c>""</c>); empty when it has none.</summary>
    public IReadOnlyList<OpcRelationship> Relationships(string sourcePart)
    {
        int slash = sourcePart.LastIndexOf('/');
        string dir = slash < 0 ? "" : sourcePart[..(slash + 1)];
        string file = slash < 0 ? sourcePart : sourcePart[(slash + 1)..];
        string relsName = $"{dir}_rels/{file}.rels";
        if (!HasPart(relsName)) return [];
        using var bytes = ReadPart(relsName);
        List<OpcRelationship> list = [];
        var x = new XmlSpanScanner<ExcelXml>(bytes.Span);
        while (x.Read())
        {
            if (x.Token != XmlToken.StartElement || !x.Is("Relationship"u8)) continue;
            if (x.TryGetAttribute("TargetMode"u8, out var mode) && mode.SequenceEqual("External"u8)) continue;
            if (!x.TryGetAttribute("Id"u8, out var id) || !x.TryGetAttribute("Type"u8, out var type)
                || !x.TryGetAttribute("Target"u8, out var target)) continue;
            list.Add(new(XmlText.DecodeString<ExcelXml>(id), XmlText.DecodeString<ExcelXml>(type),
                Resolve(dir, Uri.UnescapeDataString(XmlText.DecodeString<ExcelXml>(target)))));
        }
        return list;
    }

    // A relationship target relative to the source part's folder, or absolute from the package root.
    private static string Resolve(string dir, string target)
    {
        target = target.Replace('\\', '/');
        string path = target.StartsWith('/') ? target[1..] : dir + target;
        if (!path.Contains("..") && !path.Contains("./")) return path;
        List<string> parts = [];
        foreach (var seg in path.Split('/'))
        {
            if (seg is "" or ".") continue;
            if (seg == "..")
            {
                if (parts.Count > 0) parts.RemoveAt(parts.Count - 1);
                continue;
            }
            parts.Add(seg);
        }
        return string.Join('/', parts);
    }

    public void Dispose()
    {
        _zip?.Dispose();
        _copy?.Release();
    }
}

/// <summary>A part read whole into native memory: its bytes from <c>start</c> on.</summary>
internal sealed class PartBytes(NativeByteBuffer buffer, int start, int length) : IDisposable
{
    public ReadOnlySpan<byte> Span => buffer.Span.Slice(start, length);

    /// <summary>The same bytes from <paramref name="offset"/> on (the buffer handed over).</summary>
    public PartBytes From(int offset) => offset == 0 ? this : new(buffer, start + offset, length - offset);

    public void Dispose() => buffer.Release();
}
