using Kaminari.Seseragi.Files.Excel.Reading;
using Kaminari.Sazanami.Text.Xml;
using Kaminari.Seseragi.Files.Excel.Xml;

namespace Kaminari.Seseragi.Files.Excel.Xlsx;

/// <summary>
/// Loads <c>sharedStrings.xml</c> into a <see cref="SharedStringStore"/>, one <c>&lt;si&gt;</c> at a time as the
/// part decompresses. Rich-text runs are concatenated; phonetic runs (<c>rPh</c>) are left out.
/// </summary>
internal sealed class XlsxSharedStrings
{
    private readonly SharedStringStore _store = new();

    private XlsxSharedStrings() { }

    public static async ValueTask<SharedStringStore> LoadAsync(Stream part, bool useAsync, CancellationToken cancellationToken)
    {
        var loader = new XlsxSharedStrings();
        try
        {
            using var reader = new ChunkReader(part);
            await loader.LoadCoreAsync(reader, useAsync, cancellationToken).ConfigureAwait(false);
            return loader._store;
        }
        catch
        {
            loader._store.Dispose();
            throw;
        }
    }

    private async ValueTask LoadCoreAsync(ChunkReader reader, bool useAsync, CancellationToken ct)
    {
        while (true)
        {
            int consumed = ParseAvailable(reader.Buffered, reader.EndOfStream);
            reader.Consume(consumed);
            if (reader.EndOfStream) break;
            if (useAsync) await reader.FillAsync(ct).ConfigureAwait(false);
            else reader.Fill();
        }
    }

    // Parses every complete <si> element in the buffer (and the start of the part); returns the bytes consumed.
    private int ParseAvailable(ReadOnlySpan<byte> buffer, bool final)
    {
        int pos = 0;
        while (true)
        {
            int lt = buffer[pos..].IndexOf((byte)'<');
            if (lt < 0) return buffer.Length;
            int start = pos + lt;
            var rest = buffer[start..];
            if (!IsTag(rest, "si"u8, out int nameEnd))
            {
                // Some other tag (<?xml?>, <sst>, </sst>, …): skip past its '>'.
                int gt = rest.IndexOf((byte)'>');
                if (gt < 0) return final ? buffer.Length : start;
                pos = start + gt + 1;
                continue;
            }
            int tagEnd = rest.IndexOf((byte)'>');
            if (tagEnd < 0) return final ? throw Truncated() : start;
            if (rest[tagEnd - 1] == (byte)'/')
            {
                AddString(default);
                pos = start + tagEnd + 1;
                continue;
            }
            int close = FindEnd(rest, rest[1..nameEnd]);
            if (close < 0) return final ? throw Truncated() : start;
            AddString(rest[..close]);
            pos = start + close;
        }
    }

    // Appends the text of one <si> element.
    private void AddString(ReadOnlySpan<byte> si)
    {
        int start = _store.Length;
        var x = new XmlSpanScanner<ExcelXml>(si);
        ReadRuns(ref x, _store, default);
        // Escapes may span text tokens split by CDATA; decode over the whole string.
        if (_store.Length > start) _store.Truncate(start + ExcelXml.DecodeEscapes(_store.Since(start)));
        _store.EndString();
    }

    /// <summary>
    /// Appends the text of rich text (an <c>&lt;si&gt;</c> or <c>&lt;is&gt;</c>): its <c>&lt;t&gt;</c> elements
    /// outside phonetic runs (<c>&lt;rPh&gt;</c>), entities decoded, up to the end tag <paramref name="end"/> (or the
    /// end of the input when empty). False when the input ends first.
    /// </summary>
    internal static bool ReadRuns<T>(ref XmlSpanScanner<ExcelXml> x, T target, ReadOnlySpan<byte> end) where T : IXmlTextTarget
    {
        int phonetic = 0;
        bool inText = false;
        while (x.Read())
        {
            switch (x.Token)
            {
                case XmlToken.EndElement when !end.IsEmpty && x.Is(end):
                    return true;
                case XmlToken.StartElement when x.Is("rPh"u8):
                    if (!x.IsEmptyElement) phonetic++;
                    break;
                case XmlToken.EndElement when x.Is("rPh"u8):
                    phonetic--;
                    break;
                case XmlToken.StartElement when x.Is("t"u8):
                    inText = !x.IsEmptyElement && phonetic == 0;
                    break;
                case XmlToken.EndElement when x.Is("t"u8):
                    inText = false;
                    break;
                case XmlToken.Text when inText:
                    target.AppendXmlText(x.Text, x.IsCData);
                    break;
            }
        }
        return end.IsEmpty;
    }

    // "<si" or "<x:si" followed by whitespace, '>' or '/'. nameEnd = index after the (prefixed) name.
    internal static bool IsTag(ReadOnlySpan<byte> s, ReadOnlySpan<byte> localName, out int nameEnd)
    {
        nameEnd = 0;
        if (s.Length < 2 || s[0] != (byte)'<') return false;
        int i = 1;
        int end = i;
        while (end < s.Length && s[end] is not ((byte)' ' or (byte)'>' or (byte)'/' or (byte)'\t' or (byte)'\r' or (byte)'\n')) end++;
        if (end >= s.Length) return false;
        var name = s[i..end];
        int colon = name.IndexOf((byte)':');
        if (!name[(colon + 1)..].SequenceEqual(localName)) return false;
        nameEnd = end;
        return true;
    }

    // The index just past "</name>" (name with its prefix) in s, or -1.
    // (No copy of the tag: the name comes from the file, any length.)
    internal static int FindEnd(ReadOnlySpan<byte> s, ReadOnlySpan<byte> qualifiedName)
    {
        for (int at = 0, i; (i = s[at..].IndexOf("</"u8)) >= 0;)
        {
            at += i + 2;
            ReadOnlySpan<byte> rest = s[at..];
            if (rest.Length > qualifiedName.Length && rest.StartsWith(qualifiedName) && rest[qualifiedName.Length] == (byte)'>')
                return at + qualifiedName.Length + 1;
        }
        return -1;
    }

    private static ExcelFormatException Truncated() => new("The shared string table is truncated.");
}
