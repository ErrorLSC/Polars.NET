using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files;

/// <summary>Counts the records in the first bytes of a text file.</summary>
internal delegate long CountRecords(ReadOnlySpan<byte> text, bool whole);

/// <summary>
/// About how many rows files of text hold: by the records in the first bytes of a few of them, and the files' sizes. How many there are to the row only reading all of
/// them would tell; and of values nothing is said, for the first ones need not be like the others.
/// </summary>
internal sealed class TextDatasetStatistics(IFileStore store, IReadOnlyList<DatasetFile> files, FileVersions versions, CountRecords count) : DatasetStatistics(store, files, most: 4)
{
    /// <summary>The bytes of text looked at, and of compressed text, of which decompressors read more ahead than they give at first.</summary>
    private const int Looked = 64 << 10, LookedCompressed = 1 << 20;

    private readonly IReadOnlyList<DatasetFile> _files = files;
    private readonly IFileStore _store = store;

    protected override bool CountsRows => false;

    private readonly Lazy<bool> _plain = new(() => Plain(store, files, versions));

    /// <summary>
    /// Whether no file is compressed, by its first bytes: its records can then be looked for from its end. Every file is asked, and those of a remote store only where they are
    /// few (<see cref="DatasetStatistics.MostRemoteFiles"/>), else it is not known (false).
    /// </summary>
    public bool ArePlain => _plain.Value;

    private static bool Plain(IFileStore store, IReadOnlyList<DatasetFile> files, FileVersions versions)
    {
        if (DatasetLimits.Remote(store) && files.Count > MostRemoteFiles) return false;
        int compressed = 0;
        try
        {
            DualMode.Sync(WorkGroup.ForAsync(files.Count, Math.Min(files.Count, Environment.ProcessorCount), async (i, token) =>
            {
                if (Volatile.Read(ref compressed) > 0) return;
                IRandomAccess source = await DatasetFiles.OpenAsync(store, files[i], versions, i, token).ConfigureAwait(false);
                try
                {
                    byte[] head = await StreamInput.HeadAsync(new RandomAccessStream(source, 0), useAsync: false, token).ConfigureAwait(false);
                    StreamInput.Decompressed(new RandomAccessStream(source, 0), head, out bool found).Dispose();
                    if (found) Interlocked.Increment(ref compressed);
                }
                finally
                {
                    DatasetFiles.Close(source);
                }
            }, async: false, default));
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException or InvalidDataException or NotSupportedException)
        {
            return false; // who reads the file says what is wrong with it
        }
        return compressed == 0;
    }

    protected override FileRows Rows(int index, bool exactly)
    {
        IRandomAccess source = DualMode.Sync(DatasetFiles.OpenAsync(_store, _files[index], versions, index, default));
        try
        {
            byte[] head = DualMode.Sync(StreamInput.HeadAsync(new RandomAccessStream(source, 0), useAsync: false, default));
            var raw = new RandomAccessStream(source, 0);
            using Stream text = StreamInput.Decompressed(raw, head, out bool compressed);
            using var bytes = new NativeByteBuffer(compressed ? LookedCompressed : Looked, pooled: true);
            int most = compressed ? LookedCompressed : Looked;
            int read = text.ReadAtLeast(bytes.Span[..most], most, throwOnEndOfStream: false);
            bool whole = read < most;
            long records = count(bytes.Span[..read], whole);
            // (A file of one record as long as what was looked at has one at least.)
            return whole ? new(records, Exact: false, source.Length) : new(Math.Max(1, records) * ((double)source.Length / raw.Position), Exact: false, source.Length);
        }
        finally
        {
            DatasetFiles.Close(source);
        }
    }

    /// <summary>The lines that end in <paramref name="text"/>, those within quotes not counted; a last one without an end counts where the text is <paramref name="whole"/>.</summary>
    public static long Lines(ReadOnlySpan<byte> text, byte? quote, bool whole, byte? lineEnd = null)
    {
        byte end = lineEnd ?? (text.Contains((byte)'\n') ? (byte)'\n' : (byte)'\r');
        long lines = whole && !text.IsEmpty && text[^1] != end ? 1 : 0;
        if (quote is not { } q || !text.Contains(q)) return lines + text.Count(end);
        bool quoted = false;
        while (text.IndexOfAny(end, q) is >= 0 and var at)
        {
            if (text[at] == q) quoted = !quoted;
            else if (!quoted) lines++;
            text = text[(at + 1)..];
        }
        return lines;
    }

    /// <summary>The objects that end in the start of a JSON document: those of its array, or the one it is.</summary>
    public static long Elements(ReadOnlySpan<byte> text)
    {
        int depth = 0, outermost = text.TrimStart(" \t\r\n\uFEFF"u8) is [(byte)'[', ..] ? 1 : 0;
        long elements = 0;
        while (text.IndexOfAny("\"[]{}"u8) is >= 0 and var at)
        {
            byte found = text[at];
            text = text[(at + 1)..];
            switch (found)
            {
                case (byte)'"':
                    // To the string's end: a quote with a backslash before it (itself not escaped) is of the string.
                    while (text.IndexOfAny((byte)'"', (byte)'\\') is >= 0 and var next)
                    {
                        bool escape = text[next] == '\\';
                        text = text[Math.Min(text.Length, next + (escape ? 2 : 1))..];
                        if (!escape) break;
                    }
                    break;
                case (byte)'[' or (byte)'{':
                    depth++;
                    break;
                default:
                    if (--depth == outermost && found == '}') elements++;
                    break;
            }
        }
        return elements;
    }
}
