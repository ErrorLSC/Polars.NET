using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Json;
using Microsoft.FSharp.Collections;

namespace Kaminari.Inazuma.Files;

/// <summary>What a table of files themselves has of each.</summary>
internal enum FileContent
{
    /// <summary>Its path alone.</summary>
    Path,

    /// <summary>Its path, its text, its size and when it was written.</summary>
    Text,

    /// <summary>The same with its bytes.</summary>
    Bytes,

    /// <summary>A row for each JSON value in it, as it is written there.</summary>
    Json,
}

/// <summary>What is read of files that are no tables themselves.</summary>
/// <param name="Content">What of each.</param>
/// <param name="Layout">How JSON values lie in a file.</param>
/// <param name="IgnoreErrors">Whether a line that is no JSON is a null; else it fails the read.</param>
/// <param name="PathColumn">The column of the path beside JSON values; null for none.</param>
/// <param name="JsonType">The type of the column of JSON values.</param>
internal sealed record FileContentOptions(FileContent Content, JsonLayout Layout = JsonLayout.Auto, bool IgnoreErrors = false, string? PathColumn = null, IArrowType? JsonType = null);

/// <summary>Files as a table of their paths, their contents or the JSON values in them, read one file after another: a file's content is one value, in native memory.</summary>
internal sealed class FileContentSource(DatasetListing listing, FileContentOptions options) : IBatchSource
{
    // (A batch ends behind so many rows, or the value that takes its bytes past this.)
    private const int BatchRows = 8192;
    private const long BatchBytes = 16 << 20;

    private static readonly TimestampType s_instant = new(TimeUnit.Microsecond, "UTC");

    private readonly Field[] _fields = options.Content switch
    {
        FileContent.Path => [new("file", StringViewType.Default, false)],
        FileContent.Json => [new("json", options.JsonType ?? StringViewType.Default, true), .. options.PathColumn is { } path ? [new Field(path, StringViewType.Default, false)] : (Field[])[]],
        _ =>
        [
            new("filename", StringViewType.Default, false),
            new("content", options.Content == FileContent.Text ? StringViewType.Default : BinaryViewType.Default, false),
            new("size", Int64Type.Default, false),
            new("last_modified", s_instant, true),
        ],
    };

    public string Name => "files";

    public string Kind => "files";

    public LogicalSchema Schema => field ??= new(ListModule.OfSeq(_fields.Select(static f => new LogicalField(f.Name, LogicalType.NewArrow(f.DataType), f.IsNullable))));

    public long? ExactRows => options.Content == FileContent.Json ? null : listing.Files.Count;

    public IBatchStream Open(IReadOnlyList<int> columns) => new Batches(listing, options, new([.. columns.Select(c => _fields[c])], null), [.. columns]);

    private sealed class Batches(DatasetListing listing, FileContentOptions options, Schema schema, int[] columns) : IBatchStream
    {
        private int _next; // the file read next
        private JsonTexts? _texts;
        private string _path = "";

        public Schema Schema => schema;

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default) => ReadAsync(useAsync: false, cancellationToken).GetAwaiter().GetResult();

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => ReadAsync(useAsync: true, cancellationToken);

        // (Without useAsync it is done when it returns.)
        private async ValueTask<RecordBatch?> ReadAsync(bool useAsync, CancellationToken ct)
        {
            NativeColumnBuilder[] made = [.. schema.FieldsList.Select(static f => NativeColumnBuilder.Create(f.DataType))];
            try
            {
                int rows = 0;
                long bytes = 0;
                while (rows < BatchRows && bytes < BatchBytes)
                {
                    ct.ThrowIfCancellationRequested();
                    if (options.Content == FileContent.Json)
                    {
                        if (_texts is null)
                        {
                            if (_next == listing.Files.Count) break;
                            _path = listing.Files[_next++].Path;
                            _texts = await JsonTexts.OpenAsync(listing.Store, _path, options.Layout, options.IgnoreErrors, useAsync, ct).ConfigureAwait(false);
                        }
                        if (!_texts.MoveNext())
                        {
                            _texts.Dispose();
                            _texts = null;
                            continue;
                        }
                        bytes += AppendValue(made);
                    }
                    else
                    {
                        if (_next == listing.Files.Count) break;
                        bytes += await AppendFileAsync(made, _next++, useAsync, ct).ConfigureAwait(false);
                    }
                    rows++;
                }
                return rows == 0 ? null : new RecordBatch(schema, made.Select(static b => b.ExportArray()), rows);
            }
            finally
            {
                foreach (NativeColumnBuilder builder in made) builder.Dispose();
            }
        }

        private int AppendValue(NativeColumnBuilder[] made)
        {
            ReadOnlySpan<byte> value = _texts!.Value;
            for (int c = 0; c < columns.Length; c++)
            {
                var texts = (NativeBinaryViewBuilder)made[c];
                if (columns[c] == 1) texts.AppendUtf8(_path);
                else if (_texts.IsNull) texts.AppendNull();
                else texts.Append(value);
            }
            return value.Length;
        }

        private async ValueTask<long> AppendFileAsync(NativeColumnBuilder[] made, int file, bool useAsync, CancellationToken ct)
        {
            string path = listing.Files[file].Path;
            StoredFile stored = listing.Versions[file]!.Value;
            long size = stored.Size;
            int content = System.Array.IndexOf(columns, 1);
            if (content >= 0)
            {
                IRandomAccess source = await listing.Store.OpenAsync(path, ct).ConfigureAwait(false) ?? throw new FileNotFoundException($"'{path}' does not exist.", path);
                try
                {
                    // (As long as it is now, should it have been written since it was listed.)
                    size = source.Length;
                    if (size > System.Array.MaxLength) throw new NotSupportedException($"'{path}' has {size} bytes: a value holds 2 GB at most.");
                    var builder = (NativeBinaryViewBuilder)made[content];
                    Memory<byte> room = builder.BeginMemory((int)size);
                    for (int read = 0; read < room.Length;)
                    {
                        int more = await RandomAccessReads.ReadAsync(source, read, room[read..], useAsync, ct).ConfigureAwait(false);
                        if (more == 0) throw new EndOfStreamException($"'{path}' was cut short while it was read: it ends at byte {read} of {size}.");
                        read += more;
                    }
                    if (options.Content == FileContent.Text && Utf8Text.FirstInvalid(room.Span) is >= 0 and var at)
                        throw new InvalidDataException($"read_text: '{path}' is no text in UTF-8 (byte {at} is not valid). read_blob reads it as bytes.");
                    builder.EndValue(room.Length);
                }
                finally
                {
                    await DatasetFiles.CloseAsync(source, useAsync).ConfigureAwait(false);
                }
            }
            for (int c = 0; c < columns.Length; c++)
            {
                switch (columns[c])
                {
                    case 0:
                        ((NativeBinaryViewBuilder)made[c]).AppendUtf8(path);
                        break;
                    case 2:
                        ((NativeFixedWidthBuilder<long>)made[c]).Append(size);
                        break;
                    case 3 when stored.LastModified is { } written:
                        ((NativeFixedWidthBuilder<long>)made[c]).Append((written.UtcTicks - DateTimeOffset.UnixEpoch.Ticks) / TimeSpan.TicksPerMicrosecond);
                        break;
                    case 3:
                        made[c].AppendNull();
                        break;
                }
            }
            return content >= 0 ? size : 0;
        }

        public void Dispose()
        {
            _texts?.Dispose();
            _texts = null;
        }
    }
}
