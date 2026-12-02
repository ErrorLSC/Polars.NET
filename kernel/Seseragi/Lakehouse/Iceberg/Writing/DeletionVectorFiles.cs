using System.Buffers;
using System.Buffers.Binary;
using System.IO.Hashing;
using System.Text.Encodings.Web;
using System.Text.Json;
using Kaminari.Sazanami.Bitmaps;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// Writes deletion vectors (format version 3) as Iceberg's Java library (1.12) writes them: one Puffin file per commit
/// (<c>PFA1</c>, the blobs from offset 4, the footer: <c>PFA1</c>, its JSON, the JSON's length (4 bytes, little-endian),
/// flags 0 (uncompressed), <c>PFA1</c>), one <c>deletion-vector-v1</c> blob per data file: the length of what follows
/// but the checksum (4 bytes, big-endian), the magic <c>D1 D3 39 64</c>, the rows as a portable 64-bit Roaring bitmap,
/// the CRC-32 of magic and bitmap (big-endian) — the serialization Delta's deletion vectors share. The footer names each
/// blob's field (<c>_pos</c>, 2147483645), its snapshot and sequence number as -1 (inherited), its offset and length,
/// and its <c>referenced-data-file</c> and <c>cardinality</c>. Each vector is a delete file of its own in the manifests
/// (format <c>PUFFIN</c>, the rows deleted as its record count, the blob's offset and size, the data file it references,
/// no metrics); the Puffin file's size is each one's file size.
/// </summary>
internal static class DeletionVectorFiles
{
    /// <summary>The field a deletion vector deletes by: the row position (<c>_pos</c>).</summary>
    public const int RowPositionFieldId = 2147483645;

    /// <summary>The magic of a Puffin file (at its start and around its footer).</summary>
    private static ReadOnlySpan<byte> PuffinMagic => "PFA1"u8;

    /// <summary>The magic number of a <c>deletion-vector-v1</c> blob.</summary>
    private static ReadOnlySpan<byte> VectorMagic => [0xD1, 0xD3, 0x39, 0x64];

    /// <summary>What the footer names as the writer.</summary>
    private static readonly string CreatedBy = $"Polars.NET Seseragi {typeof(DeletionVectorFiles).Assembly.GetName().Version?.ToString(3) ?? "0.0.0"}";

    private static readonly JsonWriterOptions Json = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    /// <summary>A data file's deletion vector to write: the data file (as the manifests list it) and the rows deleted.</summary>
    public readonly record struct Vector(ContentFile DataFile, RoaringBitmap64 Rows);

    /// <summary>
    /// Writes the vectors into one new Puffin file at <paramref name="relative"/> (of <paramref name="files"/>; its full
    /// location <paramref name="location"/>), in order; returns their delete files, in the same order.
    /// </summary>
    /// <exception cref="IcebergException">A file is at the path already, or a vector is empty.</exception>
    public static async ValueTask<List<ContentFile>> WriteAsync(IWritableFileSystem files, string relative, string location, IReadOnlyList<Vector> vectors,
        bool async, CancellationToken cancellationToken)
    {
        if (vectors.Count == 0) throw new ArgumentException("A Puffin file of deletion vectors holds at least one.", nameof(vectors));
        using var file = new NativeBufferWriter(4096);
        file.Write(PuffinMagic);
        var placed = new (long Offset, long Length)[vectors.Count];
        for (int i = 0; i < vectors.Count; i++)
        {
            RoaringBitmap64 rows = vectors[i].Rows;
            if (rows.IsEmpty) throw new IcebergException($"The deletion vector of '{vectors[i].DataFile.FilePath}' deletes no row.");
            int offset = file.WrittenCount, length = checked(4 + (int)rows.SerializedSize);
            BinaryPrimitives.WriteInt32BigEndian(file.GetSpan(4), length);
            file.Advance(4);
            file.Write(VectorMagic);
            rows.Serialize(file);
            BinaryPrimitives.WriteUInt32BigEndian(file.GetSpan(4), Crc32.HashToUInt32(file.WrittenSpan.Slice(offset + 4, length)));
            file.Advance(4);
            placed[i] = (offset, file.WrittenCount - offset);
        }
        file.Write(PuffinMagic);
        int footer = file.WrittenCount;
        using (var w = new Utf8JsonWriter(file, Json))
        {
            w.WriteStartObject();
            w.WriteStartArray("blobs");
            for (int i = 0; i < vectors.Count; i++)
            {
                w.WriteStartObject();
                w.WriteString("type", "deletion-vector-v1");
                w.WriteStartArray("fields");
                w.WriteNumberValue(RowPositionFieldId);
                w.WriteEndArray();
                w.WriteNumber("snapshot-id", -1);
                w.WriteNumber("sequence-number", -1);
                w.WriteNumber("offset", placed[i].Offset);
                w.WriteNumber("length", placed[i].Length);
                w.WriteStartObject("properties");
                w.WriteString("referenced-data-file", vectors[i].DataFile.FilePath);
                w.WriteString("cardinality", vectors[i].Rows.Cardinality.ToString(System.Globalization.CultureInfo.InvariantCulture));
                w.WriteEndObject();
                w.WriteEndObject();
            }
            w.WriteEndArray();
            w.WriteStartObject("properties");
            w.WriteString("created-by", CreatedBy);
            w.WriteEndObject();
            w.WriteEndObject();
        }
        int payload = file.WrittenCount - footer;
        BinaryPrimitives.WriteInt32LittleEndian(file.GetSpan(4), payload);
        file.Advance(4);
        BinaryPrimitives.WriteInt32LittleEndian(file.GetSpan(4), 0); // flags: the footer is not compressed
        file.Advance(4);
        file.Write(PuffinMagic);
        if (!await files.TryCreateAsync(relative, file.WrittenMemory, async, cancellationToken).ConfigureAwait(false))
            throw new IcebergException($"The file '{relative}' exists already; a delete file is never replaced.");
        long size = file.WrittenCount;
        return [.. vectors.Select((v, i) => new ContentFile
        {
            Status = EntryStatus.Added, DataSequenceNumber = 0, FileSequenceNumber = 0, Content = FileContent.PositionDeletes, FilePath = location,
            FileFormat = "PUFFIN", SpecId = v.DataFile.SpecId, Partition = v.DataFile.Partition, RecordCount = v.Rows.Cardinality, FileSizeInBytes = size,
            ReferencedDataFile = v.DataFile.FilePath, ContentOffset = placed[i].Offset, ContentSizeInBytes = placed[i].Length,
        })];
    }

    /// <summary>
    /// What names a delete file among a table's: its path, and a deletion vector's offset in it too (the vectors of one
    /// Puffin file are delete files of their own, each removed alone).
    /// </summary>
    public static string Key(ContentFile delete) =>
        delete.ContentOffset is long offset && delete.FileFormat.Equals("PUFFIN", StringComparison.OrdinalIgnoreCase)
            ? $"{delete.FilePath}#{offset.ToString(System.Globalization.CultureInfo.InvariantCulture)}"
            : delete.FilePath;

    /// <summary>Whether a delete file is a deletion vector.</summary>
    public static bool IsVector(ContentFile delete) => delete.FileFormat.Equals("PUFFIN", StringComparison.OrdinalIgnoreCase);
}
