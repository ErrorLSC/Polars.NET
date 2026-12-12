using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Encodings;

namespace Kaminari.Seseragi.Lakehouse.Delta.Actions;

/// <summary>Points at the deletion vector of a data file: the rows of the file that no longer exist.</summary>
public sealed class DeletionVectorDescriptor
{
    /// <summary><c>u</c>: a file named by a UUID under the table; <c>p</c>: a file at an absolute path; <c>i</c>: inline.</summary>
    public required string StorageType { get; init; }
    /// <summary>The encoded UUID with optional prefix, the absolute path, or the inline bytes in Z85.</summary>
    public required string PathOrInlineDv { get; init; }
    /// <summary>Where the vector starts in its file; null when inline or at the start.</summary>
    public int? Offset { get; init; }
    /// <summary>The size of the serialized vector in bytes.</summary>
    public required int SizeInBytes { get; init; }
    /// <summary>The number of deleted rows.</summary>
    public required long Cardinality { get; init; }

    /// <summary>
    /// Identifies this vector within the table. Together with the data file path it is the key of a file in log replay.
    /// </summary>
    public string UniqueId => Offset is int offset ? $"{StorageType}{PathOrInlineDv}@{offset}" : $"{StorageType}{PathOrInlineDv}";

    /// <summary>Whether the vector is stored in the descriptor itself.</summary>
    public bool IsInline => StorageType == "i";

    /// <summary>
    /// For storage type <c>u</c>, the table-relative path of the vector file,
    /// <c>[prefix/]deletion_vector_UUID.bin</c>. For <c>p</c>, the absolute path the log stores (a URI), decoded: plain,
    /// as a file system takes it (<see cref="Storage.StorageLocations"/>).
    /// </summary>
    /// <exception cref="DeltaException">The vector is inline, or the descriptor is malformed.</exception>
    public string FilePath() => StorageType switch
    {
        "p" => Uri.UnescapeDataString(PathOrInlineDv),
        "u" => UuidPath(PathOrInlineDv),
        _ => throw new DeltaException($"Deletion vector of storage type '{StorageType}' has no file."),
    };

    /// <summary><c>[prefix/]deletion_vector_UUID.bin</c> of a <c>u</c> descriptor's text: a prefix, then the UUID in 20 Z85 characters.</summary>
    [SkipLocalsInit] // the UUID's bytes are written before they are read
    private static string UuidPath(string text)
    {
        if (text.Length < 20) throw new DeltaException($"Malformed deletion vector descriptor: '{text}' is shorter than the 20 characters of a UUID.");
        string prefix = text[..^20];
        Span<byte> bytes = stackalloc byte[16];
        Decode(text.AsSpan(text.Length - 20), bytes);
        // The 16 bytes are the UUID in big-endian order.
        string name = $"deletion_vector_{new Guid(bytes, bigEndian: true):D}.bin";
        return prefix.Length == 0 ? name : $"{prefix}/{name}";
    }

    /// <summary>Z85 text decoded, its refusal a malformed descriptor's.</summary>
    private static int Decode(ReadOnlySpan<char> text, Span<byte> bytes)
    {
        try
        {
            return Z85.Decode(text, bytes);
        }
        catch (FormatException e)
        {
            throw new DeltaException($"Malformed deletion vector descriptor: {e.Message}", e);
        }
    }

    /// <summary>For storage type <c>i</c>, the bytes <see cref="InlineBytes"/> decodes into (the vector padded to whole 4-byte groups).</summary>
    /// <exception cref="DeltaException">The vector is not inline, or its text is not Z85.</exception>
    public int InlineBufferLength
    {
        get
        {
            if (!IsInline) throw new DeltaException($"Deletion vector of storage type '{StorageType}' is not inline.");
            return PathOrInlineDv.Length % 5 == 0
                ? Z85.DecodedLength(PathOrInlineDv.Length)
                : throw new DeltaException($"Malformed deletion vector descriptor: the inline vector's text has {PathOrInlineDv.Length} characters, not a multiple of 5.");
        }
    }

    /// <summary>
    /// For storage type <c>i</c>, decodes the serialized vector into <paramref name="buffer"/> (at least
    /// <see cref="InlineBufferLength"/> bytes: stack or native memory) and returns it, without the padding.
    /// </summary>
    /// <exception cref="DeltaException">The vector is not inline, its text is not Z85, or it is shorter than its size.</exception>
    public ReadOnlySpan<byte> InlineBytes(Span<byte> buffer)
    {
        int padded = InlineBufferLength;
        if (buffer.Length < padded) throw new ArgumentException($"The buffer holds {buffer.Length} bytes, the vector needs {padded}.", nameof(buffer));
        // The encoder pads the vector to a multiple of four bytes; the descriptor carries the true size.
        if (SizeInBytes > padded)
            throw new DeltaException($"The inline deletion vector holds {padded} bytes but its descriptor says {SizeInBytes}.");
        Decode(PathOrInlineDv, buffer);
        return buffer[..SizeInBytes];
    }
}
