using System.Buffers;
using System.Text;

namespace Kaminari.Sazanami.Identifiers;

/// <summary>A UUID's canonical text (8-4-4-4-12 hexadecimal digits) read as UTF-8 into the 16 bytes formats store it in.</summary>
internal static class UuidText
{
    /// <summary>
    /// The UUID <paramref name="utf8"/> spells (any case) as its 16 bytes, big-endian (the RFC's order: Iceberg's,
    /// Parquet's, Arrow's UUID extension's), into <paramref name="bigEndian"/>; false when it is not that text.
    /// </summary>
    public static bool TryParse(ReadOnlySpan<byte> utf8, Span<byte> bigEndian)
    {
        Span<char> text = stackalloc char[36];
        return utf8.Length == 36 && Ascii.ToUtf16(utf8, text, out _) == OperationStatus.Done && Guid.TryParseExact(text, "D", out Guid uuid)
               && uuid.TryWriteBytes(bigEndian, bigEndian: true, out _);
    }
}
