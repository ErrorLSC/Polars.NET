using System.Buffers;
using System.Buffers.Text;
using System.Globalization;
using System.Numerics;
using System.Security.Cryptography;
using System.Text.Unicode;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Blocks;

/// <summary>A hash function of cryptography.</summary>
internal enum DigestKind
{
    /// <summary>16 bytes.</summary>
    Md5,

    /// <summary>20 bytes.</summary>
    Sha1,

    /// <summary>32 bytes.</summary>
    Sha256,
}

/// <summary>How bytes are written as text.</summary>
internal enum BytesText
{
    HexLower,
    HexUpper,
    Base64,
}

// Bytes and what texts say of them: digests, hexadecimal digits, Base64. A text is its bytes in UTF-8, so all of these take strings and binaries alike.
internal static unsafe partial class TextBlocks
{
    /// <summary>The digest of each value's bytes, as a binary.</summary>
    public static ColumnBlock Digested(in ColumnBlock values, DigestKind kind, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => Rewritten(values, new Digest(kind), scratch, memo, wanted);

    /// <summary>Writes the digest of <paramref name="bytes"/> to the start of <paramref name="to"/>: the bytes written, 32 at the most.</summary>
    public static int WriteDigest(DigestKind kind, ReadOnlySpan<byte> bytes, Span<byte> to) => kind switch
    {
        DigestKind.Md5 => MD5.HashData(bytes, to),
        DigestKind.Sha1 => SHA1.HashData(bytes, to),
        _ => SHA256.HashData(bytes, to),
    };

    private readonly struct Digest(DigestKind kind) : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => SHA256.HashSizeInBytes;

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row) => WriteDigest(kind, text, to);
    }

    /// <summary>The bytes of each value as text.</summary>
    public static ColumnBlock BytesShown(in ColumnBlock values, BytesText form, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) =>
        form == BytesText.Base64 ? Rewritten(values, new Base64Shown(), scratch, memo, wanted) : Rewritten(values, new HexShown(form == BytesText.HexUpper), scratch, memo, wanted);

    /// <summary>The bytes each text says, in hexadecimal digits of either case or in Base64; null where it says none.</summary>
    public static ColumnBlock BytesRead(in ColumnBlock texts, bool isBase64, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) =>
        isBase64 ? Rewritten(texts, new Base64Read(), scratch, memo, wanted) : Rewritten(texts, new HexRead(), scratch, memo, wanted);

    private readonly struct HexShown(bool upper) : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => checked(2 * text.Length);

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row) => HexText.Write(text, to, upper);
    }

    private readonly struct HexRead : IRewrite
    {
        public static bool MayLack => true;

        public int Most(ReadOnlySpan<byte> text, int row) => text.Length / 2;

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row) => HexText.TryRead(text, to) ? text.Length / 2 : -1;
    }

    private readonly struct Base64Shown : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => Base64.GetMaxEncodedToUtf8Length(text.Length);

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row)
        {
            Base64.EncodeToUtf8(text, to, out _, out int written);
            return written;
        }
    }

    private readonly struct Base64Read : IRewrite
    {
        public static bool MayLack => true;

        public int Most(ReadOnlySpan<byte> text, int row) => Base64.GetMaxDecodedFromUtf8Length(text.Length);

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row) => Base64.DecodeFromUtf8(text, to, out _, out int written) == OperationStatus.Done ? written : -1;
    }

    /// <summary>The text each binary is in UTF-8, null where it is none.</summary>
    public static ColumnBlock TextsOfBytes(in ColumnBlock values, BlockScratch scratch, MapMemo? memo = null) => Parts(values, new Utf8Whole(), scratch, memo);

    private readonly struct Utf8Whole : IPart
    {
        public static bool MayLack => true;

        public (int From, int Length) Of(ReadOnlySpan<byte> text, int row) => (0, Utf8.IsValid(text) ? text.Length : -1);
    }

    /// <summary>Integers of <paramref name="type"/> in hexadecimal digits without zeros before them, one below 0 as its two's complement in the type's width: .NET's format X, or x.</summary>
    public static ColumnBlock HexOf(in ColumnBlock values, IntegerType type, bool upper, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => type switch
    {
        Int8Type => HexOf<sbyte>(values, upper, scratch, memo, wanted),
        UInt8Type => HexOf<byte>(values, upper, scratch, memo, wanted),
        Int16Type => HexOf<short>(values, upper, scratch, memo, wanted),
        UInt16Type => HexOf<ushort>(values, upper, scratch, memo, wanted),
        Int32Type => HexOf<int>(values, upper, scratch, memo, wanted),
        UInt32Type => HexOf<uint>(values, upper, scratch, memo, wanted),
        Int64Type => HexOf<long>(values, upper, scratch, memo, wanted),
        _ => HexOf<ulong>(values, upper, scratch, memo, wanted),
    };

    /// <summary>The same of integers stored as <typeparamref name="T"/>.</summary>
    public static ColumnBlock HexOf<T>(in ColumnBlock values, bool upper, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) where T : unmanaged, IBinaryInteger<T> =>
        Shown<T, IntegerHex<T>>(values, new(upper), scratch, memo, wanted);

    private readonly struct IntegerHex<T>(bool upper) : IShow<T> where T : unmanaged, IBinaryInteger<T>
    {
        public int Most => 2 * sizeof(T);

        public int Write(T value, Span<byte> to)
        {
            value.TryFormat(to, out int written, upper ? "X" : "x", CultureInfo.InvariantCulture);
            return written;
        }
    }

    /// <summary>Each text in title case (<see cref="TitleCase"/>).</summary>
    public static ColumnBlock Titled(in ColumnBlock texts, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => Rewritten(texts, new Titles(), scratch, memo, wanted);

    private readonly struct Titles : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => TitleCase.Most(text);

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row) => TitleCase.Write(text, to);
    }

    /// <summary>The distance of each text from <paramref name="other"/> (<see cref="EditDistance"/>).</summary>
    public static ColumnBlock Distances(in ColumnBlock texts, ReadOnlyMemory<byte> other, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) =>
        Read<long, DistanceFrom>(texts, new(other), scratch, out _, memo, wanted);

    private readonly struct DistanceFrom(ReadOnlyMemory<byte> other) : IRead<long>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out long value)
        {
            value = EditDistance.Of(text, other.Span);
            return true;
        }
    }

    /// <summary>The distance of the texts of each row (<see cref="EditDistance"/>); null where either is.</summary>
    public static ColumnBlock Distances(in ColumnBlock first, in ColumnBlock second, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        ColumnBlock x = Flattened(first, second.Length, scratch), y = Flattened(second, first.Length, scratch);
        ulong* valid = BlockKernels.ValidInBoth(x, y, scratch);
        long* distances = scratch.RentPointer<long>(x.Length); // every row is written
        for (int row = 0; row < x.Length; row++)
        {
            bool asked = IsSet(valid, row) && (wanted.IsEmpty || (wanted[row >> 6] >> (row & 63) & 1) != 0);
            distances[row] = asked ? EditDistance.Of(x.Bytes(row), y.Bytes(row)) : 0;
        }
        return ColumnBlock.Flat(StorageType.Int64, distances, valid, x.Length);
    }
}
