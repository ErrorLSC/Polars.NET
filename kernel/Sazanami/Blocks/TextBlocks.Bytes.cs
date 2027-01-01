using System.Buffers;
using System.Buffers.Binary;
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

    /// <summary>Digits to the base 2, eight a byte.</summary>
    Binary,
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
        form switch
        {
            BytesText.Base64 => Rewritten(values, new Base64Shown(), scratch, memo, wanted),
            BytesText.Binary => Rewritten(values, new BinaryShown(), scratch, memo, wanted),
            _ => Rewritten(values, new HexShown(form == BytesText.HexUpper), scratch, memo, wanted),
        };

    /// <summary>The bytes each text says, in hexadecimal digits of either case or in Base64; null where it says none.</summary>
    public static ColumnBlock BytesRead(in ColumnBlock texts, bool isBase64, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) =>
        isBase64 ? Rewritten(texts, new Base64Read(), scratch, memo, wanted) : Rewritten(texts, new HexRead(), scratch, memo, wanted);

    private readonly struct HexShown(bool upper) : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => checked(2 * text.Length);

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row) => HexText.Write(text, to, upper);
    }

    private readonly struct BinaryShown : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => checked(8 * text.Length);

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row)
        {
            for (int i = 0; i < text.Length; i++) text[i].TryFormat(to[(8 * i)..], out _, "b8", CultureInfo.InvariantCulture);
            return 8 * text.Length;
        }
    }

    private readonly struct HexRead : IRewrite
    {
        public static bool MayLack => true;

        public int Most(ReadOnlySpan<byte> text, int row) => text.Length / 2;

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row) => HexText.TryRead(text, to) ? text.Length / 2 : -1;
    }

    /// <summary>The bytes each text says in binary digits (<see cref="BinaryText"/>); null where one is none.</summary>
    public static ColumnBlock BitsRead(in ColumnBlock texts, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => Rewritten(texts, new BinaryRead(), scratch, memo, wanted);

    private readonly struct BinaryRead : IRewrite
    {
        public static bool MayLack => true;

        public int Most(ReadOnlySpan<byte> text, int row) => BinaryText.Bytes(text.Length);

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row) => BinaryText.TryRead(text, to) ? BinaryText.Bytes(text.Length) : -1;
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

    /// <summary>Integers in digits to the base 2 without zeros before them, one below 0 as its two's complement in the type's width.</summary>
    public static ColumnBlock BinaryOf<T>(in ColumnBlock values, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) where T : unmanaged, IBinaryInteger<T> =>
        Shown<T, IntegerBinary<T>>(values, new(), scratch, memo, wanted);

    private readonly struct IntegerBinary<T> : IShow<T> where T : unmanaged, IBinaryInteger<T>
    {
        public int Most => 8 * sizeof(T);

        public int Write(T value, Span<byte> to)
        {
            value.TryFormat(to, out int written, "b", CultureInfo.InvariantCulture);
            return written;
        }
    }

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

    /// <summary>Each text with its accents left out (<see cref="Accents"/>).</summary>
    public static ColumnBlock WithoutAccents(in ColumnBlock texts, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => Rewritten(texts, new Unaccented(), scratch, memo, wanted);

    private readonly struct Unaccented : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => Accents.Most(text);

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row) => Accents.Strip(text, to);
    }

    /// <summary>Each text percent-encoded (<see cref="UrlText"/>).</summary>
    public static ColumnBlock UrlEncoded(in ColumnBlock texts, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => Rewritten(texts, new UrlWritten(), scratch, memo, wanted);

    /// <summary>The text each percent-encoded one stands for; null where its bytes are no UTF-8.</summary>
    public static ColumnBlock UrlDecoded(in ColumnBlock texts, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => Rewritten(texts, new UrlRead(), scratch, memo, wanted);

    private readonly struct UrlWritten : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => UrlText.EncodedLength(text);

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row) => UrlText.Encode(text, to);
    }

    private readonly struct UrlRead : IRewrite
    {
        public static bool MayLack => true;

        public int Most(ReadOnlySpan<byte> text, int row) => text.Length;

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row) => UrlText.Decode(text, to);
    }

    /// <summary>Counts of bytes (Int64) as people read them (<see cref="ByteSizes.Write"/>).</summary>
    public static ColumnBlock ByteSizesShown(in ColumnBlock counts, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => Shown<long, ByteSizeShown>(counts, new(), scratch, memo, wanted);

    private readonly struct ByteSizeShown : IShow<long>
    {
        public int Most => ByteSizes.MostWritten;

        public int Write(long value, Span<byte> to) => ByteSizes.Write(value, to);
    }

    /// <summary>The bytes each text says (<see cref="ByteSizes.TryParseNamed"/>), a UInt64; null where it says none.</summary>
    public static ColumnBlock ByteSizesRead(in ColumnBlock texts, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) =>
        MapKernel.OrNull(texts, StorageType.Views, new EachRead<ulong, ByteSizeRead>(), scratch, memo, wanted);

    private readonly struct ByteSizeRead : IRead<ulong>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out ulong value) => ByteSizes.TryParseNamed(text, out value);
    }

    /// <summary>The eight bytes of each value from <paramref name="from"/> on as a number, the lowest first, a UInt64; null where there are fewer.</summary>
    public static ColumnBlock NumbersOfBytes(in ColumnBlock values, int from, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) =>
        MapKernel.OrNull(values, StorageType.Views, new EachRead<ulong, NumberOfBytes>(new(from)), scratch, memo, wanted);

    private readonly struct NumberOfBytes(int from) : IRead<ulong>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out ulong value)
        {
            value = 0;
            return text.Length >= from && BinaryPrimitives.TryReadUInt64LittleEndian(text[from..], out value);
        }
    }
}
