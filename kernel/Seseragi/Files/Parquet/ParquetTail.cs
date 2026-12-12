using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Parquet;

/// <summary>
/// The end of a Parquet file as opening it reads it: its last bytes (up to <see cref="ParquetMetadata.TailGuess"/>, in
/// one read) and the footer's bytes, a slice of them, or read apart (one more read) when the footer is longer. The
/// magics and the footer's length are checked; the footer is not parsed. Holds pooled native buffers: its one owner
/// disposes it (copies share the buffers).
/// </summary>
internal readonly struct ParquetTail : IDisposable
{
    private readonly NativeByteBuffer _tail;
    private readonly NativeByteBuffer? _apart;

    private ParquetTail(NativeByteBuffer tail, int tailLength, NativeByteBuffer? apart, int footerLength, bool encrypted)
    {
        _tail = tail;
        _apart = apart;
        TailLength = tailLength;
        FooterLength = footerLength;
        Encrypted = encrypted;
    }

    /// <summary>How many of the file's last bytes were read first (all of them when the file is that short).</summary>
    public int TailLength { get; }

    /// <summary>The footer's length.</summary>
    public int FooterLength { get; }

    /// <summary>Whether the footer is encrypted (<c>PARE</c> at the end).</summary>
    public bool Encrypted { get; }

    /// <summary>The file's last bytes, read first: the opener may reuse the buffer once the footer is parsed.</summary>
    public Memory<byte> Tail => _tail.Memory[..TailLength];

    /// <summary>Whether the footer was read apart (longer than the tail held).</summary>
    public bool Apart => _apart is not null;

    /// <summary>The footer's bytes (before its length and the magic).</summary>
    public ReadOnlyMemory<byte> Footer => _apart is { } apart
        ? apart.Memory[..FooterLength]
        : _tail.Memory.Slice(TailLength - ParquetMagic.TailLength - FooterLength, FooterLength);

    /// <summary>The bytes the tail holds before the footer (none when the footer was read apart).</summary>
    public ReadOnlySpan<byte> BeforeFooter => _apart is null ? _tail.Span[..(TailLength - ParquetMagic.TailLength - FooterLength)] : [];

    /// <summary>Returns the buffers to the pool.</summary>
    public void Dispose()
    {
        _tail.Release();
        _apart?.Release();
    }

    /// <summary>
    /// Reads the end of a Parquet file. A file the tail holds whole (up to 64 KiB) must start with a magic too. Errors
    /// name the file as <paramref name="name"/> (such as "The data", or its path); an encrypted footer (<c>PARE</c>) is
    /// read with <paramref name="allowEncrypted"/>, else refused; <paramref name="endedEarly"/> makes the failure of a
    /// read that gave fewer bytes than the file's length promised.
    /// </summary>
    /// <exception cref="ParquetFormatException">The file is not a Parquet file, or its footer length is damaged.</exception>
    public static async ValueTask<ParquetTail> ReadAsync(IRandomAccess source, string name, bool allowEncrypted, Func<long, int, int, Exception> endedEarly,
        bool useAsync, CancellationToken ct)
    {
        long length = source.Length;
        if (length < ParquetMagic.Length + ParquetMagic.TailLength) throw new ParquetFormatException($"{name} ({length} bytes) is too short to be a Parquet file.");
        int tailLength = (int)Math.Min(length, ParquetMetadata.TailGuess);
        // Every byte is read into before it is looked at: the pooled buffers are taken as they are.
        var tail = new NativeByteBuffer(tailLength, pooled: true);
        NativeByteBuffer? apart = null;
        try
        {
            await RandomAccessReads.ReadExactlyAsync(source, length - tailLength, tail.Memory[..tailLength], useAsync, endedEarly, ct).ConfigureAwait(false);
            ReadOnlySpan<byte> bytes = tail.Span[..tailLength];
            if (tailLength == length && !bytes[..ParquetMagic.Length].SequenceEqual(ParquetMagic.Plain) && !bytes[..ParquetMagic.Length].SequenceEqual(ParquetMagic.Encrypted))
                throw new ParquetFormatException($"{name} is not a Parquet file (no PAR1 at the start).");
            ReadOnlySpan<byte> last = bytes[^ParquetMagic.TailLength..];
            bool encrypted = last[ParquetMagic.Length..].SequenceEqual(ParquetMagic.Encrypted);
            int footerLength = ParquetMetadata.FooterLength(last, name, allowEncrypted);
            if (footerLength > length - ParquetMagic.Length - ParquetMagic.TailLength)
                throw new ParquetFormatException($"{name} has a footer ({footerLength} bytes) longer than the file.");
            if (footerLength > tailLength - ParquetMagic.TailLength)
            {
                apart = new NativeByteBuffer(footerLength, pooled: true);
                await RandomAccessReads.ReadExactlyAsync(source, length - ParquetMagic.TailLength - footerLength, apart.Memory[..footerLength], useAsync, endedEarly, ct)
                    .ConfigureAwait(false);
            }
            return new ParquetTail(tail, tailLength, apart, footerLength, encrypted);
        }
        catch
        {
            tail.Release();
            apart?.Release();
            throw;
        }
    }
}
