using System.Buffers;
using Kaminari.Sazanami.Buffers;
using ZstdSharp;
using ZstdSharp.Unsafe;

namespace Kaminari.Sazanami.Compression;

/// <summary>
/// One-shot Zstandard frames over ZstdSharp (a managed port, no native library), with a decompression context and a
/// compression context (per level) kept per thread. Shared by the formats that compress whole buffers with Zstandard
/// (Parquet pages, Arrow IPC body buffers, Avro blocks).
/// </summary>
internal static unsafe class ZstdBlock
{
    /// <summary>The level Zstandard itself defaults to.</summary>
    public const int DefaultLevel = 3;

    [ThreadStatic] private static Decompressor? t_decompressor;
    [ThreadStatic] private static Decompressor? t_prefix; // streams starts of frames, its window bounded by their size
    [ThreadStatic] private static Compressor? t_compressor;
    [ThreadStatic] private static int t_level;

    /// <summary>Decompresses <paramref name="source"/> (one or more frames) into <paramref name="destination"/>; returns the bytes written.</summary>
    /// <exception cref="InvalidDataException">The data is damaged or does not fit.</exception>
    public static int Decompress(ReadOnlySpan<byte> source, Span<byte> destination)
    {
        try
        {
            return (t_decompressor ??= new Decompressor()).Unwrap(source, destination);
        }
        catch (Exception e) when (e is ZstdException or ArgumentException)
        {
            throw new InvalidDataException($"Zstandard data is damaged: {e.Message}", e);
        }
    }

    /// <summary>
    /// Decompresses the start of <paramref name="source"/> (one or more frames) into <paramref name="destination"/>: at
    /// least its first <paramref name="minimum"/> bytes (all of them when it holds fewer), and the rest of the block
    /// that reaches them as far as the destination has room (decoded anyway); returns the bytes written, the leading
    /// bytes of what <see cref="Decompress(ReadOnlySpan{byte}, Span{byte})"/> writes. Streams block by block: the
    /// blocks after are not decoded. A frame whose window is larger than the destination (and than 2 MiB, a streaming
    /// compressor's at its default level) is refused: a stream's buffers are its window's size, and the thread keeps
    /// them (a damaged header may ask for 128 MiB).
    /// </summary>
    /// <exception cref="InvalidDataException">The part decoded is damaged, or a frame's window is larger than the destination.</exception>
    public static int DecompressPrefix(ReadOnlySpan<byte> source, Span<byte> destination, int minimum)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(minimum);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(minimum, destination.Length);
        var decompressor = t_prefix ??= new Decompressor();
        try
        {
            decompressor.ResetStream();
            decompressor.SetParameter(ZSTD_dParameter.ZSTD_d_windowLogMax,
                Math.Clamp(32 - System.Numerics.BitOperations.LeadingZeroCount((uint)Math.Max(1, destination.Length - 1)), MinWindowLog, 27));
            // The destination offered up to the bytes wanted only: offered the whole frame's room, the decoder would
            // decode the whole frame at once.
            int read = 0, written = 0;
            while (written < minimum)
            {
                OperationStatus status = decompressor.UnwrapStream(source[read..], destination[written..minimum], out int consumed, out int produced);
                read += consumed;
                written += produced;
                if (status == OperationStatus.InvalidData) throw new InvalidDataException("Zstandard data is damaged.");
                if (status == OperationStatus.Done)
                {
                    if (read == source.Length) return written;
                    decompressor.ResetStream(); // the next frame
                }
                else if (consumed == 0 && produced == 0) throw new InvalidDataException("Zstandard data ends early.");
            }
            // The rest of the block decoded, already in the decoder's buffer: no more input, so no block after it.
            decompressor.UnwrapStream([], destination[written..], out _, out int flushed);
            return written + flushed;
        }
        catch (Exception e) when (e is ZstdException or ArgumentException)
        {
            throw new InvalidDataException($"Zstandard data is damaged: {e.Message}", e);
        }
        finally
        {
            decompressor.ResetStream();
        }
    }

    private const int MinWindowLog = 21;

    private const ulong Unknown = ulong.MaxValue, Error = ulong.MaxValue - 1; // ZSTD_CONTENTSIZE_UNKNOWN, ZSTD_CONTENTSIZE_ERROR

    /// <summary>
    /// Decompresses <paramref name="source"/> (one or more frames) into <paramref name="output"/>, grown as needed: to
    /// the sizes the frames declare, or, when one declares none (streaming writers), as the bytes come. Returns the
    /// bytes written.
    /// </summary>
    /// <exception cref="InvalidDataException">The data is damaged, ends early, or comes to more than <paramref name="maxLength"/> bytes.</exception>
    public static int Decompress(ReadOnlySpan<byte> source, NativeByteBuffer output, long maxLength = int.MaxValue)
    {
        var decompressor = t_decompressor ??= new Decompressor();
        try
        {
            ulong total;
            fixed (byte* p = source) total = Methods.ZSTD_findDecompressedSize(p, (nuint)source.Length);
            if (total == Error) throw new InvalidDataException("Zstandard data is damaged.");
            if (total != Unknown)
            {
                if (total > (ulong)maxLength) throw new InvalidDataException($"Zstandard data declares {total} bytes, more than {maxLength}.");
                output.EnsureCapacity((long)total);
                return decompressor.Unwrap(source, output.Span[..(int)total]);
            }
            // A frame declares no content size: stream it into the growing buffer, frame after frame.
            decompressor.ResetStream();
            try
            {
                output.EnsureCapacity(Math.Min(maxLength, Math.Max(4096L, (long)source.Length * 4)));
                int read = 0, written = 0;
                while (true)
                {
                    if (written == output.Capacity)
                    {
                        if (output.Capacity >= maxLength) throw new InvalidDataException($"Zstandard data comes to more than {maxLength} bytes.");
                        output.EnsureCapacity(Math.Min(maxLength, Math.Max(4096L, (long)output.Capacity * 2)));
                    }
                    OperationStatus status = decompressor.UnwrapStream(source[read..], output.Span[written..], out int consumed, out int produced);
                    read += consumed;
                    written += produced;
                    if (status == OperationStatus.Done && read == source.Length) return written;
                    if (status == OperationStatus.InvalidData) throw new InvalidDataException("Zstandard data is damaged.");
                    if (status == OperationStatus.NeedMoreData && read == source.Length && produced == 0) throw new InvalidDataException("Zstandard data ends early.");
                    if (status == OperationStatus.Done) decompressor.ResetStream(); // the next frame
                }
            }
            finally
            {
                decompressor.ResetStream(); // ready for one-shot use again
            }
        }
        catch (Exception e) when (e is ZstdException or ArgumentException)
        {
            throw new InvalidDataException($"Zstandard data is damaged: {e.Message}", e);
        }
    }

    /// <summary>
    /// The content size the first frame of <paramref name="source"/> declares in its header; -1 when it declares none
    /// (a streaming writer's). Not ZstdSharp's GetDecompressedSize, which gives a bound for such frames.
    /// </summary>
    /// <exception cref="InvalidDataException">The frame header is damaged.</exception>
    public static long DeclaredLength(ReadOnlySpan<byte> source)
    {
        ulong declared;
        fixed (byte* p = source) declared = Methods.ZSTD_getFrameContentSize(p, (nuint)source.Length);
        if (declared == Error) throw new InvalidDataException("Zstandard data is damaged: no frame header.");
        return declared == Unknown || declared > long.MaxValue ? -1 : (long)declared;
    }

    /// <summary>The largest frame <paramref name="length"/> input bytes can compress to.</summary>
    public static int MaxCompressedLength(int length) => Compressor.GetCompressBound(length);

    /// <summary>Compresses <paramref name="source"/> into one frame at <paramref name="level"/>; returns the compressed length.</summary>
    public static int Compress(ReadOnlySpan<byte> source, Span<byte> destination, int level = DefaultLevel)
    {
        if (t_compressor is null || t_level != level)
        {
            t_compressor?.Dispose();
            t_compressor = new Compressor(level);
            t_level = level;
        }
        return t_compressor.Wrap(source, destination);
    }
}
