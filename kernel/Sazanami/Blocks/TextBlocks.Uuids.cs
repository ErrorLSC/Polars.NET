using System.Buffers.Text;
using System.Security.Cryptography;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Identifiers;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Blocks;

// UUIDs: blocks of 16 bytes each, big end first, as views over a buffer.
internal static unsafe partial class TextBlocks
{
    private const int UuidBytes = 16;

    /// <summary>
    /// The 16 bytes of each value with the first three fields of a Guid turned round: of Guids as .NET keeps them the UUIDs, big end first, of such UUIDs the
    /// Guids (<see cref="GuidOrder"/>). With a <paramref name="memo"/> they lie there, else in the scratch.
    /// </summary>
    /// <exception cref="InvalidDataException">A value has another length.</exception>
    public static ColumnBlock GuidsTurned(in ColumnBlock values, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => Rewritten(values, new GuidTurned(), scratch, memo, wanted);

    private readonly struct GuidTurned : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => UuidBytes;

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row)
        {
            if (text.Length != UuidBytes) throw new InvalidDataException($"A value holds {text.Length} bytes, where a Guid has {UuidBytes}.");
            GuidOrder.Swap(text, to[..UuidBytes]);
            return UuidBytes;
        }
    }

    /// <summary>A random UUID for each of <paramref name="rows"/> rows: of version 4, or where <paramref name="ascends"/> of version 7, each greater than all made before (<see cref="Uuid7"/>).</summary>
    public static ColumnBlock RandomUuids(int rows, BlockScratch scratch, TextRoom? room = null, bool ascends = false)
    {
        ColumnBlock result = OfUuids(ColumnBlock.Nulls(rows), scratch, room, out byte* bytes, out int used);
        result.Valid = null;
        RandomNumberGenerator.Fill(new Span<byte>(bytes + used, rows * UuidBytes));
        UInt128* target = (UInt128*)result.Values;
        long first = ascends ? Uuid7.Reserve(rows) : 0;
        for (int row = 0; row < rows; row++)
        {
            // The version in the seventh byte, the variant in the ninth (RFC 9562).
            byte* uuid = bytes + used;
            if (ascends) Uuid7.Stamp(first + row, new(uuid, UuidBytes));
            else
            {
                uuid[6] = (byte)(uuid[6] & 0x0F | 0x40);
                uuid[8] = (byte)(uuid[8] & 0x3F | 0x80);
            }
            target[row] = default;
            SetLong((int*)(target + row), bytes, ref used, UuidBytes);
        }
        if (room is not null) *result.Buffers = room.End(used);
        return result;
    }

    /// <summary>The version of each UUID, a UInt32: the four bits it is written in, 0 to 15.</summary>
    public static ColumnBlock UuidVersions(in ColumnBlock uuids, BlockScratch scratch, MapMemo? memo = null) => Read<uint, UuidVersion>(uuids, new(), scratch, out _, memo, default);

    private readonly struct UuidVersion : IRead<uint>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out uint value)
        {
            value = (uint)text[6] >> 4;
            return true;
        }
    }

    /// <summary>The time each UUID of version 7 was made at, in microseconds from 1970 on; null for one of another version, and beyond the year 9999.</summary>
    public static ColumnBlock UuidTimes(in ColumnBlock uuids, BlockScratch scratch, MapMemo? memo = null) => MapKernel.OrNull(uuids, StorageType.Views, new EachRead<long, UuidTime>(), scratch, memo);

    private readonly struct UuidTime : IRead<long>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out long value) => Uuid7.TryTime(text, out value);
    }

    private static ColumnBlock OfUuids(in ColumnBlock like, BlockScratch scratch, TextRoom? room, out byte* bytes, out int used)
    {
        ColumnBlock result = Written(like.Length, (long)like.Length * UuidBytes, scratch, room, out used);
        result.Valid = like.Valid;
        bytes = result.Buffers->Pointer;
        return result;
    }

    /// <summary>UUIDs as .NET writes them by <paramref name="format"/>: 'D' (8-4-4-4-12), 'N' (no hyphens), 'B' (in braces) or 'P' (in parentheses), in lower case.</summary>
    public static ColumnBlock UuidsShown(in ColumnBlock uuids, char format, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) => Rewritten(uuids, new UuidShown(format), scratch, memo, wanted);

    private readonly struct UuidShown(char format) : IRewrite
    {
        public int Most(ReadOnlySpan<byte> text, int row) => 38;

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row)
        {
            Utf8Formatter.TryFormat(new Guid(text, bigEndian: true), to, out int written, format);
            return written;
        }
    }

    /// <summary>Whether <paramref name="text"/> is a UUID, as a cast reads one: 8-4-4-4-12 hexadecimal digits in any case, with the hyphens or without, in braces or not.</summary>
    public static bool TryReadUuid(ReadOnlySpan<byte> text, out Guid uuid)
    {
        if (text.Length == 38 && text[0] == '{' && text[^1] == '}') text = text[1..^1];
        return Utf8Parser.TryParse(text, out uuid, out int read, text.Length == 32 ? 'N' : 'D') && read == text.Length;
    }

    private readonly struct EachUuidRead : IBlockMap
    {
        public ColumnBlock Of(in ColumnBlock flat, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            ColumnBlock result = OfUuids(flat, scratch, null, out byte* bytes, out int used);
            UInt128* target = (UInt128*)result.Values;
            for (int row = 0; row < flat.Length; row++)
            {
                target[row] = default;
                if (!IsSet(rows, row)) continue;
                if (!TryReadUuid(flat.Bytes(row), out Guid uuid))
                {
                    MapKernel.Fail(ref failed, row, flat.Length, scratch);
                    continue;
                }
                uuid.TryWriteBytes(new(bytes + used, UuidBytes), bigEndian: true, out _);
                SetLong((int*)(target + row), bytes, ref used, UuidBytes);
            }
            return result;
        }
    }
}
