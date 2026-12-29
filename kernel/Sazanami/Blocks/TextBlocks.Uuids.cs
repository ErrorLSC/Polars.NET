using System.Buffers.Text;
using System.Security.Cryptography;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Blocks;

// UUIDs: blocks of 16 bytes each, big end first, as views over a buffer.
internal static unsafe partial class TextBlocks
{
    private const int UuidBytes = 16;

    /// <summary>
    /// The 16 bytes of each value with the first three fields of a Guid turned round: of Guids as .NET keeps them the UUIDs, big end first, of such UUIDs the
    /// Guids (<see cref="GuidOrder"/>). With <paramref name="room"/> they lie there, else in the scratch.
    /// </summary>
    /// <exception cref="InvalidDataException">A value has another length.</exception>
    public static ColumnBlock GuidsTurned(in ColumnBlock values, BlockScratch scratch, TextRoom? room = null)
    {
        ColumnBlock given = values;
        if (values.Encoding == BlockEncoding.Constant)
        {
            given.Length = 1;
            return Constant(GuidsTurned(BlockKernels.Flatten(given, StorageType.Views, scratch), scratch), values.Length);
        }
        ColumnBlock flat = BlockKernels.Flatten(values, StorageType.Views, scratch);
        ColumnBlock result = OfUuids(flat, scratch, room, out byte* bytes, out int used);
        UInt128* target = (UInt128*)result.Values;
        for (int row = 0; row < flat.Length; row++)
        {
            target[row] = default;
            if (!IsValid(flat, row)) continue;
            ReadOnlySpan<byte> value = flat.Bytes(row);
            if (value.Length != UuidBytes) throw new InvalidDataException($"A value holds {value.Length} bytes, where a Guid has {UuidBytes}.");
            GuidOrder.Swap(value, new(bytes + used, UuidBytes));
            SetLong((int*)(target + row), bytes, ref used, UuidBytes);
        }
        if (room is not null) *result.Buffers = room.End(used);
        return result;
    }

    /// <summary>A random UUID (version 4) for each of <paramref name="rows"/> rows.</summary>
    public static ColumnBlock RandomUuids(int rows, BlockScratch scratch, TextRoom? room = null)
    {
        ColumnBlock result = OfUuids(ColumnBlock.Nulls(rows), scratch, room, out byte* bytes, out int used);
        result.Valid = null;
        RandomNumberGenerator.Fill(new Span<byte>(bytes + used, rows * UuidBytes));
        UInt128* target = (UInt128*)result.Values;
        for (int row = 0; row < rows; row++)
        {
            // The version in the seventh byte, the variant in the ninth (RFC 9562).
            byte* uuid = bytes + used;
            uuid[6] = (byte)(uuid[6] & 0x0F | 0x40);
            uuid[8] = (byte)(uuid[8] & 0x3F | 0x80);
            target[row] = default;
            SetLong((int*)(target + row), bytes, ref used, UuidBytes);
        }
        if (room is not null) *result.Buffers = room.End(used);
        return result;
    }

    private static ColumnBlock OfUuids(in ColumnBlock like, BlockScratch scratch, TextRoom? room, out byte* bytes, out int used)
    {
        ColumnBlock result = Written(like.Length, (long)like.Length * UuidBytes, scratch, room, out used);
        result.Valid = like.Valid;
        bytes = result.Buffers->Pointer;
        return result;
    }

    /// <summary>UUIDs as .NET writes them by <paramref name="format"/>: 'D' (8-4-4-4-12), 'N' (no hyphens), 'B' (in braces) or 'P' (in parentheses), in lower case.</summary>
    public static ColumnBlock UuidsShown(in ColumnBlock uuids, char format, BlockScratch scratch, TextRoom? room = null)
    {
        ColumnBlock given = uuids;
        if (uuids.Encoding == BlockEncoding.Constant)
        {
            given.Length = 1;
            return Constant(UuidsShown(BlockKernels.Flatten(given, StorageType.Views, scratch), format, scratch), uuids.Length);
        }
        const int Most = 38;
        ColumnBlock flat = BlockKernels.Flatten(uuids, StorageType.Views, scratch);
        ColumnBlock result = Written(flat.Length, (long)flat.Length * Most, scratch, room, out int used);
        result.Valid = flat.Valid;
        byte* bytes = result.Buffers->Pointer;
        UInt128* target = (UInt128*)result.Values;
        for (int row = 0; row < flat.Length; row++)
        {
            target[row] = default;
            if (!IsValid(flat, row)) continue;
            Utf8Formatter.TryFormat(new Guid(flat.Bytes(row), bigEndian: true), new(bytes + used, Most), out int written, format);
            SetLong((int*)(target + row), bytes, ref used, written);
        }
        if (room is not null) *result.Buffers = room.End(used);
        return result;
    }

    /// <summary>Whether <paramref name="text"/> is a UUID, as a cast reads one: 8-4-4-4-12 hexadecimal digits in any case, with the hyphens or without, in braces or not.</summary>
    public static bool TryReadUuid(ReadOnlySpan<byte> text, out Guid uuid)
    {
        if (text.Length == 38 && text[0] == '{' && text[^1] == '}') text = text[1..^1];
        return Utf8Parser.TryParse(text, out uuid, out int read, text.Length == 32 ? 'N' : 'D') && read == text.Length;
    }

    private static ColumnBlock ReadUuids(in ColumnBlock texts, BlockScratch scratch, out ulong* failed)
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        ColumnBlock result = OfUuids(flat, scratch, null, out byte* bytes, out int used);
        UInt128* target = (UInt128*)result.Values;
        failed = null;
        for (int row = 0; row < flat.Length; row++)
        {
            target[row] = default;
            if (!IsValid(flat, row)) continue;
            if (!TryReadUuid(flat.Bytes(row), out Guid uuid))
            {
                Fail(ref failed, row, flat.Length, scratch);
                continue;
            }
            uuid.TryWriteBytes(new(bytes + used, UuidBytes), bigEndian: true, out _);
            SetLong((int*)(target + row), bytes, ref used, UuidBytes);
        }
        return result;
    }
}
