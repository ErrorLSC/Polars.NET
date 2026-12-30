using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Blocks;

/// <summary>Strings in the normalization forms of Unicode.</summary>
internal static unsafe partial class TextBlocks
{
    /// <summary>What brings UTF-8 text into a normalization form; a thread has its own.</summary>
    internal interface ITextNormalizer : IDisposable
    {
        /// <summary>Whether <paramref name="text"/> is in the form.</summary>
        bool IsNormalized(ReadOnlySpan<byte> text);

        /// <summary>Writes <paramref name="text"/> in the form to <paramref name="made"/>; false, with nothing written, where it is in the form already.</summary>
        bool TryNormalize(ReadOnlySpan<byte> text, NativeBufferWriter made);
    }

    /// <summary>What a thread needs to normalize strings; <paramref name="normalizer"/> is disposed with it.</summary>
    internal sealed class NormalizeWork(ITextNormalizer normalizer) : IDisposable
    {
        public ITextNormalizer Normalizer => normalizer;

        public TextRoom Room { get; } = new();

        public NativeBufferWriter Made { get; } = new();

        public void Dispose()
        {
            normalizer.Dispose();
            Room.Dispose();
            Made.Dispose();
        }
    }

    /// <summary>Each string of the rows <paramref name="wanted"/> in the form: a constant once, the entries of a dictionary with fewer entries than rows once each.</summary>
    public static ColumnBlock Normalized(in ColumnBlock texts, NormalizeWork work, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        ColumnBlock given = texts;
        if (texts.Encoding == BlockEncoding.Constant)
        {
            given.Length = 1;
            return Constant(InForm(given, work, [], scratch, null), texts.Length);
        }
        if (texts.Encoding != BlockEncoding.Dictionary || texts.Entries->Length > texts.Length) return InForm(given, work, wanted, scratch, work.Room);
        given.Entries = scratch.RentPointer<ColumnBlock>(1);
        *given.Entries = InForm(*texts.Entries, work, [], scratch, work.Room);
        return BlockKernels.Flatten(given, StorageType.Views, scratch);
    }

    // (Most columns are in the form: they stay the strings they are.)
    private static ColumnBlock InForm(in ColumnBlock texts, NormalizeWork work, ReadOnlySpan<ulong> wanted, BlockScratch scratch, TextRoom? room)
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        NativeBufferWriter made = work.Made;
        made.ResetWrittenCount();
        int* starts = scratch.RentPointer<int>(flat.Length), lengths = scratch.RentPointer<int>(flat.Length); // -1: the string stays
        bool changes = false;
        for (int row = 0; row < flat.Length; row++)
        {
            starts[row] = -1;
            if (!IsValid(flat, row) || !NestedBlocks.Has(wanted, row)) continue;
            int start = made.WrittenCount;
            if (!work.Normalizer.TryNormalize(flat.Bytes(row), made)) continue;
            (starts[row], lengths[row]) = (start, made.WrittenCount - start);
            changes = true;
        }
        return changes ? Rewritten(flat, new MadeBefore(made.WrittenSpan, starts, lengths), scratch, room) : flat;
    }

    /// <summary>Whether each string of the rows <paramref name="wanted"/> is in the form.</summary>
    public static ColumnBlock AreNormalized(in ColumnBlock texts, ITextNormalizer normalizer, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(texts, StorageType.Views, scratch);
        ulong* holds = Bits(flat.Length, scratch); // set by OR
        for (int row = 0; row < flat.Length; row++)
        {
            if (IsValid(flat, row) && NestedBlocks.Has(wanted, row) && normalizer.IsNormalized(flat.Bytes(row))) holds[row >> 6] |= 1UL << (row & 63);
        }
        return ColumnBlock.Flat(StorageType.Bit, holds, flat.Valid, flat.Length);
    }
}
