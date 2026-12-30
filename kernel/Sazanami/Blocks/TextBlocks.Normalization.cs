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

        public MapMemo Memo { get; } = new();

        public NativeBufferWriter Made { get; } = new();

        public void Dispose()
        {
            normalizer.Dispose();
            Memo.Dispose();
            Made.Dispose();
        }
    }

    /// <summary>Each string of the rows <paramref name="wanted"/> in the form.</summary>
    public static ColumnBlock Normalized(in ColumnBlock texts, NormalizeWork work, ReadOnlySpan<ulong> wanted, BlockScratch scratch) =>
        MapKernel.Run(texts, StorageType.Views, new EachNormalized(work), scratch, out _, work.Memo, wanted);

    // (Most columns are in the form: they stay the strings they are.)
    private readonly struct EachNormalized(NormalizeWork work) : IBlockMap
    {
        public ColumnBlock Of(in ColumnBlock flat, ulong* rows, BlockScratch scratch, TextRoom? room, ref ulong* failed)
        {
            NativeBufferWriter made = work.Made;
            made.ResetWrittenCount();
            int* starts = scratch.RentPointer<int>(flat.Length), lengths = scratch.RentPointer<int>(flat.Length); // -1: the string stays
            bool changes = false;
            for (int row = 0; row < flat.Length; row++)
            {
                starts[row] = -1;
                if (!IsSet(rows, row)) continue;
                int start = made.WrittenCount;
                if (!work.Normalizer.TryNormalize(flat.Bytes(row), made)) continue;
                (starts[row], lengths[row]) = (start, made.WrittenCount - start);
                changes = true;
            }
            return changes ? RewrittenByRow(flat, new MadeBefore(made.WrittenSpan, starts, lengths), rows, scratch, room) : flat;
        }
    }

    /// <summary>Whether each string of the rows <paramref name="wanted"/> is in the form.</summary>
    public static ColumnBlock AreNormalized(in ColumnBlock texts, NormalizeWork work, ReadOnlySpan<ulong> wanted, BlockScratch scratch) => Tested(texts, new InForm(work.Normalizer), wanted, scratch, work.Memo);

    private readonly struct InForm(ITextNormalizer normalizer) : ITest
    {
        public bool Is(ReadOnlySpan<byte> text) => normalizer.IsNormalized(text);
    }
}
