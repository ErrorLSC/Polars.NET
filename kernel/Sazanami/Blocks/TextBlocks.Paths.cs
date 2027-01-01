using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Blocks;

// Paths of files and URLs.
internal static unsafe partial class TextBlocks
{
    /// <summary><paramref name="part"/> of each path, whose names one of two bytes separates. Views of the same buffers.</summary>
    public static ColumnBlock PathPartsOf(in ColumnBlock paths, PathPart part, byte separator, byte other, BlockScratch scratch, MapMemo? memo = null) => Parts(paths, new PartOfPath(part, separator, other), scratch, memo);

    private readonly struct PartOfPath(PathPart part, byte separator, byte other) : IPart
    {
        public (int From, int Length) Of(ReadOnlySpan<byte> text, int row) => PathText.PartOf(text, part, separator, other);
    }

    /// <summary>The names of each path as a list, before them the separator where it starts with one; of the empty text none.</summary>
    public static ColumnBlock PathNames(in ColumnBlock paths, byte separator, byte other, ReadOnlySpan<ulong> wanted, BlockScratch scratch)
    {
        ColumnBlock flat = BlockKernels.Flatten(paths, StorageType.Views, scratch);
        PartLists lists = new(flat, scratch);
        for (int row = 0; row < flat.Length; row++)
        {
            lists.Begin(row);
            if (!IsValid(flat, row) || !NestedBlocks.Has(wanted, row)) continue;
            ReadOnlySpan<byte> path = flat.Bytes(row);
            for (int at = 0; PathText.NextName(path, separator, other, ref at, out int from, out int length);) lists.Add(from, length);
        }
        return lists.End();
    }

    /// <summary>The paths of each row joined (<see cref="PathText.Join"/>); null where one is, and where they do not go together.</summary>
    public static ColumnBlock PathsJoined(ReadOnlySpan<ColumnBlock> paths, BlockScratch scratch, TextRoom? room = null)
    {
        ColumnBlock* flat = scratch.RentPointer<ColumnBlock>(paths.Length);
        for (int i = 0; i < paths.Length; i++)
        {
            flat[i] = Flattened(paths[i], paths[0].Length, scratch);
            if (i > 0) flat[0].Valid = BlockKernels.ValidInBoth(flat[0], flat[i], scratch);
        }
        return RewrittenByRow(flat[0], new JoinedPaths(flat, paths.Length), flat[0].Valid, scratch, room);
    }

    private readonly struct JoinedPaths(ColumnBlock* paths, int count) : IRewrite
    {
        public static bool MayLack => true;

        public int Most(ReadOnlySpan<byte> text, int row)
        {
            int most = 1;
            for (int i = 0; i < count; i++) most = checked(most + PathText.MostJoined(paths[i].Bytes(row)));
            return most;
        }

        public int Write(ReadOnlySpan<byte> text, Span<byte> to, int row)
        {
            PathText.Joined joined = default;
            for (int i = 0; i < count; i++)
            {
                if (!PathText.Join(ref joined, paths[i].Bytes(row), to)) return -1;
            }
            return PathText.End(joined, to);
        }
    }
}
