using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Inazuma.Execution;

/// <summary>What becomes of lists with what a program gives for each item of theirs.</summary>
internal enum ItemResult
{
    /// <summary>A list of what it gives (<c>l.Select(f)</c>).</summary>
    Each,

    /// <summary>A list of the items it is true for (<c>l.Where(p)</c>).</summary>
    Where,

    /// <summary>Whether it is true for one (<c>l.Any(p)</c>).</summary>
    Any,

    /// <summary>Whether it is true for all (<c>l.All(p)</c>).</summary>
    All,
}

/// <summary>
/// Runs a program over the items of lists, all those of a block's rows one behind another: steps over registers of their own (<paramref name="body"/>, whose
/// column 0 is the item, and the others values of the row its list is of), run by a <see cref="Worker"/> of their own on as many items at a time as a block has rows, so that what they compute stays in
/// the cache however long the lists are. The items of rows left out, of null lists and of rows that are not among <paramref name="active"/> are not computed. An
/// item the program fails on fails the row it is of, where the list is read as far as that item: whoever asks for any or all stops at the first item that
/// settles it (SEMANTICS.md, "Functions of a list's items").
/// </summary>
/// <param name="target">The register of the result.</param>
/// <param name="lists">The register of the lists.</param>
/// <param name="rows">The registers of what the program reads of the row: its columns from 1 on.</param>
/// <param name="body">The program: its steps, its columns (without 0: it reads no item) and its one output.</param>
/// <param name="storage">How the program's results are stored.</param>
/// <param name="result">What becomes of them.</param>
/// <param name="active">The rows of the branch it is computed for, where the program may fail.</param>
internal sealed unsafe class ItemsStep(int target, int lists, int[] rows, Pipeline body, StorageType storage, ItemResult result, ActiveRows active) : Step
{
    public override IEnumerable<int> Reads => [lists, .. rows, .. active.Tests.Select(static t => t.Test)];

    public override int Writes => target;

    public override bool TakesSelection => true;

    public override bool MayFail { get; } = body.Steps.Any(static s => s.MayFail);

    // The columns of the program whose lists are not copied for every item.
    private readonly bool[] _referred = [.. body.Columns.Select(c => body.TakesReferred(c.Register))];

    /// <summary>What the program reads of the row, where it does so by the rows alone (the lists themselves are read as they lie).</summary>
    public override bool TakesReferred(int register) => register != lists && body.Columns.Index().All(c => c.Item.Ordinal == 0 || rows[c.Item.Ordinal - 1] != register || _referred[c.Index]);

    /// <summary>The program.</summary>
    public Pipeline Body => body;

    /// <summary>The register of the lists.</summary>
    public int Lists => lists;

    /// <summary>Whether nothing is taken of the items but what the program reads, and what is read of the result where that is of them (<see cref="KeepsItems"/>): they are no value of the row's.</summary>
    public bool OnlyReadsItems => !rows.Contains(lists);

    /// <summary>Whether the result's lists are of the items themselves.</summary>
    public bool KeepsItems => result == ItemResult.Where;

    /// <summary>The step with another program: over items that have fewer fields.</summary>
    public ItemsStep With(Pipeline other) => new(target, lists, rows, other, storage, result, active);

    public override void Run(Worker worker)
    {
        ColumnBlock all = worker.Registers[lists];
        if (all.Storage == StorageType.Null)
        {
            worker.Registers[target] = ColumnBlock.Nulls(worker.Length);
            return;
        }
        BlockScratch scratch = worker.Scratch;
        ColumnBlock own = ListBlocks.Own(all, active.Tests.Length == 0 ? worker.Wanted : active.Load(worker), scratch), items = own.Items;
        Worker program = worker.State(this, static (step, worker) => worker.Nested(((ItemsStep)step).Body));
        int count = items.Length;
        // Strings the program makes lie in its memory, and so do lists: those of all items are made at once. (So are they where the items are
        // lists: no part of a block of them begins where one of its rows does.)
        bool inParts = BlockKernels.HasParts(items) && (result != ItemResult.Each || storage == StorageType.Bit || storage != StorageType.Views && StorageTypes.Size(storage) > 0);
        int most = inParts ? worker.BlockRows : count;
        Span<ColumnBlock> values = scratch.Rent<ColumnBlock>(rows.Length);
        for (int r = 0; r < rows.Length; r++) values[r] = worker.Registers[rows[r]];
        int* owners = rows.Length == 0 ? null : scratch.RentPointer<int>(most);
        int owner = 0;
        Failures? failures = null;
        if (result == ItemResult.Each)
        {
            Gathered gathered = new(storage, count, scratch, copied: count > most);
            for (int start = 0; start < count; start += most)
            {
                int length = Math.Min(most, count - start);
                gathered.Add(program.Evaluate(count > most ? BlockKernels.Part(items, start, length, scratch) : items, values, _referred, Owners(own, start, length, owners, ref owner)), start);
                if (program.HasFailures) (failures ??= new(worker, own)).Take(program, start, default);
            }
            failures?.Tell();
            worker.Registers[target] = ListBlocks.With(own, gathered.Block, scratch);
            return;
        }
        Span<ulong> isTrue = scratch.RentMask(count);
        bool isAll = result == ItemResult.All;
        for (int start = 0; start < count; start += most)
        {
            int length = Math.Min(most, count - start);
            BlockKernels.LoadTrue(program.Evaluate(count > most ? BlockKernels.Part(items, start, length, scratch) : items, values, _referred, Owners(own, start, length, owners, ref owner)), isTrue.Slice(start >> 6, Masks.Words(length)), scratch);
            // (The answers up to here, which are all that settle a row before an item of this part.)
            if (program.HasFailures) (failures ??= new(worker, own)).Take(program, start, result == ItemResult.Where ? default : ListBlocks.Deciding(isTrue[..Masks.Words(start + length)], start + length, isAll, scratch));
        }
        failures?.Tell();
        worker.Registers[target] = result == ItemResult.Where ? ListBlocks.Filter(own, isTrue, scratch) : ListBlocks.Quantified(own, isTrue, isAll, scratch);
    }

    /// <summary>Puts into <paramref name="owners"/> (null: nobody asks) the row of each of <paramref name="length"/> items from <paramref name="start"/> on, the first of a row not before <paramref name="row"/>, which goes to the last's.</summary>
    private static int* Owners(in ColumnBlock lists, int start, int length, int* owners, ref int row)
    {
        if (owners == null) return null;
        int* offsets = (int*)lists.Values;
        for (int item = start, end = start + length; item < end;)
        {
            int behind = Math.Min(offsets[row + 1] - offsets[0], end);
            if (behind > item)
            {
                new Span<int>(owners + (item - start), behind - item).Fill(row);
                item = behind;
            }
            if (item < end) row++;
        }
        return owners;
    }

    /// <summary>What a program gives for the items, part after part, as one block.</summary>
    private ref struct Gathered(StorageType storage, int count, BlockScratch scratch, bool copied)
    {
        private readonly byte* _values = copied ? (byte*)scratch.RentPointer<Int128>((int)((BytesOf(storage, count) + 15) / 16)) : null;
        private readonly ulong* _valid = copied ? scratch.RentPointer<ulong>(Masks.Words(count)) : null; // every word written, a part at a time
        private bool _nulls;

        public ColumnBlock Block { get; private set; } = ColumnBlock.Nulls(count);

        public void Add(in ColumnBlock part, int start)
        {
            ColumnBlock flat = BlockKernels.Flatten(part, storage, scratch);
            if (!copied)
            {
                Block = flat;
                return;
            }
            long bytes = BytesOf(storage, flat.Length);
            Buffer.MemoryCopy(flat.Values, _values + BytesOf(storage, start), bytes, bytes); // (a part starts at a multiple of 64)
            Span<ulong> valid = new(_valid + (start >> 6), Masks.Words(flat.Length));
            if (flat.LoadValid(valid)) Masks.Fill(valid, flat.Length, true);
            else _nulls = true;
            Block = ColumnBlock.Flat(storage, _values, _nulls ? _valid : null, start + flat.Length);
        }

        private static long BytesOf(StorageType storage, int values) => storage == StorageType.Bit ? (long)Masks.Words(values) * sizeof(ulong) : (long)values * StorageTypes.Size(storage);
    }

    /// <summary>The rows of which an item failed that is reached, and what each failed with: the first such item.</summary>
    private sealed class Failures(Worker worker, ColumnBlock lists)
    {
        private readonly Dictionary<int, Exception> _errors = [];

        /// <summary>Those of the part of the items from <paramref name="from"/> on that <paramref name="program"/> went through last. An item is reached where none before it in its list is <paramref name="deciding"/> (empty: every one is).</summary>
        public void Take(Worker program, int from, ReadOnlySpan<ulong> deciding)
        {
            ReadOnlySpan<ulong> failed = program.Failed();
            int* offsets = (int*)lists.Values;
            for (int i = 0, first = offsets[0]; i < lists.Length; i++)
            {
                int start = offsets[i] - first, end = Math.Min(offsets[i + 1] - first, from + program.Length);
                if (end <= from || end <= start || _errors.ContainsKey(i)) continue;
                int item = from + Masks.NextSet(failed, Math.Max(0, start - from), end - from);
                // (What the program gives for an item it failed on is nothing: such an item settles no answer before it fails.)
                if (item < end && (deciding.IsEmpty || Masks.NextSet(deciding, start, item) == item)) _errors.Add(i, program.ErrorOf(item - from));
            }
        }

        /// <summary>Fails those rows, if any.</summary>
        public void Tell()
        {
            if (_errors.Count == 0) return;
            Span<ulong> rows = worker.Scratch.RentMask(lists.Length);
            rows.Clear(); // set by OR
            foreach (int row in _errors.Keys) rows[row >> 6] |= 1UL << (row & 63);
            worker.Fail(rows, row => _errors[row]);
        }
    }
}
