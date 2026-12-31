using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// The state that the items of each list lead to, one after another: a program (<paramref name="body"/>, whose first columns are the item, the state so far and the item's number, and the others values of the row
/// its list is of) gives the next one. The lists of a block go side by side: the program runs over the first item of each, then over the second of those that have one, and so on,
/// each time a block of as many states as there are lists left. Within a list nothing is done at once, as each state is made of the one before it. A list that is null gives null, one without items the first state.
/// </summary>
/// <param name="target">The register of the last states.</param>
/// <param name="lists">The register of the lists.</param>
/// <param name="first">The register of the first states; -1: each list's first item is, and one without items gives null.</param>
/// <param name="rows">The registers of what the program reads of the row: its columns from 3 on.</param>
/// <param name="body">The program.</param>
/// <param name="item">How the items are stored.</param>
/// <param name="state">How the states are stored.</param>
/// <param name="active">The rows of the branch it is computed for, where the program may fail.</param>
internal sealed unsafe class FoldStep(int target, int lists, int first, int[] rows, Pipeline body, StorageType item, StorageType state, ActiveRows active) : Step
{
    public override IEnumerable<int> Reads => [lists, .. first < 0 ? (int[])[] : [first], .. rows, .. active.Tests.Select(static t => t.Test)];

    public override int Writes => target;

    public override bool TakesSelection => true;

    public override bool MayFail { get; } = body.Steps.Any(static s => s.MayFail);

    // Whether the program reads the item's number.
    private readonly bool _numbers = body.Columns.Any(static c => c.Ordinal == Number);

    private const int Item = 0, State = 1, Number = 2, OfRow = 3;

    private sealed class Memory(Worker program) : IDisposable
    {
        public Worker Program => program;

        /// <summary>The states at hand, and those before them, which the program read as it made these.</summary>
        public BlockScratch States { get; private set; } = new();

        public BlockScratch Before { get; private set; } = new();

        public BlockScratch Items { get; } = new();

        public BlockScratch Rows { get; } = new();

        public void Next()
        {
            (States, Before) = (Before, States);
            States.Reset();
        }

        public void Dispose()
        {
            program.Dispose();
            States.Dispose();
            Before.Dispose();
            Items.Dispose();
            Rows.Dispose();
        }
    }

    public override void Run(Worker worker)
    {
        ColumnBlock all = worker.Registers[lists];
        int length = worker.Length;
        BlockScratch scratch = worker.Scratch;
        if (all.Storage == StorageType.Null || length == 0)
        {
            worker.Registers[target] = ColumnBlock.Nulls(length);
            return;
        }
        Memory memory = worker.State(this, static (step, worker) => new Memory(worker.Nested(((FoldStep)step).Body)));
        // The rows, those of the longest lists first: those that have a k-th item are the first ones, for every k. A row that is not asked for, or whose list is null, is none.
        ReadOnlySpan<ulong> wanted = active.Tests.Length == 0 ? worker.Wanted : active.Load(worker);
        int* offsets = (int*)all.Values, order = scratch.RentPointer<int>(length), from = scratch.RentPointer<int>(length), places = scratch.RentPointer<int>(length);
        Span<long> keys = scratch.Rent<long>(length);
        int left = 0;
        for (int row = 0; row < length; row++)
        {
            (from[row], places[row]) = (0, 0);
            if ((wanted.IsEmpty || (wanted[row >> 6] >> (row & 63) & 1) != 0) && NestedBlocks.IsValid(all, row)) keys[left++] = (long)(int.MaxValue - (offsets[row + 1] - offsets[row])) << 32 | (uint)row;
        }
        keys[..left].Sort();
        int lengths = 0;
        for (int i = 0; i < left; i++)
        {
            order[i] = (int)keys[i];
            if (i == 0 || keys[i] >> 32 != keys[i - 1] >> 32) lengths++;
        }
        // The last states: a part of them for the lists of each length, the shortest first. (0: a null, for the rows that are none.)
        Span<ColumnBlock> parts = scratch.Rent<ColumnBlock>(lengths + 1);
        parts[0] = ColumnBlock.Nulls(1);
        int ended = 1;
        ColumnBlock items = all.Items, states;
        int begin = first < 0 ? 1 : 0;
        if (first < 0)
        {
            int* firsts = scratch.RentPointer<int>(left);
            for (int i = 0; i < left; i++) firsts[i] = offsets[order[i] + 1] > offsets[order[i]] ? offsets[order[i]] - offsets[0] : -1;
            states = BlockKernels.Flatten(BlockKernels.Take(items, firsts, left, nullRows: true, scratch), state, scratch);
        }
        else states = BlockKernels.Take(BlockKernels.Flatten(worker.Registers[first], state, scratch), order, left, nullRows: false, scratch);
        Dictionary<int, Exception>? errors = null;
        Span<ColumnBlock> columns = scratch.Rent<ColumnBlock>(OfRow + rows.Length);
        for (int k = begin, taken = -1; ; k++)
        {
            int go = left;
            while (go > 0 && offsets[order[go - 1] + 1] - offsets[order[go - 1]] <= k) go--;
            if (go < left)
            {
                for (int i = go; i < left; i++) (from[order[i]], places[order[i]]) = (ended, i - go);
                parts[ended++] = BlockKernels.Hold(states, go, left - go, scratch);
            }
            if (go == 0) break;
            if (go != taken)
            {
                memory.Rows.Reset();
                for (int r = 0; r < rows.Length; r++) columns[OfRow + r] = BlockKernels.Take(worker.Registers[rows[r]], order, go, nullRows: false, memory.Rows);
                taken = go;
            }
            memory.Items.Reset();
            int* at = memory.Items.RentPointer<int>(go);
            for (int i = 0; i < go; i++) at[i] = offsets[order[i]] - offsets[0] + k;
            columns[Item] = BlockKernels.Flatten(BlockKernels.Take(items, at, go, nullRows: false, memory.Items), item, memory.Items);
            columns[State] = go == left ? states : BlockKernels.Hold(states, 0, go, memory.Items);
            columns[Number] = ColumnBlock.Nulls(go);
            if (_numbers)
            {
                long* numbers = memory.Items.RentPointer<long>(go);
                new Span<long>(numbers, go).Fill(k + 1L);
                columns[Number] = ColumnBlock.Flat(StorageType.Int64, numbers, null, go);
            }
            ColumnBlock next = memory.Program.EvaluateRows(columns, go);
            if (memory.Program.HasFailures)
            {
                // (What comes behind an item that failed is computed of nothing, and does not count.)
                ReadOnlySpan<ulong> failed = memory.Program.Failed();
                for (int i = Masks.NextSet(failed, 0, go); i < go; i = Masks.NextSet(failed, i + 1, go)) (errors ??= []).TryAdd(order[i], memory.Program.ErrorOf(i));
            }
            memory.Next();
            states = BlockKernels.Hold(BlockKernels.Flatten(next, state, memory.Program.Scratch), 0, go, memory.States);
            left = go;
        }
        if (errors is not null)
        {
            Span<ulong> failed = scratch.RentMask(length);
            failed.Clear(); // set by OR
            foreach (int row in errors.Keys) failed[row >> 6] |= 1UL << (row & 63);
            worker.Fail(failed, row => errors[row]);
        }
        worker.Registers[target] = NestedBlocks.Gather(parts[..ended], from, places, length, scratch);
    }

    private Pipeline Body => body;
}
