using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// What a function of whole columns gives for the values of <paramref name="inputs"/>: it is called once for the rows of a block that are <paramref name="active"/>, with an array of them for each
/// input (strings and binaries as views), and gives an array of as many values. The arrays given to it are not to be read once it returns. Threads call it at the same time, each with rows of its
/// own, so a value may hang on those of its row alone. What it throws is the query's failure, as it is.
/// </summary>
/// <param name="target">The register of what it gives.</param>
/// <param name="inputs">Those it is given.</param>
/// <param name="types">Their types.</param>
/// <param name="given">The type of what it gives.</param>
/// <param name="name">Its name, for messages.</param>
/// <param name="function">The function.</param>
/// <param name="active">The rows it is called for: on the others its result is null.</param>
internal sealed class BatchCallStep(int target, int[] inputs, IArrowType[] types, IArrowType given, string name, Func<IReadOnlyList<IArrowArray>, IArrowArray> function, ActiveRows active) : Step
{
    private readonly Schema _schema = new([.. types.Select(static (t, i) => new Field($"{i}", ValueTypes.AsViews(t), true))], null);

    public override IEnumerable<int> Reads => [.. inputs, .. active.Registers];

    public override int Writes => target;

    public override bool TakesSelection => true;

    public override bool MayFail => true;

    public override void Run(Worker worker)
    {
        Calls calls = worker.State(this, static (step, _) => new Calls(((BatchCallStep)step)._schema));
        Span<ulong> rows = active.Load(worker);
        int count = Masks.Count(rows);
        calls.LetGo();
        worker.Registers[target] = count == 0 || Call(worker, calls, rows, count) is not { } values ? ColumnBlock.Nulls(worker.Length) : calls.Hold(values, worker.Length, worker.Scratch);
    }

    // The values of all rows of the block, null where the function is not called; null where it failed on items of lists, whose failures are told and not thrown.
    private IArrowArray? Call(Worker worker, Calls calls, Span<ulong> rows, int count)
    {
        if (count == worker.Length) calls.Inputs.Append(worker.Gather(inputs), count, worker.Scratch);
        else calls.Inputs.Append(worker.Gather(inputs), worker.Length, rows, count, worker.Scratch);
        IArrowArray values;
        using (RecordBatch batch = calls.Inputs.Take())
        {
            try
            {
                values = function([.. batch.Arrays]);
            }
            catch (Exception e) when (worker.IsApart)
            {
                worker.Fail(rows, _ => e);
                return null;
            }
        }
        if (values.Length != count || !ValueTypes.Same(ValueTypes.AsViews(values.Data.DataType), ValueTypes.AsViews(given)))
        {
            string wrong = $"The function {name} gave {values.Length} values of type {values.Data.DataType.Name} for {count} rows, not one of type {given.Name} for each.";
            values.Dispose();
            throw new InvalidOperationException(wrong);
        }
        if (count == worker.Length) return values;
        using (values)
        {
            Span<int> places = worker.Scratch.Rent<int>(worker.Length);
            places.Fill(ArrowTake.NullRow);
            int place = 0;
            for (int row = Masks.NextSet(rows, 0, worker.Length); row < worker.Length; row = Masks.NextSet(rows, row + 1, worker.Length)) places[row] = place++;
            return ArrowTake.Take(values, places);
        }
    }

    // What a thread has of it: its result lives until the next block.
    private sealed class Calls(Schema schema) : IDisposable
    {
        private readonly ArrowBlocks _blocks = new();
        private IArrowArray? _held;

        public BlockAppender Inputs { get; } = new(schema);

        public ColumnBlock Hold(IArrowArray values, int length, BlockScratch scratch)
        {
            _held = values;
            _blocks.Open([values], views: true);
            return _blocks.Block(0, 0, length, scratch);
        }

        public void LetGo()
        {
            _blocks.Close();
            _held?.Dispose();
            _held = null;
        }

        public void Dispose()
        {
            LetGo();
            _blocks.Dispose();
            Inputs.Dispose();
        }
    }
}
