using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// What one thread needs to run a <see cref="Pipeline"/>: the registers of the block at hand, its
/// rows kept so far, and the memory the steps compute into (taken back at each block).
/// </summary>
internal sealed unsafe class Worker : IDisposable
{
    private readonly Pipeline _pipeline;
    private readonly EngineOptions _options;
    private readonly BlockScratch _literalValues = new();
    private readonly ColumnBlock[] _literals;
    private readonly FilterProgram.State?[] _predicates;
    private readonly bool _selects; // some rows are left out
    private IRowBlocks? _from; // the rows last read, up to _read: _kept of them were kept
    private int _read;
    private long _kept;
    private ulong* _selection; // the rows kept, or null: every row

    public Worker(Pipeline pipeline, EngineOptions options)
    {
        (_pipeline, _options) = (pipeline, options);
        Registers = new ColumnBlock[pipeline.Registers];
        Limits = [.. pipeline.Limits];
        _predicates = new FilterProgram.State?[pipeline.Predicates];
        _selects = pipeline.Steps.Any(static s => s is SelectingStep);
        _literals = [.. pipeline.Literals.Select(Load)];
        Finished = pipeline.Source is null && !pipeline.Follows || Limits.Any(static l => l.Take == 0);
    }

    /// <summary>The columns of the block at hand, by register.</summary>
    public ColumnBlock[] Registers { get; }

    public BlockScratch Scratch { get; } = new();

    /// <summary>The rows of the registers (kept or not).</summary>
    public int Length { get; private set; }

    /// <summary>How many of them are kept.</summary>
    public int Kept { get; private set; }

    /// <summary>What each limit has left.</summary>
    public (long Skip, long Take)[] Limits { get; }

    /// <summary>Whether no more rows are needed.</summary>
    public bool Finished { get; set; }

    /// <summary>Runs the <paramref name="length"/> rows from <paramref name="start"/> on, a block of them, into <paramref name="result"/>.</summary>
    /// <param name="rows">A batch's rows or a stage's, which others may read at the same time.</param>
    /// <param name="start">The first row.</param>
    /// <param name="length">The rows, at most <see cref="EngineOptions.BlockRows"/>.</param>
    /// <param name="result">Takes the rows kept.</param>
    public void Run(IRowBlocks rows, int start, int length, IBlockSink result)
    {
        Length = Kept = length;
        _selection = null;
        Scratch.Reset();
        // A batch holds the columns asked for, a stage's rows all it computed.
        foreach (var (c, column) in _pipeline.Columns.Index()) Registers[column.Register] = rows.Block(_pipeline.Follows ? column.Ordinal : c, start, length, Scratch);
        foreach (Step step in _pipeline.Steps)
        {
            step.Run(this);
            if (Kept == 0) return;
        }
        bool share = SharesWith(rows, start, length);
        if (_selection != null && result is ISelectingBlockSink selecting)
        {
            selecting.Append(Gather(_pipeline.Output), Length, new(_selection, Masks.Words(Length)), Kept, Scratch, share);
            return;
        }
        if (_selection != null) Compact(_pipeline.Output);
        result.Append(Gather(_pipeline.Output), Length, Scratch, share);
    }

    // Whether strings may keep the batch they lie in alive. Who shares holds all of it, so enough of its rows must be kept,
    // by the same measure as the file readers': the first ones are copied until that many have come. Of a batch longer
    // than a morsel a thread sees only that much, and needs no more.
    private bool SharesWith(IRowBlocks rows, int start, int length)
    {
        if (!_selects) return true;
        if (rows != _from || start < _read) _kept = 0;
        (_from, _read) = (rows, start + length);
        _kept += Kept;
        return _kept >= Math.Min(rows.Rows, _options.MorselRows) * ArrowFilter.ShareViewDataFrom;
    }

    /// <summary>The blocks of <paramref name="registers"/> side by side, as a program takes its columns.</summary>
    public ReadOnlySpan<ColumnBlock> Gather(int[] registers)
    {
        Span<ColumnBlock> blocks = Scratch.Rent<ColumnBlock>(registers.Length);
        for (int i = 0; i < blocks.Length; i++) blocks[i] = Registers[registers[i]];
        return blocks;
    }

    /// <summary>The rows kept so far as a mask.</summary>
    public void LoadKept(Span<ulong> mask)
    {
        if (_selection == null) Masks.Fill(mask, Length, true);
        else new ReadOnlySpan<ulong>(_selection, mask.Length).CopyTo(mask);
    }

    /// <summary>
    /// Keeps, of the rows kept so far, those of <paramref name="mask"/> (which it may change) for the steps after
    /// <paramref name="by"/>: compacted at once when they are few enough for what is done with them next
    /// (<see cref="EngineOptions.CompactBelow"/>, <see cref="SelectingStep.CompactBeforeFilter"/>). Else the block goes on
    /// whole, with the rows kept as a selection.
    /// </summary>
    public void Keep(Span<ulong> mask, SelectingStep by)
    {
        if (_selection != null) Masks.And(mask, new ReadOnlySpan<ulong>(_selection, mask.Length));
        Kept = Masks.Count(mask);
        if (Kept == Length || Kept == 0) return;
        fixed (ulong* rows = mask) _selection = rows; // scratch: native memory, whose address holds
        double most = by.Next switch
        {
            NextUse.Values => by.CompactsAnyway ? 1 : _options.CompactBelow,
            NextUse.Filter => _options.CompactBeforeFilter ?? by.CompactBeforeFilter(Registers),
            _ => 0,
        };
        if (Kept <= most * Length) Compact(by.Live);
    }

    // The registers without the rows not kept (one named twice is compacted once: it then has fewer rows).
    private void Compact(int[] registers)
    {
        var keep = new ReadOnlySpan<ulong>(_selection, Masks.Words(Length));
        foreach (int r in registers)
        {
            ref ColumnBlock register = ref Registers[r];
            if (register.Length == Length) register = BlockKernels.Compact(register, keep, Kept, Scratch);
        }
        Length = Kept;
        _selection = null;
    }

    /// <summary>What predicate <paramref name="number"/> keeps between blocks.</summary>
    public FilterProgram.State PredicateState(int number) => _predicates[number] ??= new FilterProgram.State();

    /// <summary>Literal <paramref name="number"/> on every row of the block.</summary>
    public ColumnBlock Literal(int number)
    {
        ColumnBlock block = _literals[number];
        block.Length = Length;
        return block;
    }

    // A literal's value in native memory that lives as long as the worker.
    private ColumnBlock Load(Literal literal)
    {
        if (literal.Bytes is not { } bytes) return ColumnBlock.Nulls(0);
        byte* value = _literalValues.RentPointer<byte>(Math.Max(16, bytes.Length));
        bytes.CopyTo(new Span<byte>(value, bytes.Length));
        ColumnBlock block = ColumnBlock.Flat(literal.Storage, value, null, 0);
        block.Encoding = BlockEncoding.Constant;
        if (literal.Storage != StorageType.Views) return block;
        Int128* view = _literalValues.RentPointer<Int128>(1);
        *view = Sazanami.Arrow.Builders.NativeBinaryViewBuilder.View(bytes, 0, 0);
        block.Values = view;
        block.Buffers = _literalValues.RentPointer<BytesBuffer>(1);
        *block.Buffers = new(value, bytes.Length);
        block.BufferCount = 1;
        return block;
    }

    public void Dispose()
    {
        Scratch.Dispose();
        _literalValues.Dispose();
        foreach (FilterProgram.State? state in _predicates) state?.Dispose();
    }
}
