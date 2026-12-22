using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Interop;

namespace Kaminari.Seseragi.Files.IO.Writing;

/// <summary>
/// The cells of a batch's columns (one <typeparamref name="TCell"/> per column, made by the writer's format), its buffers
/// pinned until its last piece is encoded (an owned batch then disposed).
/// </summary>
internal sealed class BatchCells<TCell>
{
    private readonly Pins _pins;
    private readonly RecordBatch? _owned;
    private int _pending;

    public BatchCells(RecordBatch batch, Schema schema, bool owned, Func<ArrayData, Field, Pins, TCell> cell)
    {
        IReadOnlyList<Field> fields = schema.FieldsList;
        int buffers = 0;
        for (int i = 0; i < fields.Count; i++) buffers += Pins.Count(batch.Column(i).Data);
        _pins = new Pins(buffers);
        try
        {
            var cells = new TCell[fields.Count];
            for (int i = 0; i < cells.Length; i++) cells[i] = cell(batch.Column(i).Data, fields[i], _pins);
            Cells = cells;
        }
        catch
        {
            _pins.Dispose();
            throw;
        }
        _owned = owned ? batch : null;
    }

    public TCell[] Cells { get; }

    /// <summary>The pieces that will each <see cref="Release"/> the batch.</summary>
    public void Expect(int pieces) => _pending = pieces;

    public void Release()
    {
        if (Interlocked.Decrement(ref _pending) != 0) return;
        _pins.Dispose();
        _owned?.Dispose();
    }

    /// <summary>Unpins the batch's buffers (cells of a caller's batch appended as rows, not encoded by pieces).</summary>
    public void Dispose() => _pins.Dispose();
}
