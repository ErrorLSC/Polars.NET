using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;

namespace Kaminari.Sazanami.Arrow.Builders;

/// <summary>
/// Batches gathered to be kept: small ones are put together, and those that keep far more memory alive than their rows take (a few rows cut from large buffers, a few
/// long texts that point into a file's pages) are copied, so that what is kept is about what the rows need. Others are kept as they are, nothing copied.
/// Batches of a type <see cref="ArrowBatchAppender"/> does not take are always kept as they are.
/// </summary>
internal sealed class BatchCollector : IDisposable
{
    /// <summary>The rows small batches are put together to, and from half of which on one is none.</summary>
    public const int BatchRows = 65536;

    /// <summary>How many times the bytes of its rows a group of batches may keep alive.</summary>
    private const int Waste = 2;

    /// <summary>The bytes kept alive for nothing that are no matter.</summary>
    private const long Slack = 1 << 20;

    /// <summary>The bytes a group keeps alive when it is looked at, while others are still to come: buffers are often shared by batches that follow each other, so none is judged alone.</summary>
    private const long GroupBytes = 64L << 20;

    private readonly List<RecordBatch> _kept = [];
    private readonly List<RecordBatch> _group = []; // the last ones, not yet looked at
    private ArrowSizes.RetainedBuffers _retained = new(); // by the group
    private long _bytes; // of the group's rows
    private ArrowBatchAppender? _small; // small ones, after those of the group
    private Schema? _smallSchema;

    /// <summary>Takes a batch over, also where this fails.</summary>
    public void Add(RecordBatch batch)
    {
        if (batch.Length == 0)
        {
            batch.Dispose();
            return;
        }
        if (batch.Length < BatchRows / 2 && TryAppend(batch)) return;
        try
        {
            TakeSmall();
        }
        catch
        {
            batch.Dispose();
            throw;
        }
        _group.Add(batch);
        _retained.Add(batch);
        _bytes += ArrowSizes.AboutBytes(batch);
        if (_retained.Bytes >= GroupBytes) CloseGroup();
    }

    /// <summary>The batches, the caller's from here on. Nothing is added afterwards.</summary>
    public RecordBatch[] Take()
    {
        TakeSmall();
        CloseGroup();
        RecordBatch[] all = [.. _kept];
        _kept.Clear();
        return all;
    }

    // Copies a small batch behind those before it, and disposes it; false where it is to be kept as it is.
    private bool TryAppend(RecordBatch batch)
    {
        // (By the types the columns have: whatever the schema says, strings may lie as views, with offsets or as a dictionary.)
        Schema schema = new([.. batch.Schema.FieldsList.Select((f, c) => ArrowFields.Retyped(f, batch.Column(c).Data.DataType))], batch.Schema.Metadata);
        if (schema.FieldsList.Count == 0 || !ArrowBatchAppender.Supports(schema)) return false;
        try
        {
            if (_small is null || !_smallSchema!.FieldsList.Zip(schema.FieldsList).All(static p => ArrowTypes.SameType(p.First.DataType, p.Second.DataType)) || !_small.TryAppend(batch, 0, batch.Length))
            {
                TakeSmall();
                _small?.Dispose();
                (_small, _smallSchema) = (new(schema), schema);
                if (!_small.TryAppend(batch, 0, batch.Length)) return false;
            }
            if (_small.Rows >= BatchRows) TakeSmall();
        }
        catch
        {
            batch.Dispose();
            throw;
        }
        batch.Dispose();
        return true;
    }

    private void TakeSmall()
    {
        if (_small is not { Rows: > 0 }) return;
        // (What the group holds comes before it.)
        CloseGroup();
        _kept.Add(_small.Take());
    }

    private void CloseGroup()
    {
        bool wasteful = _retained.Bytes > Waste * _bytes + Slack;
        for (int i = 0; i < _group.Count; i++)
        {
            RecordBatch batch = _group[i];
            if (wasteful && ArrowSizes.RetainedBytes(batch) > Waste * ArrowSizes.AboutBytes(batch)) batch = Copied(batch);
            _kept.Add(batch);
            _group[i] = batch;
        }
        _group.Clear();
        (_retained, _bytes) = (new(), 0);
    }

    // The rows in memory of their own, the batch disposed; the batch where they cannot be copied.
    private static RecordBatch Copied(RecordBatch batch)
    {
        Schema schema = new([.. batch.Schema.FieldsList.Select((f, c) => ArrowFields.Retyped(f, batch.Column(c).Data.DataType))], batch.Schema.Metadata);
        if (!ArrowBatchAppender.Supports(schema)) return batch;
        using ArrowBatchAppender copy = new(schema);
        if (!copy.TryAppend(batch, 0, batch.Length)) return batch;
        RecordBatch own = copy.Take();
        batch.Dispose();
        return own;
    }

    public void Dispose()
    {
        // (A group given up half way has its first ones among those kept.)
        foreach (RecordBatch batch in _kept.Concat(_group).Distinct()) batch.Dispose();
        _kept.Clear();
        _group.Clear();
        _small?.Dispose();
    }
}
