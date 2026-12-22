using System.Numerics;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// Rows given as <see cref="ColumnBlock"/>s gathered into Arrow batches of a schema, which <see cref="Take"/> gives. A
/// block's memory may go once an append returns: its values are copied, but for the bytes of long strings and binaries,
/// which a batch shares with the one they came from unless told not to (it then holds that one's memory, all columns,
/// until it is disposed). Not thread-safe.
/// </summary>
internal sealed unsafe class BlockAppender : ISelectingBlockSink, IDisposable
{
    private readonly Schema _schema;
    private readonly NativeStructBuilder? _rows; // null without columns, which no struct type is made of
    private long _count;
    private readonly Column[] _columns;
    private ArrowBlocks? _read; // of the batches appended
    private BlockScratch? _scratch;

    /// <exception cref="ArgumentException">A column is of a type no block holds.</exception>
    public BlockAppender(Schema schema)
    {
        foreach (Field field in schema.FieldsList) _ = StorageTypes.Of(field.DataType);
        _schema = schema;
        if (schema.FieldsList.Count > 0) _rows = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        _columns = [.. _rows?.Children.Select(Column.For) ?? []];
    }

    public Schema Schema => _schema;

    /// <summary>The rows appended since the last <see cref="Take"/>.</summary>
    public long Rows => _count;

    /// <summary>Appends the <paramref name="length"/> rows of <paramref name="columns"/>: a block per column of the schema, stored as its type is (strings and binaries as views) or null.</summary>
    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true)
    {
        Check(columns, length);
        for (int c = 0; c < columns.Length; c++) _columns[c].Append(BlockKernels.Flatten(columns[c], _columns[c].Storage, scratch), share);
        End(length);
    }

    /// <summary>Appends of those rows the <paramref name="kept"/> that <paramref name="keep"/> has the bits of, copied once.</summary>
    public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share = true)
    {
        Check(columns, length);
        for (int c = 0; c < columns.Length; c++)
        {
            ref readonly ColumnBlock block = ref columns[c];
            if (block.Encoding == BlockEncoding.Flat && block.Storage == _columns[c].Storage && _columns[c].AppendKept(block, keep, kept, scratch, share)) continue;
            _columns[c].Append(BlockKernels.Flatten(BlockKernels.Compact(block, keep, kept, scratch), _columns[c].Storage, scratch), share);
        }
        End(kept);
    }

    private void End(int rows)
    {
        _rows?.EndStructs(rows);
        _count += rows;
    }

    private void Check(ReadOnlySpan<ColumnBlock> columns, int length)
    {
        if (columns.Length != _columns.Length) throw new ArgumentException($"{columns.Length} blocks for {_columns.Length} columns.", nameof(columns));
        foreach (ref readonly ColumnBlock block in columns)
        {
            if (block.Length != length) throw new ArgumentException($"A block of {block.Length} rows among blocks of {length}.", nameof(columns));
        }
    }

    /// <summary>Appends the rows of a batch whose columns are of the schema's types, which stays the caller's.</summary>
    public void Append(RecordBatch batch)
    {
        _read ??= new();
        _scratch ??= new();
        _read.Open([.. Enumerable.Range(0, batch.ColumnCount).Select(batch.Column)], views: true);
        try
        {
            Span<ColumnBlock> columns = _scratch.Rent<ColumnBlock>(batch.ColumnCount);
            for (int c = 0; c < columns.Length; c++) columns[c] = _read.Block(c, 0, batch.Length, _scratch);
            Append(columns, batch.Length, _scratch);
        }
        finally
        {
            _read.Open([]); // lets go of the batch
            _scratch.Reset();
        }
    }

    /// <summary>The rows appended as a batch of the schema (the appender starts empty again).</summary>
    public RecordBatch Take()
    {
        RecordBatch batch = _rows?.ExportBatch(_schema) ?? new(_schema, [], checked((int)_count));
        _count = 0;
        return batch;
    }

    public void Dispose()
    {
        _rows?.Dispose();
        _read?.Dispose();
        _scratch?.Dispose();
    }

    private abstract class Column(StorageType storage)
    {
        public StorageType Storage { get; } = storage;

        /// <summary>Appends the rows of a flat block of <see cref="Storage"/>; <paramref name="share"/>: they may hold the memory of those they come from.</summary>
        public abstract void Append(in ColumnBlock block, bool share);

        /// <summary>Appends some rows of such a block straight from it; false when the column takes them compacted only.</summary>
        public virtual bool AppendKept(in ColumnBlock block, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share) => false;

        public static Column For(NativeColumnBuilder builder) => builder switch
        {
            NativeNullBuilder nulls => new Nulls(nulls),
            NativeBooleanBuilder bits => new Bits(bits),
            NativeBinaryViewBuilder views => new Views(views),
            NativeBinaryBuilder binary => new Bytes<NativeBinaryBuilder>(binary, static (b, value) => b.Append(value)),
            NativeFixedSizeBinaryBuilder binary => new Bytes<NativeFixedSizeBinaryBuilder>(binary, static (b, value) => b.Append(value)),
            _ => ValueTypes.Visit<FixedFactory, Column>(builder.Type, new(builder)),
        };

        protected static SlotMask Mask(in ColumnBlock block) => SlotMask.FromBits(MemoryMarshal.AsBytes(block.ValidWords), 0, block.Length);

        /// <summary>The validity of the rows kept; empty when each is valid.</summary>
        protected static SlotMask Mask(in ColumnBlock block, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch)
        {
            ulong* valid = BlockKernels.CompactValid(block, keep, kept, scratch);
            return valid == null ? default : SlotMask.FromBits(new ReadOnlySpan<byte>(valid, Masks.Words(kept) * sizeof(ulong)), 0, kept);
        }
    }

    private sealed class Nulls(NativeNullBuilder builder) : Column(StorageType.Null)
    {
        public override void Append(in ColumnBlock block, bool share)
        {
            for (int i = 0; i < block.Length; i++) builder.AppendNull();
        }
    }

    private sealed class Bits(NativeBooleanBuilder builder) : Column(StorageType.Bit)
    {
        public override void Append(in ColumnBlock block, bool share)
        {
            ReadOnlySpan<byte> bits = MemoryMarshal.AsBytes(block.Bits);
            if (block.Valid == null) builder.AppendBits(bits, 0, block.Length);
            else builder.AppendBits(bits, 0, Mask(block));
        }
    }

    private sealed class Fixed<T>(NativeFixedWidthBuilder<T> builder) : Column(StorageTypes.Of<T>()) where T : unmanaged
    {
        public override void Append(in ColumnBlock block, bool share) =>
            block.As<T>().CopyTo(block.Valid == null ? builder.AppendSlots(block.Length) : builder.AppendUninitializedSlots(Mask(block)));

        public override bool AppendKept(in ColumnBlock block, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share)
        {
            SlotMask mask = Mask(block, keep, kept, scratch);
            MaskCompact.Values(block.As<T>(), keep, default, block.Length, mask.IsEmpty ? builder.AppendSlots(kept) : builder.AppendUninitializedSlots(mask));
            return true;
        }
    }

    private readonly struct FixedFactory(NativeColumnBuilder builder) : INumericVisitor<Column>
    {
        public Column Visit<T>(bool floating) where T : unmanaged, INumber<T> => new Fixed<T>((NativeFixedWidthBuilder<T>)builder);
    }

    private sealed class Views(NativeBinaryViewBuilder builder) : Column(StorageType.Views)
    {
        public override void Append(in ColumnBlock block, bool share) =>
            builder.AppendViews(block.As<Int128>(), block.Valid == null ? default : Mask(block), block.DataBuffers, share);

        public override bool AppendKept(in ColumnBlock block, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share)
        {
            builder.AppendViews(block.As<Int128>(), keep, kept, Mask(block, keep, kept, scratch), block.DataBuffers, share);
            return true;
        }
    }

    private delegate void AppendBytes<in TBuilder>(TBuilder builder, ReadOnlySpan<byte> value);

    private sealed class Bytes<TBuilder>(TBuilder builder, AppendBytes<TBuilder> append) : Column(StorageType.Views) where TBuilder : NativeColumnBuilder
    {
        public override void Append(in ColumnBlock block, bool share)
        {
            ReadOnlySpan<ulong> valid = block.ValidWords;
            for (int i = 0; i < block.Length; i++)
            {
                if (valid.IsEmpty || (valid[i >> 6] >> (i & 63) & 1) != 0) append(builder, block.Bytes(i));
                else builder.AppendNull();
            }
        }
    }
}
