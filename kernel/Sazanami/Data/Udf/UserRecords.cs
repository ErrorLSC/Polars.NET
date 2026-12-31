using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Data.Udf;

/// <summary>Objects of single values, read and written as the rows of a query are: by the code generated for their type, or by reflection.</summary>
internal sealed class RecordValue<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T> : UserValue
{
    internal override bool TakesNull => !typeof(T).IsValueType;

    // (Names of enums as texts: no dictionary lies within a struct.)
    internal override IArrowType Stored => field ??= new StructType([.. ArrowRowBuilder<T>.Schema.FieldsList.Select(static f => new Field(f.Name, ValueTypes.AsViews(ValueTypes.ValueType(f.DataType)), true))]);

    internal override UserBuffer Open(IArrowType type) => new RecordBuffer<T>(type as StructType ?? (StructType)Stored);
}

internal sealed unsafe class RecordBuffer<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(StructType type) : UserBuffer<T>
{
    private readonly Schema _schema = new([.. type.Fields.Select(static f => new Field(f.Name, ValueTypes.AsViews(ValueTypes.ValueType(f.DataType)), true))], null);
    private readonly bool[] _isStrict = StrictOf(type); // the fields whose member has no room for a null
    private BlockAppender? _read;
    private ArrowBatchCursor<T>? _cursor; // of the items made ready
    private ulong* _there; // which of them are objects, not null; null: all
    private ArrowRowBuilder<T>? _written;
    private int* _places; // of results: where each row's object lies among those written, -1 for none
    private readonly List<int> _nulls = []; // the items written that are null
    private RecordBatch? _batch; // what the last block stored lies in
    private ArrowBlocks? _blocks;

    private static bool[] StrictOf(StructType type)
    {
        var members = (RowLayout.Members(typeof(T)) ?? []).ToDictionary(static m => m.Name, static m => m is PropertyInfo p ? p.PropertyType : ((FieldInfo)m).FieldType);
        return [.. type.Fields.Select(f => members.TryGetValue(f.Name, out Type? of) && of.IsValueType && Nullable.GetUnderlyingType(of) is null)];
    }

    public override void LeaveOut(in ColumnBlock block, Span<ulong> rows, int length, BlockScratch scratch)
    {
        Span<ulong> valid = scratch.RentMask(length);
        bool isAll = block.LoadValid(valid);
        if (!isAll && typeof(T).IsValueType) Masks.And(rows, valid);
        if (block.Storage != StorageType.Struct) return;
        Span<ulong> left = scratch.RentMask(length);
        for (int f = 0; f < _isStrict.Length; f++)
        {
            if (!_isStrict[f] || block.Field(f).LoadValid(left)) continue;
            // (Those of an object that is null itself are none of its.)
            for (int word = 0; word < left.Length; word++) rows[word] &= left[word] | (isAll ? 0 : ~valid[word]);
        }
    }

    /// <summary>Few of a block's rows, those partitions begin with: the states of a method that goes from row to row.</summary>
    public override void Load(in ColumnBlock block, ReadOnlySpan<ulong> rows, int length, BlockScratch scratch)
    {
        Begin(length, scratch);
        int* wanted = scratch.RentPointer<int>(length); // as many are written as are read
        int count = 0;
        for (int row = Masks.NextSet(rows, 0, length); row < length; row = Masks.NextSet(rows, row + 1, length)) wanted[count++] = row;
        if (count == 0) return;
        OpenItems(BlockKernels.Take(block, wanted, count, nullRows: false, scratch), default, count, scratch);
        T value = default!;
        for (int i = 0; i < count; i++)
        {
            Copy(i, new Span<T>(ref value));
            Column.Set(wanted[i], value);
        }
    }

    public override void OpenItems(in ColumnBlock items, ReadOnlySpan<ulong> wanted, int length, BlockScratch scratch)
    {
        _cursor?.Dispose();
        _cursor = null;
        if (items.Storage != StorageType.Struct || length == 0) return;
        Span<ulong> there = scratch.RentMask(length);
        _there = items.LoadValid(there) ? null : (ulong*)Unsafe.AsPointer(ref MemoryMarshal.GetReference(there)); // (scratch: native memory)
        Span<ColumnBlock> fields = scratch.Rent<ColumnBlock>(type.Fields.Count);
        for (int f = 0; f < fields.Length; f++) fields[f] = items.Field(f);
        _read ??= new(_schema);
        _read.Append(fields, length, scratch);
        _cursor = ArrowRowMapper<T>.CreateCursor(_read.Take(), ownsBatch: true);
    }

    public override void Copy(int first, Span<T> to)
    {
        for (int i = 0; i < to.Length; i++)
        {
            int at = first + i;
            to[i] = _cursor is { } cursor && (_there == null || (_there[at >> 6] >> (at & 63) & 1) != 0) ? cursor.ReadRow(at) : default!;
        }
    }

    public override bool Takes => true;

    public override void BeginResults(int length, BlockScratch scratch)
    {
        BeginItems(scratch);
        _places = scratch.RentPointer<int>(length);
        new Span<int>(_places, length).Fill(-1);
    }

    public override void Take(int row, T value)
    {
        if (value is null) return;
        Builder.Append(value);
        _places[row] = Written++;
    }

    public override ColumnBlock Store(Span<ulong> rows, int length, BlockScratch scratch)
    {
        for (int row = Masks.NextSet(rows, 0, length); row < length; row = Masks.NextSet(rows, row + 1, length))
        {
            if (_places[row] < 0) rows[row >> 6] &= ~(1UL << (row & 63));
        }
        return Stored(Written == length ? null : _places, Written, length, Masks.IsFull(rows, length) ? null : (ulong*)Unsafe.AsPointer(ref MemoryMarshal.GetReference(rows)), scratch); // (the mask is scratch: native memory)
    }

    public override void BeginItems(BlockScratch scratch)
    {
        _blocks?.Open([]);
        _batch?.Dispose();
        _batch = null;
        Written = 0;
        _nulls.Clear();
        if (_written is { Count: > 0 }) // (what a block that failed left)
        {
            _written.Dispose();
            _written = null;
        }
    }

    public override void Add(ReadOnlySpan<T> items)
    {
        foreach (ref readonly T item in items)
        {
            if (item is null) _nulls.Add(Written);
            else Builder.Append(item);
            Written++;
        }
    }

    public override ColumnBlock StoreItems(BlockScratch scratch)
    {
        if (_nulls.Count == 0) return Stored(null, Written, Written, null, scratch);
        int* places = scratch.RentPointer<int>(Written);
        ulong* valid = scratch.RentPointer<ulong>(Masks.Words(Written));
        Masks.Fill(new(valid, Masks.Words(Written)), Written, true);
        for (int item = 0, missing = 0; item < Written; item++)
        {
            bool isNull = missing < _nulls.Count && _nulls[missing] == item;
            places[item] = isNull ? -1 : item - missing;
            if (!isNull) continue;
            valid[item >> 6] &= ~(1UL << (item & 63));
            missing++;
        }
        return Stored(places, Written - _nulls.Count, Written, valid, scratch);
    }

    private ArrowRowBuilder<T> Builder => _written ??= new();

    // The objects written, `count` of them, as `length` rows: in their order, or where `places` says.
    private ColumnBlock Stored(int* places, int count, int length, ulong* valid, BlockScratch scratch)
    {
        _batch = Builder.ExportBatch();
        (_blocks ??= new()).Open(_batch, views: true);
        ColumnBlock* fields = scratch.RentPointer<ColumnBlock>(_batch.ColumnCount);
        for (int f = 0; f < _batch.ColumnCount; f++)
        {
            ColumnBlock field = BlockKernels.Flatten(_blocks.Block(f, 0, count, scratch), StorageTypes.InBlocks(_schema.FieldsList[f].DataType), scratch);
            fields[f] = places == null ? field : BlockKernels.Take(field, places, length, nullRows: true, scratch);
        }
        ColumnBlock made = ColumnBlock.Flat(StorageType.Struct, null, valid, length);
        made.Entries = fields;
        made.Width = _batch.ColumnCount;
        return made;
    }

    public override void Dispose()
    {
        _cursor?.Dispose();
        _blocks?.Dispose();
        _batch?.Dispose();
        _read?.Dispose();
        _written?.Dispose();
    }
}
