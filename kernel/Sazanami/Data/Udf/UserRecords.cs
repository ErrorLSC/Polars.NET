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
    private ArrowRowBuilder<T>? _written;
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

    public override void Load(in ColumnBlock block, ReadOnlySpan<ulong> rows, int length, BlockScratch scratch)
    {
        Begin(length, scratch);
        if (length == 0) return;
        Span<ulong> there = scratch.RentMask(length);
        if (block.LoadValid(there)) Masks.Fill(there, length, true);
        Masks.And(there, rows);
        int count = Masks.Count(there);
        if (count < Masks.Count(rows))
        {
            for (int row = Masks.NextSet(rows, 0, length); row < length; row = Masks.NextSet(rows, row + 1, length)) Column.Set(row, default!);
        }
        if (count == 0) return;
        Span<ColumnBlock> fields = scratch.Rent<ColumnBlock>(type.Fields.Count);
        for (int f = 0; f < fields.Length; f++) fields[f] = block.Field(f);
        _read ??= new(_schema);
        _read.Append(fields, length, there, count, scratch);
        using ArrowBatchCursor<T> cursor = ArrowRowMapper<T>.CreateCursor(_read.Take(), ownsBatch: true);
        for (int row = Masks.NextSet(there, 0, length), at = 0; row < length; row = Masks.NextSet(there, row + 1, length), at++) Column.Set(row, cursor.ReadRow(at));
    }

    public override ColumnBlock Store(Span<ulong> rows, int length, BlockScratch scratch)
    {
        _blocks?.Open([]);
        _batch?.Dispose();
        _batch = null;
        _written ??= new();
        int* places = scratch.RentPointer<int>(length);
        int count = 0;
        for (int row = 0; row < length; row++)
        {
            places[row] = -1;
            if ((rows[row >> 6] >> (row & 63) & 1) == 0) continue;
            if (Column[row] is { } value)
            {
                _written.Append(value);
                places[row] = count++;
            }
            else rows[row >> 6] &= ~(1UL << (row & 63));
        }
        _batch = _written.ExportBatch();
        (_blocks ??= new()).Open(_batch, views: true);
        ColumnBlock* fields = scratch.RentPointer<ColumnBlock>(_batch.ColumnCount);
        for (int f = 0; f < _batch.ColumnCount; f++)
        {
            ColumnBlock field = _blocks.Block(f, 0, count, scratch);
            field = BlockKernels.Flatten(field, StorageTypes.InBlocks(_schema.FieldsList[f].DataType), scratch);
            fields[f] = count == length ? field : BlockKernels.Take(field, places, length, nullRows: true, scratch);
        }
        ColumnBlock made = ColumnBlock.Flat(StorageType.Struct, null, count == length ? null : (ulong*)Unsafe.AsPointer(ref MemoryMarshal.GetReference(rows)), length); // (the mask is scratch: native memory)
        made.Entries = fields;
        made.Width = _batch.ColumnCount;
        return made;
    }

    public override void Dispose()
    {
        _blocks?.Dispose();
        _batch?.Dispose();
        _read?.Dispose();
        _written?.Dispose();
    }
}
