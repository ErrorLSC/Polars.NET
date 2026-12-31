using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Text;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Data.Udf;

/// <summary>A type that a parameter of a user's method, or its result, is of. Not for use in code of your own.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public abstract class UserValue
{
    private protected UserValue() { }

    /// <summary>A number, a truth, a text, a character, a date, a time, a <see cref="Guid"/> or an enum.</summary>
    /// <exception cref="ArgumentException"><typeparamref name="T"/> is none of them.</exception>
    public static UserValue Of<T>() => new ScalarValue<T>();

    /// <summary>A value of any type, for a parameter that is given the same one on every row (what a method is called on, a table it looks into).</summary>
    public static UserValue Given<T>() => new GivenValue<T>();

    /// <summary>One of those, or null.</summary>
    public static UserValue OrNull<T>() where T : struct => new OptionalValue<T>();

    /// <summary>An object of single values each: a record, a class or a struct, one of <see cref="Items{TItems, T}"/>, or a result.</summary>
    public static UserValue Row<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>() => new RecordValue<T>();

    /// <summary>
    /// Several values, each an <paramref name="item"/>, as the parameter's type <typeparamref name="TItems"/>: a <c>List&lt;T&gt;</c>, an array, or an interface an array has.
    /// </summary>
    public static UserValue Items<TItems, T>(UserValue item) where TItems : class => new ItemsValue<TItems, T>(item);

    /// <summary>Whether it is given to the method where it is null.</summary>
    internal abstract bool TakesNull { get; }

    /// <summary>Whether its values are strings, which are made of a column's.</summary>
    internal virtual bool IsText => false;

    /// <summary>Whether each is several values: the items of a list.</summary>
    internal virtual bool IsSeveral => false;

    /// <summary>The type its values have in a column.</summary>
    internal abstract IArrowType Stored { get; }

    /// <summary>Whether it is read from a column of <paramref name="type"/> (another is cast to <see cref="Stored"/> first).</summary>
    internal bool IsReadFrom(IArrowType type) => type is NullType || (Stored, type) switch
    {
        (StringViewType, StringType or StringViewType) or (TimestampType, TimestampType) or (DurationType, DurationType) or (Time64Type, Time32Type or Time64Type) or (Decimal128Type, Decimal128Type) => true,
        (BinaryViewType, _) => type is BinaryType or BinaryViewType || ArrowTypes.IsUuid(type),
        (ListType, ListType or LargeListType or FixedSizeListType) => HasItemsFrom(((NestedType)type).Fields[0].DataType),
        var (stored, _) => stored.TypeId == type.TypeId,
    };

    private protected virtual bool HasItemsFrom(IArrowType type) => false;

    /// <summary>Memory for the values of a block, which come from or go to columns of <paramref name="type"/>.</summary>
    internal abstract UserBuffer Open(IArrowType type);

    /// <summary>The type values of <paramref name="type"/> (not a <see cref="Nullable{T}"/>) have in a column, or null where a user's method takes and gives none of them.</summary>
    internal static IArrowType? StoredAs(Type type) => Type.GetTypeCode(type) switch // (an enum's: that of its numbers)
    {
        TypeCode.Boolean => BooleanType.Default,
        TypeCode.SByte => Int8Type.Default,
        TypeCode.Byte => UInt8Type.Default,
        TypeCode.Int16 => Int16Type.Default,
        TypeCode.UInt16 => UInt16Type.Default,
        TypeCode.Int32 => Int32Type.Default,
        TypeCode.UInt32 => UInt32Type.Default,
        TypeCode.Int64 => Int64Type.Default,
        TypeCode.UInt64 => UInt64Type.Default,
        TypeCode.Single => FloatType.Default,
        TypeCode.Double => DoubleType.Default,
        TypeCode.Decimal => new Decimal128Type(38, 18),
        TypeCode.String or TypeCode.Char => StringViewType.Default,
        TypeCode.DateTime => new TimestampType(TimeUnit.Microsecond, null as string),
        _ when type == typeof(Half) => HalfFloatType.Default,
        _ when type == typeof(DateTimeOffset) => new TimestampType(TimeUnit.Microsecond, "UTC"),
        _ when type == typeof(DateOnly) => Date32Type.Default,
        _ when type == typeof(TimeOnly) => new Time64Type(TimeUnit.Nanosecond),
        _ when type == typeof(TimeSpan) => DurationType.Microsecond,
        _ when type == typeof(Guid) => BinaryViewType.Default,
        _ => null,
    };
}

internal sealed class ScalarValue<T> : UserValue
{
    internal override bool TakesNull => IsText;

    internal override bool IsText => typeof(T) == typeof(string);

    internal override IArrowType Stored { get; } = StoredAs(typeof(T)) ?? throw new ArgumentException($"{typeof(T)} is no single value.");

    internal override UserBuffer Open(IArrowType type) => new ScalarBuffer<T>(type);
}

internal sealed class GivenValue<T> : UserValue
{
    internal override bool TakesNull => true;

    internal override IArrowType Stored => NullType.Default;

    internal override UserBuffer Open(IArrowType type) => new GivenBuffer<T>();
}

internal sealed class OptionalValue<T> : UserValue where T : struct
{
    internal override bool TakesNull => true;

    internal override IArrowType Stored { get; } = StoredAs(typeof(T)) ?? throw new ArgumentException($"{typeof(T)} is no single value.");

    internal override UserBuffer Open(IArrowType type) => new OptionalBuffer<T>(type);
}

internal sealed class ItemsValue<TItems, T>(UserValue item) : UserValue where TItems : class
{
    internal override bool TakesNull => true;

    internal override bool IsSeveral => true;

    // (Asked for once the types within are registered, not as this is.)
    internal override IArrowType Stored => field ??= new ListType(item.Stored);

    private protected override bool HasItemsFrom(IArrowType type) => item.IsReadFrom(type);

    internal override UserBuffer Open(IArrowType type) => new ItemsBuffer<TItems, T>((UserBuffer<T>)item.Open((type as NestedType)?.Fields[0].DataType ?? item.Stored));
}

/// <summary>The values of a block of rows that a user's method is given for a parameter, or gave.</summary>
internal abstract class UserBuffer : IDisposable
{
    /// <summary>Room for the values of <paramref name="length"/> rows, their contents undefined.</summary>
    public abstract void Begin(int length, BlockScratch scratch);

    /// <summary>The same for the values a method is about to give.</summary>
    public virtual void BeginResults(int length, BlockScratch scratch) => Begin(length, scratch);

    /// <summary>One value for every row.</summary>
    public abstract void Fill(object? value, int length, BlockScratch scratch);

    /// <summary>The values of <paramref name="rows"/> of a column (those of others are undefined); null where the type has one.</summary>
    public abstract void Load(in ColumnBlock block, ReadOnlySpan<ulong> rows, int length, BlockScratch scratch);

    /// <summary>Takes out of <paramref name="rows"/> those of a column that hold a null there is no room for.</summary>
    public virtual void LeaveOut(in ColumnBlock block, Span<ulong> rows, int length, BlockScratch scratch) { }

    /// <summary>The values as a column, null but for <paramref name="rows"/>, from which it takes those that are null (its memory is the column's from here on).</summary>
    public abstract ColumnBlock Store(Span<ulong> rows, int length, BlockScratch scratch);

    public virtual void Dispose() { }
}

/// <summary>The same of one type: in the scratch, or, where they hold references, in an array kept from block to block.</summary>
internal abstract unsafe class UserBuffer<T> : UserBuffer
{
    private T[] _items = [];

    public UserColumn<T> Column { get; protected set; }

    /// <summary>Whether what a method gives is handed to <see cref="Take"/> at once, not written to <see cref="Column"/>: objects are then none of the block's.</summary>
    public virtual bool Takes => false;

    /// <summary>Takes what a method gave for <paramref name="row"/>, of rows in their order.</summary>
    public virtual void Take(int row, T value) => throw new NotSupportedException();

    /// <summary>What a method gave for <paramref name="row"/>, of rows in their order, wherever it goes.</summary>
    public void Put(int row, T value)
    {
        if (Takes) Take(row, value);
        else Column.Set(row, value);
    }

    /// <summary>The value of a row, where <see cref="Column"/> makes each as it is read.</summary>
    public virtual T Make(int row) => throw new NotSupportedException();

    // The values as the items of lists: read a list at a time, or written one behind another.

    private BlockScratch? _scratch;
    private int _room;

    /// <summary>The items written since <see cref="BeginItems"/>.</summary>
    protected int Written { get; set; }

    /// <summary>Makes the items <paramref name="wanted"/> of a block ready for <see cref="Copy"/>.</summary>
    public virtual void OpenItems(in ColumnBlock items, ReadOnlySpan<ulong> wanted, int length, BlockScratch scratch) => Load(items, wanted, length, scratch);

    /// <summary>The values of the items from <paramref name="first"/> on.</summary>
    public virtual void Copy(int first, Span<T> to) => Column.Slice(first, to.Length).CopyTo(to);

    /// <summary>Starts the items of a block of results.</summary>
    public virtual void BeginItems(BlockScratch scratch) => (_scratch, _room, Written) = (scratch, 0, 0);

    /// <summary>Writes items behind those there.</summary>
    public virtual void Add(ReadOnlySpan<T> items)
    {
        if (items.Length > _room - Written) Grow(checked(Written + items.Length));
        Column.Write(Written, items);
        Written += items.Length;
    }

    /// <summary>The items written, as a column (its nulls are values or objects that are null).</summary>
    public virtual ColumnBlock StoreItems(BlockScratch scratch)
    {
        if (_room == 0) Grow(1);
        Span<ulong> all = scratch.RentMask(Written);
        Masks.Fill(all, Written, true);
        return Store(all, Written, scratch);
    }

    private void Grow(int needed)
    {
        _room = (int)Math.Min(Array.MaxLength, Math.Max(Math.Max(needed, 1024), 2L * _room));
        if (RuntimeHelpers.IsReferenceOrContainsReferences<T>())
        {
            if (_items.Length < _room) Array.Resize(ref _items, _room);
            Column = new(_items);
            return;
        }
        UserColumn<T> before = Column;
        Column = new(_scratch!.RentPointer<byte>(checked(_room * Unsafe.SizeOf<T>())));
        Column.Write(0, before.Slice(0, Written));
    }

    public sealed override void Begin(int length, BlockScratch scratch)
    {
        if (!RuntimeHelpers.IsReferenceOrContainsReferences<T>()) Column = new(scratch.RentPointer<byte>(length * Unsafe.SizeOf<T>()));
        else if (_items.Length < length) Column = new(_items = new T[length]);
    }

    public sealed override void Fill(object? value, int length, BlockScratch scratch)
    {
        Begin(length, scratch);
        FillWith((T)value!, length);
    }

    protected void FillWith(T value, int length)
    {
        for (int row = 0; row < length; row++) Column.Set(row, value);
    }
}

/// <summary>One value for every row, which no column holds.</summary>
internal sealed class GivenBuffer<T> : UserBuffer<T>
{
    public override void Load(in ColumnBlock block, ReadOnlySpan<ulong> rows, int length, BlockScratch scratch) => throw new NotSupportedException($"{typeof(T)} is read from no column.");

    public override ColumnBlock Store(Span<ulong> rows, int length, BlockScratch scratch) => throw new NotSupportedException($"{typeof(T)} is stored in no column.");
}

/// <summary>Values that are a type of <see cref="UserValue.Of{T}"/>, in or out of columns of <paramref name="type"/>.</summary>
internal sealed unsafe class ScalarBuffer<T>(IArrowType type) : UserBuffer<T>
{
    private ColumnBlock _texts; // whose items are made strings of as they are copied

    public override void OpenItems(in ColumnBlock items, ReadOnlySpan<ulong> wanted, int length, BlockScratch scratch)
    {
        if (typeof(T) == typeof(string)) _texts = items; // (a list's items are no dictionary)
        else Load(items, wanted, length, scratch);
    }

    public override void Copy(int first, Span<T> to)
    {
        if (typeof(T) != typeof(string))
        {
            base.Copy(first, to);
            return;
        }
        for (int i = 0; i < to.Length; i++) to[i] = (T)(object)(NestedBlocks.IsValid(_texts, first + i) ? Encoding.UTF8.GetString(_texts.Bytes(first + i)) : null)!;
    }

    public override void LeaveOut(in ColumnBlock block, Span<ulong> rows, int length, BlockScratch scratch)
    {
        if (typeof(T) == typeof(string) || block.AllValid && block.Encoding == BlockEncoding.Flat) return;
        Span<ulong> valid = scratch.RentMask(length);
        if (!block.LoadValid(valid)) Masks.And(rows, valid);
    }

    private readonly StorageType _storage = StorageTypes.InBlocks(type);
    private readonly TextRoom? _room = typeof(T) == typeof(string) || typeof(T) == typeof(char) || typeof(T) == typeof(Guid) ? new() : null;
    private string?[] _entries = []; // of the dictionary read last, as far as they were asked for
    private long _entriesId;

    /// <summary>Whether a column holds the values as they are in memory: numbers, and enums as theirs.</summary>
    private static bool IsAsStored => typeof(T).IsEnum || typeof(T).IsPrimitive && typeof(T) != typeof(bool) && typeof(T) != typeof(char) || typeof(T) == typeof(Half);

    public override void Load(in ColumnBlock block, ReadOnlySpan<ulong> rows, int length, BlockScratch scratch)
    {
        if (block.Storage == StorageType.Null) // (only a text is read then, and is null)
        {
            Begin(length, scratch);
            if (typeof(T) == typeof(string)) FillWith(default!, length);
            return;
        }
        if (typeof(T) == typeof(string))
        {
            Begin(length, scratch);
            LoadTexts(block, rows, length, scratch);
            return;
        }
        ColumnBlock flat = BlockKernels.Flatten(block, _storage, scratch);
        if (IsAsStored)
        {
            Column = new(flat.Values);
            return;
        }
        Begin(length, scratch);
        void* to = Column.Native;
        if (typeof(T) == typeof(bool)) RowValues.Write(new ReadBit((ulong*)flat.Values), rows, new UserColumn<bool>(to));
        else if (typeof(T) == typeof(decimal)) RowValues.Write(new ReadDecimal((Int128*)flat.Values, ((Decimal128Type)type).Scale, DecimalScaling.IsOfNet(((Decimal128Type)type).Precision, ((Decimal128Type)type).Scale)), rows, new UserColumn<decimal>(to));
        else if (typeof(T) == typeof(DateOnly)) RowValues.Write(new ReadDate((int*)flat.Values), rows, new UserColumn<DateOnly>(to));
        else if (typeof(T) == typeof(char)) RowValues.Write(new ReadCharacter(flat), rows, new UserColumn<char>(to));
        else if (typeof(T) == typeof(Guid)) RowValues.Write(new ReadGuid(flat, ArrowTypes.IsUuid(type)), rows, new UserColumn<Guid>(to));
        else
        {
            // Dates with a time, times and durations: counts of a unit.
            var ticks = new ReadTicks(flat.Values, _storage == StorageType.Int32, UnitOf(type));
            if (typeof(T) == typeof(DateTime)) RowValues.Write(new ReadMoment(ticks, type is TimestampType { Timezone: not (null or "") } ? DateTimeKind.Utc : DateTimeKind.Unspecified), rows, new UserColumn<DateTime>(to));
            else if (typeof(T) == typeof(DateTimeOffset)) RowValues.Write(new ReadInstant(ticks), rows, new UserColumn<DateTimeOffset>(to));
            else if (typeof(T) == typeof(TimeOnly)) RowValues.Write(new ReadClock(ticks), rows, new UserColumn<TimeOnly>(to));
            else RowValues.Write(new ReadSpan(ticks), rows, new UserColumn<TimeSpan>(to));
        }
    }

    // (An entry of a dictionary, and what is the same for every row, is made a string of once.)
    private void LoadTexts(in ColumnBlock block, ReadOnlySpan<ulong> rows, int length, BlockScratch scratch)
    {
        var texts = (UserColumn<string?>)(object)Column;
        Span<ulong> valid = scratch.RentMask(length);
        if (block.LoadValid(valid)) Masks.Fill(valid, length, true);
        Masks.And(valid, rows);
        if (block.Encoding == BlockEncoding.Constant)
        {
            FillWith((T)(object)(Masks.IsZero(valid) ? null : Encoding.UTF8.GetString(block.Bytes(0)))!, length);
            return;
        }
        bool isDictionary = block.Encoding == BlockEncoding.Dictionary;
        if (isDictionary && _entriesId != block.EntriesId) (_entries, _entriesId) = (new string?[block.Entries->Length], block.EntriesId);
        for (int row = Masks.NextSet(rows, 0, length); row < length; row = Masks.NextSet(rows, row + 1, length))
        {
            if ((valid[row >> 6] >> (row & 63) & 1) == 0) texts.Set(row, null);
            else if (isDictionary) texts.Set(row, _entries[block.IndexOf(row)] ??= Encoding.UTF8.GetString(block.Entries->Bytes(block.IndexOf(row))));
            else texts.Set(row, Encoding.UTF8.GetString(block.Bytes(row)));
        }
    }

    public override ColumnBlock Store(Span<ulong> rows, int length, BlockScratch scratch)
    {
        if (typeof(T) == typeof(string)) return TextBlocks.OfTexts(new TextValues((UserColumn<string?>)(object)Column), rows, length, scratch, _room!);
        if (typeof(T) == typeof(char)) return TextBlocks.OfTexts(new CharacterValues(new(Column.Native)), rows, length, scratch, _room!);
        if (typeof(T) == typeof(Guid)) return TextBlocks.OfTexts(new GuidValues(new(Column.Native)), rows, length, scratch, _room!);
        void* values =
            IsAsStored ? Column.Native
            : typeof(T) == typeof(bool) ? Bits(rows, length, scratch)
            : typeof(T) == typeof(decimal) ? Converted<DecimalToScaled, decimal, Int128>(rows, length, scratch)
            : typeof(T) == typeof(DateOnly) ? Converted<DateOnlyToDays, DateOnly, int>(rows, length, scratch)
            : typeof(T) == typeof(DateTime) ? Converted<DateTimeToMicros, DateTime, long>(rows, length, scratch)
            : typeof(T) == typeof(DateTimeOffset) ? Converted<DateTimeOffsetToMicros, DateTimeOffset, long>(rows, length, scratch)
            : typeof(T) == typeof(TimeOnly) ? Converted<TimeOnlyToNanos, TimeOnly, long>(rows, length, scratch)
            : Converted<TimeSpanToMicros, TimeSpan, long>(rows, length, scratch);
        return ColumnBlock.Flat(_storage, values, Masks.IsFull(rows, length) ? null : Address(rows), length);
    }

    private void* Converted<TConverter, TIn, TOut>(ReadOnlySpan<ulong> rows, int length, BlockScratch scratch) where TConverter : IArrowValueConverter<TIn, TOut> where TOut : unmanaged
    {
        TOut* to = scratch.RentPointer<TOut>(length);
        RowValues.Write(new ConvertedValue<TConverter, TIn, TOut>(new(Column.Native)), rows, new UserColumn<TOut>(to));
        return to;
    }

    private void* Bits(ReadOnlySpan<ulong> rows, int length, BlockScratch scratch)
    {
        ulong* bits = scratch.RentPointer<ulong>(Masks.Words(length));
        bool* values = (bool*)Column.Native;
        for (int word = 0; word < Masks.Words(length); word++)
        {
            ulong isTrue = 0;
            for (ulong left = rows[word]; left != 0; left &= left - 1)
            {
                int bit = System.Numerics.BitOperations.TrailingZeroCount(left);
                if (values[(word << 6) + bit]) isTrue |= 1UL << bit;
            }
            bits[word] = isTrue;
        }
        return bits;
    }

    private static ulong* Address(Span<ulong> mask) => (ulong*)Unsafe.AsPointer(ref System.Runtime.InteropServices.MemoryMarshal.GetReference(mask)); // scratch: native memory, whose address holds

    public override void Dispose() => _room?.Dispose();

    private static TimeUnit UnitOf(IArrowType type) => type switch
    {
        TimestampType t => t.Unit,
        DurationType t => t.Unit,
        Time32Type t => t.Unit,
        Time64Type t => t.Unit,
        _ => throw new ArgumentException($"{type.Name} values are no times."),
    };

    private readonly struct ReadBit(ulong* bits) : IRowValue<bool>
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool Invoke(int row) => (bits[row >> 6] >> (row & 63) & 1) != 0;
    }

    private readonly struct ReadDecimal(Int128* values, int scale, bool isOfNet) : IRowValue<decimal>
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public decimal Invoke(int row) => isOfNet ? DecimalScaling.UnscaleOfNet(values[row]) : DecimalScaling.Unscale(values[row], scale);
    }

    private readonly struct ReadDate(int* days) : IRowValue<DateOnly>
    {
        public DateOnly Invoke(int row) => DateOnly.FromDayNumber(IsoTemporal.UnixEpochDayNumber + days[row]);
    }

    private readonly struct ReadCharacter(ColumnBlock texts) : IRowValue<char>
    {
        public char Invoke(int row) => texts.Bytes(row) is [< 0x80 and var one] ? (char)one : Encoding.UTF8.GetString(texts.Bytes(row)) is [var first, ..] ? first : default;
    }

    private readonly struct ReadGuid(ColumnBlock bytes, bool isBigEndian) : IRowValue<Guid>
    {
        public Guid Invoke(int row) => new(bytes.Bytes(row), isBigEndian);
    }

    /// <summary>Counts of a unit as ticks.</summary>
    private readonly struct ReadTicks(void* values, bool isNarrow, TimeUnit unit)
    {
        private readonly long _ticks = unit == TimeUnit.Nanosecond ? 0 : EpochUnits.TicksPerUnit(unit);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long At(int row)
        {
            long value = isNarrow ? ((int*)values)[row] : ((long*)values)[row];
            return _ticks == 0 ? EpochUnits.TicksOfNanos(value) : value * _ticks;
        }
    }

    private readonly struct ReadMoment(ReadTicks ticks, DateTimeKind kind) : IRowValue<DateTime>
    {
        public DateTime Invoke(int row) => new(EpochUnits.UnixEpochTicks + ticks.At(row), kind);
    }

    private readonly struct ReadInstant(ReadTicks ticks) : IRowValue<DateTimeOffset>
    {
        public DateTimeOffset Invoke(int row) => new(EpochUnits.UnixEpochTicks + ticks.At(row), TimeSpan.Zero);
    }

    private readonly struct ReadClock(ReadTicks ticks) : IRowValue<TimeOnly>
    {
        public TimeOnly Invoke(int row) => new(ticks.At(row));
    }

    private readonly struct ReadSpan(ReadTicks ticks) : IRowValue<TimeSpan>
    {
        public TimeSpan Invoke(int row) => new(ticks.At(row));
    }

    private readonly struct ConvertedValue<TConverter, TIn, TOut>(UserColumn<TIn> from) : IRowValue<TOut> where TConverter : IArrowValueConverter<TIn, TOut>
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public TOut Invoke(int row) => TConverter.Convert(from[row]);
    }
}

/// <summary>The same values, or null.</summary>
internal sealed unsafe class OptionalBuffer<T>(IArrowType type) : UserBuffer<T?> where T : struct
{
    private readonly ScalarBuffer<T> _values = new(type);

    public override void Load(in ColumnBlock block, ReadOnlySpan<ulong> rows, int length, BlockScratch scratch)
    {
        Begin(length, scratch);
        ulong* valid = scratch.RentPointer<ulong>(Masks.Words(length));
        Span<ulong> there = new(valid, Masks.Words(length));
        if (block.LoadValid(there)) Masks.Fill(there, length, true);
        Masks.And(there, rows);
        _values.Load(block, there, length, scratch);
        RowValues.Write(new OrNull(_values.Column, valid), rows, Column);
    }

    public override ColumnBlock Store(Span<ulong> rows, int length, BlockScratch scratch)
    {
        for (int row = Masks.NextSet(rows, 0, length); row < length; row = Masks.NextSet(rows, row + 1, length))
        {
            if (Column[row] is null) rows[row >> 6] &= ~(1UL << (row & 63));
        }
        _values.Begin(length, scratch);
        RowValues.Write(new Value(Column), rows, _values.Column);
        return _values.Store(rows, length, scratch);
    }

    public override void Dispose() => _values.Dispose();

    private readonly struct OrNull(UserColumn<T> values, ulong* valid) : IRowValue<T?>
    {
        public T? Invoke(int row) => (valid[row >> 6] >> (row & 63) & 1) != 0 ? values[row] : null;
    }

    private readonly struct Value(UserColumn<T?> values) : IRowValue<T>
    {
        public T Invoke(int row) => values[row].GetValueOrDefault();
    }
}

internal readonly struct TextValues(UserColumn<string?> texts) : ITextValue
{
    public bool IsNull(int row) => texts[row] is null;

    public int MostBytes(int row) => Encoding.UTF8.GetMaxByteCount(texts[row]!.Length);

    public int Write(int row, Span<byte> to) => Encoding.UTF8.GetBytes(texts[row]!, to);
}

/// <summary>Characters as texts of one.</summary>
internal readonly struct CharacterValues(UserColumn<char> characters) : ITextValue
{
    public bool IsNull(int row) => false;

    public int MostBytes(int row) => 3;

    public int Write(int row, Span<byte> to) => Encoding.UTF8.GetBytes([characters[row]], to);
}

/// <summary>The 16 bytes of each, as .NET keeps them.</summary>
internal readonly struct GuidValues(UserColumn<Guid> guids) : ITextValue
{
    public bool IsNull(int row) => false;

    public int MostBytes(int row) => 16;

    public int Write(int row, Span<byte> to) => guids[row].TryWriteBytes(to) ? 16 : throw new ArgumentException("No room for a Guid.");
}
