using System.Buffers.Binary;
using System.Diagnostics.CodeAnalysis;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Numerics;
using System.Reflection;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Marshalling;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Data.Building;

// ==================================================================================
// Column Builder System (Polymorphic & Zero-Boxing)
// ==================================================================================

internal abstract class ColumnBuilder
{
    // For DataReader
    public abstract void Add(IDataReader reader, int ordinal);

    // Universal Path (UDF / Buffer)
    public abstract void AddObject(object? value);

    public abstract IArrowArray Build();
}

internal static class ColumnBuilderFactory
{
   public static ColumnBuilder Create(Field field, Type netType, bool isDbReader, int capacity = 50000)
    {
        var typeId = field.DataType.TypeId;

        // =====================================
        // Primitives
        // =====================================

        if (typeId == ArrowTypeId.Int8) return new Int8ColumnBuilder(capacity, netType, isDbReader);
        if (typeId == ArrowTypeId.Int16) return new Int16ColumnBuilder(capacity, netType, isDbReader);
        if (typeId == ArrowTypeId.UInt16) return new UInt16ColumnBuilder(capacity, netType, isDbReader);
        if (typeId == ArrowTypeId.UInt32) return new UInt32ColumnBuilder(capacity, netType, isDbReader);
        if (typeId == ArrowTypeId.UInt64) return new UInt64ColumnBuilder(capacity, netType, isDbReader);

        if (typeId == ArrowTypeId.Int32) return new Int32ColumnBuilder(capacity);
        if (typeId == ArrowTypeId.Int64) return new Int64ColumnBuilder(capacity);
        if (typeId == ArrowTypeId.Double) return new DoubleColumnBuilder(capacity);
        if (typeId == ArrowTypeId.Boolean) return new BooleanColumnBuilder(capacity);
        if (typeId == ArrowTypeId.Float) return new FloatColumnBuilder(capacity);
        if (typeId == ArrowTypeId.HalfFloat) return new HalfFloatColumnBuilder(capacity);
        if (typeId == ArrowTypeId.UInt8)  return new UInt8ColumnBuilder(capacity);

        // String -> StringView
        if (typeId == ArrowTypeId.String || typeId == ArrowTypeId.LargeString || typeId == ArrowTypeId.StringView)
            return new StringViewColumnBuilder(capacity);

        // =====================================
        // Date & Time
        // =====================================
        if (typeId == ArrowTypeId.Timestamp) return new TimestampColumnBuilder((TimestampType)field.DataType, capacity);

        if (typeId == ArrowTypeId.Date32) return new Date32ColumnBuilder(capacity, netType, isDbReader);

        if (typeId == ArrowTypeId.Time64) return new Time64ColumnBuilder(capacity);
        if (typeId == ArrowTypeId.Duration) return new DurationColumnBuilder(capacity);

        // 128-bit integers and BigIntegers, then decimals
        if (WideIntegers.KindOf(field) is { } kind) return new WideIntegerColumnBuilder(field.Name, kind == WideIntegers.Unsigned, capacity);
        if (typeId == ArrowTypeId.Decimal128) return new DecimalColumnBuilder(field.Name, (Decimal128Type)field.DataType, capacity);

        if (typeId == ArrowTypeId.List || typeId == ArrowTypeId.LargeList ||
            typeId == ArrowTypeId.Struct || typeId == ArrowTypeId.FixedSizeList ||
            typeId == ArrowTypeId.Map ||
            typeId == ArrowTypeId.Dictionary ||
            typeId == ArrowTypeId.Union)
        {
            return new ComplexTypeColumnBuilder(capacity, netType);
        }
        if (netType != typeof(string) && !netType.IsValueType && netType != typeof(byte[]))
        {
            return new ComplexTypeColumnBuilder(capacity, netType);
        }

        // =====================================
        // Binary
        // =====================================
        if (typeId == ArrowTypeId.Binary ||
            typeId == ArrowTypeId.LargeBinary ||
            typeId == ArrowTypeId.BinaryView)
        {
            return new BinaryColumnBuilder(capacity, netType, isDbReader);
        }
        if (typeId == ArrowTypeId.FixedSizedBinary)
        {
            return new FixedSizeBinaryColumnBuilder((FixedSizeBinaryType)field.DataType, capacity, netType, isDbReader);
        }

        // Fallback
        return new FallbackColumnBuilder(capacity);
    }
}

// ==================================================================================
// Concrete Implementations
// ==================================================================================

internal sealed class ConcreteFixedSizeBinaryBuilder(FixedSizeBinaryType type) :
    FixedSizeBinaryArray.BuilderBase<FixedSizeBinaryArray, ConcreteFixedSizeBinaryBuilder>(type, type.ByteWidth)
{

    protected override FixedSizeBinaryArray Build(ArrayData data)
    {
        return new FixedSizeBinaryArray(data);
    }
}

internal sealed class FixedSizeBinaryColumnBuilder : ColumnBuilder
{
    private readonly ConcreteFixedSizeBinaryBuilder _builder;
    private readonly int _byteWidth;

    private readonly bool _isGuidFastPath;
    private readonly bool _isByteArrayFastPath;

    public FixedSizeBinaryColumnBuilder(FixedSizeBinaryType type, int capacity, Type netType, bool isDbReader)
    {
        _builder = new ConcreteFixedSizeBinaryBuilder(type);
        _builder.Reserve(capacity);
        _byteWidth = type.ByteWidth;

        _isGuidFastPath = isDbReader && _byteWidth == 16 && netType == typeof(Guid);

        _isByteArrayFastPath = isDbReader && netType == typeof(byte[]);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            _builder.AppendNull();
            return;
        }

        if (_isGuidFastPath)
        {
            Guid guid = ((DbDataReader)reader).GetGuid(ordinal);

            Span<byte> guidBytes = stackalloc byte[16];
            guid.TryWriteBytes(guidBytes);

            _builder.Append(guidBytes);
            return;
        }

        if (_isByteArrayFastPath)
        {
            _builder.Append(((DbDataReader)reader).GetFieldValue<byte[]>(ordinal));
            return;
        }

        AddObject(reader.GetValue(ordinal));
    }

    public override void AddObject(object? v)
    {
        if (v == null || v == DBNull.Value)
        {
            _builder.AppendNull();
        }
        else if (v is Guid guid)
        {
            Span<byte> guidBytes = stackalloc byte[16];
            guid.TryWriteBytes(guidBytes);
            _builder.Append(guidBytes);
        }
        else if (v is byte[] bytes)
        {
            if (bytes.Length != _byteWidth)
            {
                throw new ArgumentException($"FixedSizeBinary expected {_byteWidth} bytes, but got {bytes.Length} bytes.");
            }
            _builder.Append(bytes);
        }
        else
        {
            _builder.Append((byte[])v);
        }
    }

    public override IArrowArray Build()
    {
        var arr = _builder.Build(PooledArrowAllocator.Instance);
        _builder.Clear();
        return arr;
    }
}
internal sealed class BinaryColumnBuilder : ColumnBuilder
{
    private readonly BinaryViewArray.Builder _builder = new();

    private readonly bool _isGuidFastPath;
    private readonly bool _isByteArrayFastPath;

    public BinaryColumnBuilder(int capacity, Type netType, bool isDbReader)
    {
        _builder.Reserve(capacity);

        _isGuidFastPath = isDbReader && netType == typeof(Guid);
        _isByteArrayFastPath = isDbReader && netType == typeof(byte[]);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            _builder.AppendNull();
            return;
        }

        // Guid Zero Allocation
        if (_isGuidFastPath)
        {
            Guid guid = ((DbDataReader)reader).GetGuid(ordinal);
            Span<byte> guidBytes = stackalloc byte[16];
            guid.TryWriteBytes(guidBytes);

            _builder.Append(guidBytes);
            return;
        }

        // byte[]
        if (_isByteArrayFastPath)
        {
            _builder.Append(((DbDataReader)reader).GetFieldValue<byte[]>(ordinal));
            return;
        }

        AddObject(reader.GetValue(ordinal));
    }

    public override void AddObject(object? v)
    {
        if (v == null || v == DBNull.Value)
        {
            _builder.AppendNull();
        }
        else if (v is Guid guid)
        {
            Span<byte> guidBytes = stackalloc byte[16];
            guid.TryWriteBytes(guidBytes);
            _builder.Append(guidBytes);
        }
        else if (v is byte[] bytes)
        {
            _builder.Append(bytes);
        }
        else
        {
            _builder.Append((byte[])v);
        }
    }

    public override IArrowArray Build()
    {
        var arr = _builder.Build(PooledArrowAllocator.Instance);
        _builder.Clear();
        return arr;
    }
}

internal sealed class Int8ColumnBuilder : ColumnBuilder
{
    private readonly Int8Array.Builder _builder = new();

    private readonly bool _useFastPath;

    public Int8ColumnBuilder(int capacity, Type netType, bool isDbReader)
    {
        _builder.Reserve(capacity);

        _useFastPath = isDbReader && netType == typeof(sbyte);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            _builder.AppendNull();
            return;
        }

        if (_useFastPath)
        {
            _builder.Append(((DbDataReader)reader).GetFieldValue<sbyte>(ordinal));
        }
        else
        {
            _builder.Append(Convert.ToSByte(reader.GetValue(ordinal)));
        }
    }
    public override void AddObject(object? v)
    {
        if (v == null) _builder.AppendNull();
        else _builder.Append(Convert.ToSByte(v));
    }

    public override IArrowArray Build()
    {
        var arr = _builder.Build(PooledArrowAllocator.Instance);
        _builder.Clear();
        return arr;
    }
}

internal sealed class Int16ColumnBuilder : ColumnBuilder
{
    private readonly Int16Array.Builder _builder = new();
    private readonly bool _useFastPath;

    public Int16ColumnBuilder(int capacity, Type netType, bool isDbReader)
    {
        _builder.Reserve(capacity);

        _useFastPath = isDbReader && netType == typeof(short);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            _builder.AppendNull();
            return;
        }

        if (_useFastPath)
        {
            _builder.Append(((DbDataReader)reader).GetFieldValue<short>(ordinal));
        }
        else
        {
            _builder.Append(Convert.ToInt16(reader.GetValue(ordinal)));
        }
    }
    public override void AddObject(object? v) { if (v == null) _builder.AppendNull(); else _builder.Append(Convert.ToInt16(v)); }
    public override IArrowArray Build() { var arr = _builder.Build(PooledArrowAllocator.Instance); _builder.Clear(); return arr; }
}


internal sealed class UInt8ColumnBuilder : ColumnBuilder
{
    private readonly UInt8Array.Builder _builder = new();
    public UInt8ColumnBuilder(int capacity) { _builder.Reserve(capacity); }

    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal)) _builder.AppendNull();
        else _builder.Append(reader.GetByte(ordinal));
    }

    public override void AddObject(object? v) { if (v == null) _builder.AppendNull(); else _builder.Append(Convert.ToByte(v)); }
    public override IArrowArray Build() { var arr = _builder.Build(PooledArrowAllocator.Instance); _builder.Clear(); return arr; }
}


internal sealed class UInt16ColumnBuilder : ColumnBuilder
{
    private readonly UInt16Array.Builder _builder = new();
    private readonly bool _useFastPath;

    public UInt16ColumnBuilder(int capacity, Type netType, bool isDbReader)
    {
        _builder.Reserve(capacity);

        _useFastPath = isDbReader && netType == typeof(ushort);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            _builder.AppendNull();
            return;
        }

        if (_useFastPath)
        {
            _builder.Append(((DbDataReader)reader).GetFieldValue<UInt16>(ordinal));
        }
        else
        {
            _builder.Append(Convert.ToUInt16(reader.GetValue(ordinal)));
        }
    }

    public override void AddObject(object? v) { if (v == null) _builder.AppendNull(); else _builder.Append(Convert.ToUInt16(v)); }
    public override IArrowArray Build() { var arr = _builder.Build(PooledArrowAllocator.Instance); _builder.Clear(); return arr; }
}

internal sealed class UInt32ColumnBuilder : ColumnBuilder
{
    private readonly UInt32Array.Builder _builder = new();
    private readonly bool _useFastPath;

    public UInt32ColumnBuilder(int capacity, Type netType, bool isDbReader)
    {
        _builder.Reserve(capacity);

        _useFastPath = isDbReader && netType == typeof(uint);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            _builder.AppendNull();
            return;
        }

        if (_useFastPath)
        {
            _builder.Append(((DbDataReader)reader).GetFieldValue<uint>(ordinal));
        }
        else
        {
            _builder.Append(Convert.ToUInt32(reader.GetValue(ordinal)));
        }
    }

    public override void AddObject(object? v) { if (v == null) _builder.AppendNull(); else _builder.Append(Convert.ToUInt32(v)); }
    public override IArrowArray Build() { var arr = _builder.Build(PooledArrowAllocator.Instance); _builder.Clear(); return arr; }
}

internal sealed class UInt64ColumnBuilder : ColumnBuilder
{
    private readonly UInt64Array.Builder _builder = new();
   private readonly bool _useFastPath;

    public UInt64ColumnBuilder(int capacity, Type netType, bool isDbReader)
    {
        _builder.Reserve(capacity);

        _useFastPath = isDbReader && netType == typeof(ulong);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            _builder.AppendNull();
            return;
        }

        if (_useFastPath)
        {
            _builder.Append(((DbDataReader)reader).GetFieldValue<ulong>(ordinal));
        }
        else
        {
            _builder.Append(Convert.ToUInt64(reader.GetValue(ordinal)));
        }
    }

    public override void AddObject(object? v) { if (v == null) _builder.AppendNull(); else _builder.Append(Convert.ToUInt64(v)); }
    public override IArrowArray Build() { var arr = _builder.Build(PooledArrowAllocator.Instance); _builder.Clear(); return arr; }
}
internal sealed class Int32ColumnBuilder : ColumnBuilder
{
    public Int32ColumnBuilder(int capacity) { _builder.Reserve(capacity); }
    public override void AddObject(object? v) { if (v == null) _builder.AppendNull(); else _builder.Append((int)v); }
    private readonly Int32Array.Builder _builder = new();
    public override void Add(IDataReader reader, int ordinal) {
        if (reader.IsDBNull(ordinal)) _builder.AppendNull();
        else _builder.Append(reader.GetInt32(ordinal));
    }
    public override IArrowArray Build() { var arr = _builder.Build(PooledArrowAllocator.Instance); _builder.Clear(); return arr; }
}

internal sealed class Int64ColumnBuilder : ColumnBuilder
{
    public Int64ColumnBuilder(int capacity) { _builder.Reserve(capacity); }
    public override void AddObject(object? v) { if (v == null) _builder.AppendNull(); else _builder.Append((long)v); }
    private readonly Int64Array.Builder _builder = new();
    public override void Add(IDataReader reader, int ordinal) {
        if (reader.IsDBNull(ordinal)) _builder.AppendNull();
        else _builder.Append(reader.GetInt64(ordinal));
    }
    public override IArrowArray Build() { var arr = _builder.Build(PooledArrowAllocator.Instance); _builder.Clear(); return arr; }
}

internal sealed class DoubleColumnBuilder : ColumnBuilder
{
    public DoubleColumnBuilder(int capacity) { _builder.Reserve(capacity); }
    public override void AddObject(object? v) { if (v == null) _builder.AppendNull(); else _builder.Append((double)v); }
    private readonly DoubleArray.Builder _builder = new();
    public override void Add(IDataReader reader, int ordinal) {
        if (reader.IsDBNull(ordinal)) _builder.AppendNull();
        else _builder.Append(reader.GetDouble(ordinal));
    }
    public override IArrowArray Build() { var arr = _builder.Build(PooledArrowAllocator.Instance); _builder.Clear(); return arr; }
}
internal sealed class HalfFloatColumnBuilder : ColumnBuilder
{
    private readonly HalfFloatArray.Builder _builder = new();

    public HalfFloatColumnBuilder(int capacity)
    {
        _builder.Reserve(capacity);
    }

    public override void AddObject(object? v)
    {
        if (v == null || v == DBNull.Value)
        {
            _builder.AppendNull();
        }
        else
        {
            if (v is float f)
            {
                _builder.Append((Half)f);
            }
            else if (v is double d)
            {
                _builder.Append((Half)d);
            }
            else if (v is Half h)
            {
                _builder.Append(h);
            }
            else
            {
                try
                {
                    _builder.Append((Half)Convert.ChangeType(v, typeof(float)));
                }
                catch
                {
                    throw new InvalidCastException($"Cannot convert value of type {v.GetType()} to System.Half.");
                }
            }
        }
    }

    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            _builder.AppendNull();
        }
        else
        {
            _builder.Append((Half)reader.GetFloat(ordinal));
        }
    }

    public override IArrowArray Build()
    {
        var arr = _builder.Build(PooledArrowAllocator.Instance);
        _builder.Clear();
        return arr;
    }
}
internal sealed class FloatColumnBuilder : ColumnBuilder
{
    public FloatColumnBuilder(int capacity) { _builder.Reserve(capacity); }
    public override void AddObject(object? v) { if (v == null) _builder.AppendNull(); else _builder.Append((float)v); }
    private readonly FloatArray.Builder _builder = new();
    public override void Add(IDataReader reader, int ordinal) {
        if (reader.IsDBNull(ordinal)) _builder.AppendNull();
        else _builder.Append(reader.GetFloat(ordinal));
    }
    public override IArrowArray Build() { var arr = _builder.Build(PooledArrowAllocator.Instance); _builder.Clear(); return arr; }
}

internal sealed class BooleanColumnBuilder : ColumnBuilder
{
    public BooleanColumnBuilder(int capacity) { _builder.Reserve(capacity); }
    public override void AddObject(object? v) { if (v == null) _builder.AppendNull(); else _builder.Append((bool)v); }
    private readonly BooleanArray.Builder _builder = new();
    public override void Add(IDataReader reader, int ordinal) {
        if (reader.IsDBNull(ordinal)) _builder.AppendNull();
        else _builder.Append(reader.GetBoolean(ordinal));
    }
    public override IArrowArray Build() { var arr = _builder.Build(PooledArrowAllocator.Instance); _builder.Clear(); return arr; }
}

internal sealed class DecimalColumnBuilder : ColumnBuilder
{
    private readonly string _name;
    private readonly Decimal128Type _type;
    private readonly UInt128 _limit;
    private readonly Decimal128Array.Builder _builder;

    public DecimalColumnBuilder(string name, Decimal128Type type, int capacity)
    {
        _name = name;
        _type = type;
        _limit = DecimalScaling.Limit(type.Precision);
        _builder = new Decimal128Array.Builder(type);
        _builder.Reserve(capacity);
    }

    public override void AddObject(object? v) { if (v == null) _builder.AppendNull(); else Append((decimal)v); }

    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal)) _builder.AppendNull();
        else Append(reader.GetDecimal(ordinal));
    }

    private void Append(decimal value)
    {
        if (!DecimalScaling.TryScale(value, _type.Scale, _limit, out Int128 scaled))
            throw new OverflowException($"Column '{_name}': the decimal {value.ToString(CultureInfo.InvariantCulture)} does not fit decimal({_type.Precision}, {_type.Scale}) exactly.");
        Span<byte> bytes = stackalloc byte[16];
        BinaryPrimitives.WriteInt128LittleEndian(bytes, scaled);
        _builder.Append(bytes);
    }

    public override IArrowArray Build() { var arr = _builder.Build(PooledArrowAllocator.Instance); _builder.Clear(); return arr; }
}

/// <summary>
/// <see cref="BigInteger"/>, <see cref="Int128"/> and <see cref="UInt128"/> values (DuckDB's HUGEINT, the type of its
/// integer sums, is read as a BigInteger) as a 128-bit integer column (<see cref="WideIntegers"/>).
/// </summary>
internal sealed class WideIntegerColumnBuilder : ColumnBuilder
{
    private readonly string _name;
    private readonly bool _unsigned;
    private readonly Decimal128Array.Builder _builder = new(WideIntegers.Type);

    public WideIntegerColumnBuilder(string name, bool unsigned, int capacity)
    {
        _name = name;
        _unsigned = unsigned;
        _builder.Reserve(capacity);
    }

    public override void Add(IDataReader reader, int ordinal) => AddObject(reader.IsDBNull(ordinal) ? null : reader.GetValue(ordinal));

    public override void AddObject(object? v)
    {
        if (v is null)
        {
            _builder.AppendNull();
            return;
        }
        Int128 value = v switch
        {
            BigInteger big => Fit(big),
            Int128 signed => signed,
            UInt128 bits => _unsigned ? UInt128Bits.Convert(bits) : Fit(bits),
            _ => throw new InvalidCastException($"Column '{_name}' holds 128-bit integers; a {v.GetType().Name} was given."),
        };
        Span<byte> bytes = stackalloc byte[16];
        BinaryPrimitives.WriteInt128LittleEndian(bytes, value);
        _builder.Append(bytes);
    }

    private Int128 Fit(BigInteger value)
    {
        try { return BigIntegerToInt128.Convert(value); }
        catch (OverflowException e) { throw new OverflowException($"Column '{_name}': {e.Message}", e); }
    }

    public override IArrowArray Build() { var arr = _builder.Build(PooledArrowAllocator.Instance); _builder.Clear(); return arr; }
}

internal sealed class StringViewColumnBuilder : ColumnBuilder
{
    public StringViewColumnBuilder(int capacity) { _builder.Reserve(capacity); }
    public override void AddObject(object? v) { if (v == null) _builder.AppendNull(); else _builder.Append((string)v); }
    private readonly StringViewArray.Builder _builder = new();

    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
            _builder.AppendNull();
        else
            _builder.Append(reader.GetString(ordinal));
    }

    public override IArrowArray Build() { var arr = _builder.Build(PooledArrowAllocator.Instance); _builder.Clear(); return arr; }
}

// ------------------------------------------------------------------------
// Date & Time
// ------------------------------------------------------------------------

internal sealed class Date32ColumnBuilder : ColumnBuilder
{
    private readonly Date32Array.Builder _builder = new();

    private readonly bool _isDateOnlyFastPath;
    private readonly bool _isDateTimeFastPath;

    public Date32ColumnBuilder(int capacity, Type netType, bool isDbReader)
    {
        _builder.Reserve(capacity);

        _isDateOnlyFastPath = isDbReader && netType == typeof(DateOnly);

        _isDateTimeFastPath = netType == typeof(DateTime);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            _builder.AppendNull();
            return;
        }

        if (_isDateOnlyFastPath)
        {
            var date = ((DbDataReader)reader).GetFieldValue<DateOnly>(ordinal);
            _builder.Append(date.ToDateTime(TimeOnly.MinValue));
            return;
        }

        if (_isDateTimeFastPath)
        {
            _builder.Append(reader.GetDateTime(ordinal));
            return;
        }

        var val = reader.GetValue(ordinal);
        if (val is DateOnly d)
        {
            _builder.Append(d.ToDateTime(TimeOnly.MinValue));
        }
        else if (val is DateTime dt)
        {
            _builder.Append(dt);
        }
        else
        {
            var convertedDt = Convert.ToDateTime(val);
            _builder.Append(convertedDt);
        }
    }

    public override void AddObject(object? v)
    {
        if (v == null || v == DBNull.Value)
        {
            _builder.AppendNull();
            return;
        }

        if (v is DateOnly d) _builder.Append(d.ToDateTime(TimeOnly.MinValue));
        else if (v is DateTime dt) _builder.Append(dt);
        else _builder.Append(Convert.ToDateTime(v));
    }

    public override IArrowArray Build()
    {
        var arr = _builder.Build(PooledArrowAllocator.Instance);
        _builder.Clear();
        return arr;
    }
}
internal sealed class TimestampColumnBuilder : ColumnBuilder
{
    public TimestampColumnBuilder(TimestampType type, int capacity) {
        _builder = new TimestampArray.Builder(type);
        _ticksPerUnit = EpochUnits.TicksPerUnit(type.Unit);
        _builder.Reserve(capacity);
    }
    public override void AddObject(object? v)
    {
        if (v == null)
        {
            _builder.AppendNull();
        }
        else
        {
            DateTime dt;
            if (v is DateTime d)
            {
                dt = d;
            }
            else if (v is DateTimeOffset dto)
            {
                dt = dto.DateTime;
            }
            else
            {
                dt = Convert.ToDateTime(v);
            }

            // Floored to the unit: the builder cuts toward zero (see EpochUnits).
            _builder.Append(new DateTimeOffset(EpochUnits.FloorTicks(dt.Ticks, _ticksPerUnit), TimeSpan.Zero));
        }
    }
    private readonly TimestampArray.Builder _builder = new();
    private readonly long _ticksPerUnit = TimeSpan.TicksPerMicrosecond;
    public TimestampColumnBuilder(TimestampType type)
    {
        _builder = new TimestampArray.Builder(type);
        _ticksPerUnit = EpochUnits.TicksPerUnit(type.Unit);
    }
    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            _builder.AppendNull();
        }
        else
        {
            var dt = reader.GetDateTime(ordinal);

            // Floored to the unit: the builder cuts toward zero (see EpochUnits).
            _builder.Append(new DateTimeOffset(EpochUnits.FloorTicks(dt.Ticks, _ticksPerUnit), TimeSpan.Zero));
        }
    }

    public override IArrowArray Build() { var arr = _builder.Build(PooledArrowAllocator.Instance); _builder.Clear(); return arr; }
}

internal sealed class Time64ColumnBuilder : ColumnBuilder
{
    private readonly Time64Array.Builder _builder;
    public Time64ColumnBuilder(int capacity) { _builder = new Time64Array.Builder(TimeUnit.Nanosecond); _builder.Reserve(capacity); }
    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal)) { _builder.AppendNull(); return; }
        var val = reader.GetValue(ordinal);
        AddObject(val);
    }
    public override void AddObject(object? v)
    {
        if (v == null || v == DBNull.Value)
        {
            _builder.AppendNull();
            return;
        }


        long arrowTimeValue;

        if (v is TimeOnly timeOnly)
        {
            arrowTimeValue = timeOnly.Ticks * 100;
        }
        else
        {
            arrowTimeValue = Convert.ToInt64(v);
        }

        _builder.Append(arrowTimeValue);
    }
    public override IArrowArray Build() { var arr = _builder.Build(PooledArrowAllocator.Instance); _builder.Clear(); return arr; }
}

internal sealed class DurationColumnBuilder : ColumnBuilder
{
    private readonly DurationArray.Builder _builder;

    public DurationColumnBuilder(int capacity)
    {
        _builder = new DurationArray.Builder(DurationType.Microsecond);
        _builder.Reserve(capacity);
    }

    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal)) { _builder.AppendNull(); return; }
        var val = reader.GetValue(ordinal);
        AddObject(val);
    }

    public override void AddObject(object? v)
    {
        if (v == null || v == DBNull.Value)
        {
            _builder.AppendNull();
            return;
        }

        long arrowDurationValue;

        if (v is TimeSpan timeSpan)
        {
            arrowDurationValue = timeSpan.Ticks / 10;
        }
        else
        {
            arrowDurationValue = Convert.ToInt64(v);
        }

        _builder.Append(arrowDurationValue);
    }

    public override IArrowArray Build()
    {
        var arr = _builder.Build(PooledArrowAllocator.Instance);
        _builder.Clear();
        return arr;
    }
}

internal sealed class ComplexTypeColumnBuilder(int capacity, Type declaredType) : ColumnBuilder
{
    private readonly List<object?> _buffer = new(capacity);

    private Type? _cachedRuntimeType;
    private Func<List<object?>, IArrowArray>? _fastBuildDelegate;

    public override void AddObject(object? v)
    {
        _buffer.Add(v);
    }

    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            _buffer.Add(null);
        }
        else
        {
            var val = reader.GetValue(ordinal);
            _buffer.Add(val);
        }
    }

    public override IArrowArray Build()
    {
        // Without a value to tell the type, the declared one does, so that a batch of nulls is of the column's type.
        Type declared = ClrTypeHelper.UnwrapCoreType(declaredType);
        Type? runtimeType = _buffer.FirstOrDefault(x => x != null)?.GetType()
            ?? (declared.IsInterface || declared.IsAbstract || declared == typeof(object) ? null : declared);
        if (runtimeType is null)
        {
            var nullArray = new NullArray(_buffer.Count);
            _buffer.Clear();
            return nullArray;
        }

        if (_fastBuildDelegate == null || _cachedRuntimeType != runtimeType)
        {
            _cachedRuntimeType = runtimeType;
            _fastBuildDelegate = CreateFastBuildDelegate(runtimeType);
        }

        try
        {
            var array = _fastBuildDelegate(_buffer);
            _buffer.Clear();
            return array;
        }
        catch(Exception ex)
        {
            var innerMsg = ex.InnerException?.Message ?? ex.Message;
            throw new InvalidOperationException($"[DbToArrowStream] Failed to build complex array for type '{runtimeType.Name}'. Error: {innerMsg}", ex);
        }
    }

    private static Func<List<object?>, IArrowArray> CreateFastBuildDelegate([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] Type elementType) =>
        typeof(ComplexTypeColumnBuilder).GetMethod(nameof(BuildColumn), BindingFlags.NonPublic | BindingFlags.Static)!
            .MakeGenericMethod(elementType).CreateDelegate<Func<List<object?>, IArrowArray>>();

    /// <summary>The values (of <typeparamref name="T"/>, or null) as one array built in native memory (Sazanami's column builder).</summary>
    private static IArrowArray BuildColumn<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(List<object?> values)
    {
        using var builder = new ArrowColumnBuilder<T>();
        foreach (object? value in values)
        {
            if (value is null) builder.AppendNull();
            else builder.Append((T)value);
        }
        return builder.ExportArray();
    }
}
// ------------------------------------------------------------------------
// Fallback
// ------------------------------------------------------------------------

internal sealed class FallbackColumnBuilder : ColumnBuilder
{
    private readonly StringViewArray.Builder _builder = new();

    public FallbackColumnBuilder(int capacity)
    {
        _builder.Reserve(capacity);
    }

    public override void Add(IDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            _builder.AppendNull();
        }
        else
        {
            var val = reader.GetValue(ordinal);
            _builder.Append(val?.ToString());
        }
    }

    public override void AddObject(object? v)
    {
        if (v == null) _builder.AppendNull();
        else _builder.Append(v.ToString());
    }

    public override IArrowArray Build()
    {
        var arr = _builder.Build(PooledArrowAllocator.Instance);
        _builder.Clear();
        return arr;
    }
}
