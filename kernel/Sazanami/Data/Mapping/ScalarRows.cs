using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Numerics;
using Apache.Arrow;
using Kaminari.Sazanami.Data.Generated;
using Kaminari.Sazanami.Geo;
using Kaminari.Sazanami.Variants;

namespace Kaminari.Sazanami.Data.Mapping;

/// <summary>Rows that are one value each (a number, a text, a date), or null: read from the first column by the calls of their type, without code compiled here.</summary>
internal static class ScalarRows
{
    private static readonly FrozenDictionary<Type, OneValue> Types = ((OneValue[])
    [
        .. Of<sbyte>(), .. Of<short>(), .. Of<int>(), .. Of<long>(), .. Of<byte>(), .. Of<ushort>(), .. Of<uint>(), .. Of<ulong>(),
        .. Of<Half>(), .. Of<float>(), .. Of<double>(), .. Of<decimal>(), .. Of<bool>(), .. Of<char>(),
        .. Of<DateTime>(), .. Of<DateTimeOffset>(), .. Of<DateOnly>(), .. Of<TimeOnly>(), .. Of<TimeSpan>(), .. Of<Guid>(),
        .. Of<Int128>(), .. Of<UInt128>(), .. Of<BigInteger>(),
        new OneValue<string>(FrameRows.Scalar<string>(), static reader => reader.Get<string>(0)), new OneValue<byte[]>(FrameRows.Scalar<byte[]>(), static reader => reader.Get<byte[]>(0)),
    ]).ToFrozenDictionary(static one => one.Type);

    // Those of generated code: enums, collections.
    private static readonly ConcurrentDictionary<Type, OneValue> Added = [];

    public static void Add(OneValue one) => Added[one.Type] = one;

    private static OneValue[] Of<T>() where T : struct =>
        [new OneValue<T>(FrameRows.Scalar<T>(), static reader => reader.Get<T>(0)), new OneValue<T?>(FrameRows.Nullable(FrameRows.Scalar<T>()), static reader => reader.GetNullable<T>(0))];

    /// <summary>The mapper of rows that are values of <typeparamref name="T"/>; null for any other type, and where there is no column.</summary>
    public static CompiledArrowRowMapper<T>? TryBuild<T>(Schema schema, NullFolding folding) =>
        schema.FieldsList.Count > 0 && (Types.GetValueOrDefault(typeof(T)) ?? Added.GetValueOrDefault(typeof(T))) is OneValue<T> one ? one.Build(schema.GetFieldByIndex(0), folding != NullFolding.None) : null;
}

internal abstract class OneValue(Type type)
{
    public Type Type => type;
}

/// <param name="value">How the value is read.</param>
/// <param name="read">Reads it from the one member.</param>
internal sealed class OneValue<T>(RowValue<T> value, Func<RowReader, T> read) : OneValue(typeof(T))
{
    public CompiledArrowRowMapper<T> Build(Field field, bool foldNulls)
    {
        ReadMember names = new(field.Name, field.Name);
        return new([() => value.AsMember(value.Open(field, foldNulls)).ReadsMember(names)], [0], (accessors, row) => read(new RowReader(accessors, row))) { Read = read };
    }
}
