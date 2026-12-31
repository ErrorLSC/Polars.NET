using System.Buffers.Binary;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Filters;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using TimeUnit = Apache.Arrow.Types.TimeUnit;

namespace Seseragi.Files.Tests;

/// <summary>
/// Samidare's <c>FilterLowering</c> against <see cref="IrEvaluator"/>: random IR filters over columns of every type the
/// readers produce, with literals of other kinds, finer units, between stored values and outside the columns' ranges.
/// An exact lowering selects exactly the rows the filter keeps; one with dropped conjuncts at least those.
/// </summary>
public class FilterLoweringTests
{
    /// <summary>
    /// A column: its type, model values (the CLR values IR literals hold), their stored form, literals of its domain
    /// (lowered exactly) and literals of other kinds the evaluator still compares (lowering drops their conjunct).
    /// </summary>
    private sealed record Spec(string Name, IArrowType Type, object[] Pool, Func<object, object> Store, object[] Literals, object[] Foreign);

    private static readonly long EpochTicks = DateTime.UnixEpoch.Ticks;
    private static readonly int EpochDay = DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber;

    private static long Units(long ticks, TimeUnit unit) => unit switch
    {
        TimeUnit.Second => ticks / TimeSpan.TicksPerSecond,
        TimeUnit.Millisecond => ticks / TimeSpan.TicksPerMillisecond,
        TimeUnit.Microsecond => ticks / 10,
        _ => ticks * 100,
    };

    private static object Same(object v) => v;

    private static object[] Of<T>(params T[] values) => [.. values.Select(v => (object)v!)];

    private static readonly DateTime T0 = new(2024, 3, 1, 12, 30, 15, DateTimeKind.Unspecified);
    private static readonly DateTimeOffset O0 = new(2024, 3, 1, 12, 30, 15, TimeSpan.Zero);

    private static readonly object[] Floats = Of(double.NaN, double.NegativeInfinity, -1.5, -0.0, 0.0, 1.0, 2.5, double.PositiveInfinity);
    private static readonly object[] Strings = Of("", "a", "ab", "abc", "Banana", "apple", "äpfel", "abcdefghijkl", "abcdefghijklm", "abcdXXXXXXXXXXXXXXXX");

    private static readonly Spec[] Specs =
    [
        new("i8", Int8Type.Default, Of<sbyte>(sbyte.MinValue, -3, 0, 1, 2, 5, sbyte.MaxValue), v => (long)(sbyte)v,
            Of<object>(-3, 0, 2, 5, 1000, -1000, 127, 2.5, -0.5, 2.5m, 3m, long.MaxValue, ulong.MaxValue, (sbyte)1, (short)-128),
            Of<object>(double.NaN, 1e40)),
        new("u8", UInt8Type.Default, Of<byte>(0, 1, 2, 254, byte.MaxValue), v => (long)(byte)v,
            Of<object>(-1, 0, 2, 254, 255, 256, 254.5, 255.5, (byte)1), []),
        new("u16", UInt16Type.Default, Of<ushort>(0, 1, 2, 40000, ushort.MaxValue), v => (long)(ushort)v,
            Of<object>(-1, 0, 2, 40000, 70000, 1.5, 65535.5, (ushort)1, 2m), Of<object>(double.PositiveInfinity)),
        new("i32", Int32Type.Default, Of(int.MinValue, -3, 0, 1, 2, 70000, int.MaxValue), v => (long)(int)v,
            Of<object>(-3, 0, 2, 70000, int.MaxValue, 3_000_000_000L, -2.5, 0.5, 69999.9, 2m), Of<object>(1e40)),
        // Beyond 2^53 a double rounds: 64-bit integers take no floating literal (the engine compares those as doubles).
        new("i64", Int64Type.Default, Of(long.MinValue, -3L, 0L, 1L, 2L, 1L << 40, (1L << 53) + 1, long.MaxValue), v => (long)v,
            Of<object>(long.MinValue, -3L, 2L, (1L << 53) + 1, long.MaxValue, ulong.MaxValue, 9_223_372_036_854_775_808m, -9_223_372_036_854_775_809m, 2.5m),
            Of<object>(double.NaN, 2.5, -0.25, 9_007_199_254_740_992.0)),
        new("u64", UInt64Type.Default, Of(0UL, 1UL, 2UL, (1UL << 53) + 1, 1UL << 63, ulong.MaxValue), v => (ulong)v,
            Of<object>(0UL, 2UL, 1UL << 63, ulong.MaxValue, -1L, 18_446_744_073_709_551_616m), Of<object>(1e40, 1.5, 9_007_199_254_740_992.0)),
        new("f64", DoubleType.Default, Floats, Same,
            Of<object>(double.NaN, -1.5, -0.0, 0.0, 2.5, double.PositiveInfinity, 0.1f, 2, 2.5m, (Half)1, 9_007_199_254_740_992L),
            Of<object>(9_007_199_254_740_993L, 0.30000000000000004m)), // no double is exactly either
        new("f32", FloatType.Default, Floats, v => (float)(double)v,
            Of<object>(double.NaN, -1.5, 0.0, 2.5, 0.1, -0.1, 1e300, -1e300, 0.1f, 2, 2.5m, double.NegativeInfinity),
            Of<object>(0.1m)), // no double is exactly 0.1M (whatever a runtime's decimal(double) says)
        new("f16", HalfFloatType.Default, Floats, v => (Half)(double)v,
            Of<object>(double.NaN, -1.5, 0.0, 2.5, 0.1, 70000.0, -70000.0, (Half)2.5, 3, double.PositiveInfinity), []),
        new("dec", new Decimal128Type(10, 2), Of(-1.00m, 0m, 0.01m, 1.50m, 2.25m, 12345678.99m), v => Int128.Parse(((decimal)v * 100).ToString("0")),
            Of<object>(1.5m, 1.505m, 0.001m, -0.005m, 2, 0, long.MaxValue, 12345678.99m, 99999999.999m), Of<object>(1.5, 0.1)),
        new("flag", BooleanType.Default, Of(true, false), Same, Of<object>(true, false), []),
        new("utf8", StringType.Default, Strings, Same, Of<object>([.. Strings, "b", "abcdXXXXXXXXXXXXXXXY", "zz"]), []),
        new("view", StringViewType.Default, Strings, Same, Of<object>([.. Strings, "b", "abcdefghijklmn"]), []),
        new("dict", new DictionaryType(Int32Type.Default, StringType.Default, false), Strings, Same, Of<object>([.. Strings, "b"]), []),
        new("date32", Date32Type.Default, Of(new DateOnly(1969, 12, 31), new DateOnly(1970, 1, 1), new DateOnly(2024, 2, 29)), v => (long)(((DateOnly)v).DayNumber - EpochDay),
            Of<object>(new DateOnly(1970, 1, 1), new DateOnly(2024, 2, 29), new DateOnly(2024, 3, 1), DateOnly.MaxValue), []),
        new("date64", Date64Type.Default, Of(new DateOnly(1969, 12, 31), new DateOnly(1970, 1, 1), new DateOnly(2024, 2, 29)),
            v => (long)(((DateOnly)v).DayNumber - EpochDay) * 86_400_000L,
            Of<object>(new DateOnly(1970, 1, 1), new DateOnly(2024, 2, 29), DateOnly.MinValue), []),
        new("ts_ms", new TimestampType(TimeUnit.Millisecond, (string?)null), Of(T0, T0.AddMilliseconds(1), T0.AddDays(-20000)),
            v => Units(((DateTime)v).Ticks - EpochTicks, TimeUnit.Millisecond),
            Of<object>(T0, T0.AddTicks(1), T0.AddTicks(-1), T0.AddMilliseconds(1), DateTime.MinValue, DateTime.MaxValue), Of<object>(O0)),
        new("ts_ns_utc", new TimestampType(TimeUnit.Nanosecond, "UTC"), Of(O0, O0.AddTicks(1), O0.AddDays(-20000)),
            v => Units(((DateTimeOffset)v).UtcTicks - EpochTicks, TimeUnit.Nanosecond),
            Of<object>(O0, O0.ToOffset(TimeSpan.FromHours(9)), O0.AddTicks(1), O0.AddTicks(2), DateTimeOffset.MaxValue), Of<object>(T0)),
        new("ts_s", new TimestampType(TimeUnit.Second, (string?)null), Of(T0, T0.AddSeconds(1)), v => Units(((DateTime)v).Ticks - EpochTicks, TimeUnit.Second),
            Of<object>(T0, T0.AddMilliseconds(500), T0.AddSeconds(-1).AddTicks(1)), []),
        new("time32", new Time32Type(TimeUnit.Millisecond), Of(new TimeOnly(0, 0), new TimeOnly(12, 30, 15, 250), new TimeOnly(23, 59, 59, 999)),
            v => Units(((TimeOnly)v).Ticks, TimeUnit.Millisecond),
            Of<object>(new TimeOnly(12, 30, 15, 250), new TimeOnly(12, 30, 15, 250).Add(TimeSpan.FromTicks(1)), TimeOnly.MaxValue), []),
        new("time64", new Time64Type(TimeUnit.Microsecond), Of(new TimeOnly(0, 0), new TimeOnly(1, 2, 3, 4, 5)), v => Units(((TimeOnly)v).Ticks, TimeUnit.Microsecond),
            Of<object>(new TimeOnly(1, 2, 3, 4, 5), new TimeOnly(1, 2, 3, 4, 5).Add(TimeSpan.FromTicks(7)), TimeOnly.MinValue), []),
        new("dur", DurationType.Second, Of(TimeSpan.Zero, TimeSpan.FromSeconds(-90), TimeSpan.FromSeconds(3)), v => Units(((TimeSpan)v).Ticks, TimeUnit.Second),
            Of<object>(TimeSpan.Zero, TimeSpan.FromSeconds(1.5), TimeSpan.FromSeconds(-90), TimeSpan.FromTicks(-1), TimeSpan.MaxValue), []),
    ];

    // A struct column: its field "a" is an Int32 spec, "b" a string spec.
    private static readonly StructType Struct = new([new Field("a", Int32Type.Default, true), new Field("b", StringType.Default, true)]);

    private static LiteralValue Lit(object? v) => v is null ? LiteralValue.NewNull(Kaminari.Samidare.IR.LogicalType.Unknown) : LiteralValue.OfObject(v);

    private static ScalarExpr Col(string name) => ScalarExpr.NewColumn(name);

    private static ScalarExpr Field(string parent, string name) =>
        ScalarExpr.NewFunction(ScalarFunction.StructFieldByName, ListModule.OfSeq([Col(parent), ScalarExpr.NewLiteral(LiteralValue.NewString(name))]),
            Kaminari.Samidare.IR.LogicalType.Unknown);

    private static ScalarExpr Bin(BinaryOp op, ScalarExpr l, ScalarExpr r) => ScalarExpr.NewBinary(op, l, r);

    private static ScalarExpr Not(ScalarExpr e) => ScalarExpr.NewUnary(UnaryOp.Not, e);

    private static readonly BinaryOp[] Comparisons = [BinaryOp.Eq, BinaryOp.NotEq, BinaryOp.Lt, BinaryOp.LtEq, BinaryOp.Gt, BinaryOp.GtEq, BinaryOp.EqMissing, BinaryOp.NotEqMissing];

    // ---------------------------------------------------------------------------------------------------------------
    // Data

    private sealed class Table(Schema schema, RecordBatch batch, Dictionary<string, object?[]> model)
    {
        public Schema Schema { get; } = schema;
        public RecordBatch Batch { get; } = batch;
        public Dictionary<string, object?[]> Model { get; } = model;
        public int Length => Batch.Length;
    }

    private static Table RandomTable(Random random, int length)
    {
        List<Field> fields = [];
        List<IArrowArray> arrays = [];
        Dictionary<string, object?[]> model = [];
        foreach (Spec spec in Specs)
        {
            object?[] values = [.. Enumerable.Range(0, length).Select(_ => random.Next(5) == 0 ? null : spec.Pool[random.Next(spec.Pool.Length)])];
            fields.Add(new Field(spec.Name, spec.Type, true));
            arrays.Add(Build(spec.Type, [.. values.Select(v => v is null ? null : spec.Store(v))]));
            // The model holds the CLR values of the column's type (floating columns in their width: arithmetic is computed there).
            model[spec.Name] = spec.Type switch
            {
                FloatType => [.. values.Select(v => v is null ? null : (object)(float)(double)v)],
                HalfFloatType => [.. values.Select(v => v is null ? null : (object)(Half)(double)v)],
                _ => values,
            };
        }
        // The struct: a null struct has null fields (as the reader gives them).
        bool[] present = [.. Enumerable.Range(0, length).Select(_ => random.Next(6) != 0)];
        object?[] a = [.. Enumerable.Range(0, length).Select(i => present[i] && random.Next(4) != 0 ? (object)random.Next(-3, 4) : null)];
        object?[] b = [.. Enumerable.Range(0, length).Select(i => present[i] && random.Next(4) != 0 ? Strings[random.Next(Strings.Length)] : null)];
        var validity = new byte[(length + 7) / 8];
        for (int i = 0; i < length; i++) if (present[i]) validity[i >> 3] |= (byte)(1 << (i & 7));
        IArrowArray structArray = new StructArray(Struct, length, [Build(Int32Type.Default, [.. a.Select(v => v is null ? null : (object)(long)(int)v)]), Build(StringType.Default, b)],
            new ArrowBuffer(validity), present.Count(p => !p));
        fields.Add(new Field("s", Struct, true));
        arrays.Add(structArray);
        model["s"] = [.. Enumerable.Range(0, length).Select(i => present[i] ? (object)new Dictionary<string, object?> { ["a"] = a[i], ["b"] = b[i] } : null)];
        var schema = new Schema(fields, null);
        return new Table(schema, new RecordBatch(schema, arrays, length), model);
    }

    /// <summary>An array of stored values (long, ulong, double, float, Half, Int128, bool, string; null for null).</summary>
    private static IArrowArray Build(IArrowType type, object?[] stored)
    {
        int n = stored.Length, nulls = stored.Count(v => v is null);
        var validity = new byte[(n + 7) / 8 + 1];
        for (int i = 0; i < n; i++) if (stored[i] is not null) validity[i >> 3] |= (byte)(1 << (i & 7));
        ArrowBuffer valid = new(validity);
        switch (type)
        {
            case StringType:
            {
                var builder = new StringArray.Builder();
                foreach (object? v in stored) { if (v is string s) builder.Append(s); else builder.AppendNull(); }
                return builder.Build();
            }
            case StringViewType:
            {
                var builder = new StringViewArray.Builder();
                foreach (object? v in stored) { if (v is string s) builder.Append(s); else builder.AppendNull(); }
                return builder.Build();
            }
            case DictionaryType d:
            {
                string[] entries = [.. stored.OfType<string>().Distinct()];
                IArrowArray dictionary = Build(d.ValueType, entries);
                int[] indices = [.. stored.Select(v => v is string s ? System.Array.IndexOf(entries, s) : 0)];
                var data = new ArrayData(d, n, nulls, 0, [valid, new ArrowBuffer(System.Runtime.InteropServices.MemoryMarshal.AsBytes(indices.AsSpan()).ToArray())], [], dictionary.Data);
                return ArrowArrayFactory.BuildArray(data);
            }
            case BooleanType:
            {
                var bits = new byte[(n + 7) / 8 + 1];
                for (int i = 0; i < n; i++) if (stored[i] is true) bits[i >> 3] |= (byte)(1 << (i & 7));
                return ArrowArrayFactory.BuildArray(new ArrayData(type, n, nulls, 0, [valid, new ArrowBuffer(bits)]));
            }
            default:
            {
                int width = ((FixedWidthType)type).BitWidth / 8;
                var bytes = new byte[n * width];
                Span<byte> all = stackalloc byte[8];
                for (int i = 0; i < n; i++)
                {
                    Span<byte> slot = bytes.AsSpan(i * width, width);
                    switch (stored[i])
                    {
                        case null: break;
                        case double d: BinaryPrimitives.WriteDoubleLittleEndian(slot, d); break;
                        case float f: BinaryPrimitives.WriteSingleLittleEndian(slot, f); break;
                        case Half h: BinaryPrimitives.WriteHalfLittleEndian(slot, h); break;
                        case Int128 x: BinaryPrimitives.WriteInt128LittleEndian(slot, x); break;
                        case ulong u: BinaryPrimitives.WriteUInt64LittleEndian(slot, u); break;
                        case long l:
                            BinaryPrimitives.WriteInt64LittleEndian(all, l);
                            all[..width].CopyTo(slot);
                            break;
                        default: throw new NotSupportedException(stored[i]!.GetType().Name);
                    }
                }
                return ArrowArrayFactory.BuildArray(new ArrayData(type, n, nulls, 0, [valid, new ArrowBuffer(bytes)]));
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Random filters

    /// <summary>A random operand of a spec: the column, a widening cast of it, or (for "s") a struct field.</summary>
    private static (ScalarExpr Operand, Spec Spec) RandomOperand(Random random)
    {
        if (random.Next(10) == 0)
        {
            bool a = random.Next(2) == 0;
            return (Field("s", a ? "a" : "b"), a ? Specs.Single(s => s.Name == "i32") : Specs.Single(s => s.Name == "utf8"));
        }
        Spec spec = Specs[random.Next(Specs.Length)];
        ScalarExpr column = Col(spec.Name);
        if (random.Next(4) == 0)
        {
            IArrowType? wider = spec.Type switch
            {
                Int8Type or Int32Type => Int64Type.Default,
                FloatType => DoubleType.Default,
                UInt16Type => UInt32Type.Default,
                StringType => StringViewType.Default, // (another layout: compared by the same bytes)
                _ => null,
            };
            if (wider is not null) column = ScalarExpr.NewCast(column, Kaminari.Samidare.IR.LogicalType.NewArrow(wider), false);
        }
        return (column, spec);
    }

    /// <summary>A random predicate; <paramref name="supported"/> turns false when it holds a piece lowering drops.</summary>
    private static ScalarExpr RandomPredicate(Random random, int depth, ref bool supported)
    {
        if (depth > 0 && random.Next(3) == 0)
        {
            switch (random.Next(5))
            {
                case 0: return Bin(BinaryOp.And, RandomPredicate(random, depth - 1, ref supported), RandomPredicate(random, depth - 1, ref supported));
                case 1: return Bin(BinaryOp.Or, RandomPredicate(random, depth - 1, ref supported), RandomPredicate(random, depth - 1, ref supported));
                case 2: return Not(RandomPredicate(random, depth - 1, ref supported));
                case 3:
                    return ScalarExpr.NewCoalesce(ListModule.OfSeq([RandomPredicate(random, depth - 1, ref supported),
                        ScalarExpr.NewLiteral(random.Next(3) switch { 0 => LiteralValue.NewBool(true), 1 => LiteralValue.NewBool(false), _ => Lit(null) })]));
                default: return ScalarExpr.NewAlias(RandomPredicate(random, depth - 1, ref supported), "p");
            }
        }
        var (operand, spec) = RandomOperand(random);
        object Literal() => spec.Literals[random.Next(spec.Literals.Length)];
        IArrowType type = OperandType(operand, spec);
        switch (random.Next(16))
        {
            case 0:
                return ScalarExpr.NewUnary(random.Next(2) == 0 ? UnaryOp.IsNull : UnaryOp.IsNotNull, operand);
            case 1 when spec.Type is HalfFloatType or FloatType or DoubleType:
                return ScalarExpr.NewUnary(UnaryOp.IsNan, operand);
            case 2 when spec.Type is BooleanType:
                return operand;
            case 3 when spec.Type is StringType or StringViewType or DictionaryType:
            {
                // A prefix, a suffix or a piece of a value (sometimes null, sometimes empty, sometimes the whole).
                object? piece = random.Next(8) == 0 ? null : ((string)Literal())[..];
                int kind = random.Next(3);
                if (piece is string p)
                {
                    int start = kind == 0 ? 0 : random.Next(p.Length + 1), end = kind == 1 ? p.Length : random.Next(start, p.Length + 1);
                    piece = p[start..end];
                }
                ScalarExpr literal = ScalarExpr.NewLiteral(Lit(piece));
                if (piece is string text && random.Next(3) == 0)
                {
                    string cut = System.Text.RegularExpressions.Regex.Escape(text[..(text.Length / 2)]) + ".*" + System.Text.RegularExpressions.Regex.Escape(text[(text.Length / 2)..]);
                    return random.Next(2) == 0 ? Bin(BinaryOp.Like, operand, literal) : Bin(BinaryOp.RegexMatch, operand, ScalarExpr.NewLiteral(Lit($"^(?s:{cut})$")));
                }
                return kind switch
                {
                    0 => Bin(BinaryOp.StartsWith, operand, literal),
                    1 => Bin(BinaryOp.EndsWith, operand, literal),
                    _ => ScalarExpr.NewFunction(ScalarFunction.StrContains, ListModule.OfSeq([operand, literal, ScalarExpr.NewLiteral(LiteralValue.NewBool(true))]),
                        Kaminari.Samidare.IR.LogicalType.NewArrow(BooleanType.Default)),
                };
            }
            case 4 or 5:
            {
                var items = Enumerable.Range(0, random.Next(0, 6)).Select(_ => random.Next(6) == 0 ? Lit(null) : Lit(Literal()));
                return ScalarExpr.NewInList(operand, InListSource.NewLiterals(ListModule.OfSeq(items)), random.Next(2) == 0, random.Next(2) == 0);
            }
            case 6 when spec.Foreign.Length > 0:
            {
                // A literal of another kind: the conjunct is dropped.
                supported = false;
                return Bin(Comparisons[random.Next(6)], operand, ScalarExpr.NewLiteral(Lit(spec.Foreign[random.Next(spec.Foreign.Length)])));
            }
            case 7:
                // A column against itself.
                return Bin(Comparisons[random.Next(Comparisons.Length)], operand, operand);
            case 8 or 9:
            {
                // A column against another: numbers of types some type holds both of, strings with strings.
                var (other, otherSpec) = RandomOperand(random);
                IArrowType otherType = OperandType(other, otherSpec);
                bool comparable = Kind(type) != 0 && Kind(type) == Kind(otherType);
                if (!comparable) return Bin(Comparisons[random.Next(Comparisons.Length)], operand, operand);
                if (!Paired(type, otherType)) supported = false;
                return Bin(Comparisons[random.Next(Comparisons.Length)], operand, other);
            }
            case 10 or 11 or 12 when IsArithmetic(type):
            {
                // Arithmetic over the operand (literals of its type), maybe negated or cast, compared with a literal or
                // listed.
                bool floating = type is FloatType or DoubleType;
                BinaryOp[] ops = floating
                    ? [BinaryOp.Add, BinaryOp.Subtract, BinaryOp.Multiply, BinaryOp.Divide, BinaryOp.Modulo]
                    : [BinaryOp.Add, BinaryOp.Subtract, BinaryOp.Multiply, BinaryOp.TruncatedDivide, BinaryOp.Modulo];
                ScalarExpr Argument() => random.Next(3) == 0 ? operand : ScalarExpr.NewLiteral(Lit(Typed(type, Arithmetic(random, spec, floating))));
                ScalarExpr value = random.Next(4) == 0
                    ? Bin(ops[random.Next(ops.Length)], Argument(), operand)
                    : Bin(ops[random.Next(ops.Length)], operand, Argument());
                IArrowType result = type;
                switch (random.Next(6))
                {
                    case 5:
                        value = ScalarExpr.NewUnary(UnaryOp.Abs, value);
                        break;
                    case 0 when type is Int8Type or Int16Type or Int32Type or Int64Type or FloatType or DoubleType:
                        value = ScalarExpr.NewUnary(UnaryOp.Negate, value);
                        break;
                    case 1:
                    {
                        // A cast: wrapping into a narrower integer, or to a floating type.
                        IArrowType[] targets = floating ? [FloatType.Default, DoubleType.Default] : [Int8Type.Default, UInt8Type.Default, Int16Type.Default, Int32Type.Default, UInt32Type.Default, DoubleType.Default, FloatType.Default];
                        result = targets[random.Next(targets.Length)];
                        value = ScalarExpr.NewCast(value, Kaminari.Samidare.IR.LogicalType.NewArrow(result), false);
                        break;
                    }
                }
                object Compared() => Typed(result, Arithmetic(random, spec, floating));
                if (random.Next(4) == 0)
                {
                    bool nullsEqual = random.Next(2) == 0;
                    var items = Enumerable.Range(0, random.Next(0, 5)).Select(_ => random.Next(6) == 0 ? Lit(null) : Lit(Compared())).ToArray();
                    if (nullsEqual && items.Any(i => i.IsNull)) supported = false; // a computed null is not tested for
                    return ScalarExpr.NewInList(value, InListSource.NewLiterals(ListModule.OfSeq(items)), random.Next(2) == 0, nullsEqual);
                }
                ScalarExpr literal = ScalarExpr.NewLiteral(random.Next(12) == 0 ? Lit(null) : Lit(Compared()));
                BinaryOp comparison = Comparisons[random.Next(Comparisons.Length)];
                return random.Next(3) == 0 ? Bin(comparison, literal, value) : Bin(comparison, value, literal);
            }
            case 13 when IsArithmetic(type):
            {
                // Arithmetic lowering leaves to the engine: floor division, powers.
                supported = false;
                bool floating = type is FloatType or DoubleType;
                ScalarExpr value = floating || random.Next(2) == 0
                    ? Bin(BinaryOp.Power, operand, ScalarExpr.NewLiteral(Lit(Typed(type, random.Next(4)))))
                    : Bin(BinaryOp.FloorDivide, operand, ScalarExpr.NewLiteral(Lit(Typed(type, random.Next(1, 4)))));
                return Bin(Comparisons[random.Next(6)], value, ScalarExpr.NewLiteral(Lit(Typed(type, Arithmetic(random, spec, floating)))));
            }
            default:
            {
                ScalarExpr literal = ScalarExpr.NewLiteral(random.Next(10) == 0 ? Lit(null) : Lit(Literal()));
                BinaryOp op = Comparisons[random.Next(Comparisons.Length)];
                return random.Next(3) == 0 ? Bin(op, literal, operand) : Bin(op, operand, literal);
            }
        }
    }

    /// <summary>The type an operand is computed in: its cast's target, else its column's (a dictionary's values).</summary>
    private static IArrowType OperandType(ScalarExpr operand, Spec spec) => operand switch
    {
        ScalarExpr.Cast { targetType: Kaminari.Samidare.IR.LogicalType.Arrow arrow } => arrow.arrowType,
        _ => spec.Type is DictionaryType d ? d.ValueType : spec.Type,
    };

    private static bool IsArithmetic(IArrowType type) =>
        type is Int8Type or UInt8Type or Int16Type or UInt16Type or Int32Type or UInt32Type or Int64Type or UInt64Type or FloatType or DoubleType;

    /// <summary>What two columns compare as: 1 integers, 2 floating values, 3 decimals, 4 strings; 0 nothing compared column with column here.</summary>
    private static int Kind(IArrowType type) => type switch
    {
        Int8Type or UInt8Type or Int16Type or UInt16Type or Int32Type or UInt32Type or Int64Type or UInt64Type => 1,
        HalfFloatType or FloatType or DoubleType => 2,
        Decimal128Type => 3,
        StringType or StringViewType => 4,
        _ => 0,
    };

    /// <summary>Whether two columns of one kind lower: integers some integer type holds both of, Float32 with Float64, one type, strings.</summary>
    private static bool Paired(IArrowType a, IArrowType b) => Kind(a) switch
    {
        1 => !(a is UInt64Type && b is Int8Type or Int16Type or Int32Type or Int64Type) && !(b is UInt64Type && a is Int8Type or Int16Type or Int32Type or Int64Type),
        2 => a.TypeId == b.TypeId || a is FloatType && b is DoubleType || a is DoubleType && b is FloatType,
        3 => ((Decimal128Type)a).Scale == ((Decimal128Type)b).Scale,
        _ => true,
    };

    /// <summary>An argument of arithmetic: a value of the spec's pool, or 0, 1, -1 (division edge cases).</summary>
    private static object Arithmetic(Random random, Spec spec, bool floating) => random.Next(5) switch
    {
        0 => floating ? 0.0 : 0L,
        1 => floating ? -1.0 : -1L,
        2 => floating ? 1.0 : 1L,
        _ => spec.Pool[random.Next(spec.Pool.Length)],
    };

    /// <summary>A number as a value of <paramref name="type"/> (integers wrapped, as unchecked .NET conversion).</summary>
    private static object Typed(IArrowType type, object value)
    {
        if (value is double or float)
        {
            double d = Convert.ToDouble(value, System.Globalization.CultureInfo.InvariantCulture);
            if (type is DoubleType) return d;
            if (type is FloatType) return (float)d;
            value = double.IsFinite(d) ? (long)d : 0L;
        }
        Int128 x = value switch
        {
            sbyte v => v,
            byte v => v,
            short v => v,
            ushort v => v,
            int v => v,
            uint v => v,
            long v => v,
            ulong v => v,
            _ => throw new NotSupportedException(value.GetType().Name),
        };
        return type switch
        {
            Int8Type => (object)sbyte.CreateTruncating(x),
            UInt8Type => byte.CreateTruncating(x),
            Int16Type => short.CreateTruncating(x),
            UInt16Type => ushort.CreateTruncating(x),
            Int32Type => int.CreateTruncating(x),
            UInt32Type => uint.CreateTruncating(x),
            Int64Type => long.CreateTruncating(x),
            UInt64Type => ulong.CreateTruncating(x),
            FloatType => value is ulong u ? (float)u : (float)(long)x,
            DoubleType => value is ulong u ? (double)u : (double)(long)x,
            _ => throw new NotSupportedException(type.Name),
        };
    }

    private static int[] Selected(Table table, LoweredFilter lowered)
    {
        if (!OptionModule.IsSome(lowered.Program)) return [.. Enumerable.Range(0, table.Length)];
        FilterProgram program = lowered.Program.Value;
        IArrowArray[] arrays = [.. program.Columns.Select(c => Resolve(table.Batch, c.Path))];
        var mask = new ulong[Masks.Words(table.Length)];
        program.Evaluate(arrays, table.Length, mask);
        return [.. Enumerable.Range(0, table.Length).Where(i => (mask[i >> 6] >> (i & 63) & 1) != 0)];
    }

    private static IArrowArray Resolve(RecordBatch batch, string[] path)
    {
        IArrowArray array = batch.Column(path[0]);
        foreach (string name in path[1..])
        {
            var parent = (StructArray)array;
            array = parent.Fields[((StructType)parent.Data.DataType).GetFieldIndex(name)];
        }
        return array;
    }

    private static int[] Truth(Table table, ScalarExpr filter) =>
        [.. Enumerable.Range(0, table.Length).Where(i => IrEvaluator.Eval(filter, name => table.Model.TryGetValue(name, out object?[]? v) ? v[i] : null) is true)];

    private static string Show(ScalarExpr e) => e.ToString().Replace("\n", " ");

    [Fact]
    public void RandomFilters_SelectWhatTheyKeep()
    {
        var random = new Random(15112026);
        Table table = RandomTable(random, 400);
        int exactRounds = 0, droppedRounds = 0, partial = 0;
        for (int round = 0; round < 3000; round++)
        {
            bool supported = true;
            int conjuncts = random.Next(1, 4);
            List<bool> each = [];
            ScalarExpr filter = null!;
            for (int c = 0; c < conjuncts; c++)
            {
                bool ok = true;
                ScalarExpr conjunct = RandomPredicate(random, 2, ref ok);
                each.Add(ok);
                filter = c == 0 ? conjunct : Bin(BinaryOp.And, filter, conjunct);
            }
            supported = each.All(x => x);
            LoweredFilter lowered = FilterLowering.lower(table.Schema, filter);
            int[] truth = Truth(table, filter), got = Selected(table, lowered);
            string where = $"round {round}: {Show(filter)}";
            if (truth.Length > 0 && truth.Length < table.Length) partial++;
            Assert.True(supported == lowered.Exact, $"{where}: exact {lowered.Exact}, expected {supported}");
            if (lowered.Exact)
            {
                Assert.True(truth.SequenceEqual(got), $"{where}\nexpected {string.Join(",", truth)}\ngot      {string.Join(",", got)}");
                exactRounds++;
            }
            else
            {
                Assert.True(truth.Except(got).Count() == 0, $"{where}: lost rows {string.Join(",", truth.Except(got))}");
                droppedRounds++;
            }
        }
        Assert.True(exactRounds > 1000 && droppedRounds > 300 && partial > 1500,
            $"{exactRounds} exact, {droppedRounds} with dropped conjuncts, {partial} keeping some rows but not all");
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Rewrites, by hand

    private static (Table Table, LoweredFilter Lowered) Lower(ScalarExpr filter)
    {
        Table table = RandomTable(new Random(3), 200);
        return (table, FilterLowering.lower(table.Schema, filter));
    }

    /// <summary>The filter is not lowered at all: left whole to the engine.</summary>
    private static void AssertDropped(ScalarExpr filter)
    {
        var (_, lowered) = Lower(filter);
        Assert.False(lowered.Exact, Show(filter));
        Assert.True(OptionModule.IsNone(lowered.Program), Show(filter));
    }

    private static void AssertExact(ScalarExpr filter)
    {
        var (table, lowered) = Lower(filter);
        Assert.True(lowered.Exact, Show(filter));
        Assert.Equal(Truth(table, filter), Selected(table, lowered));
    }

    [Fact]
    public void LiteralsBetweenOrOutsideStoredValues_KeepTheirOutcome()
    {
        ScalarExpr i8 = Col("i8"), f32 = Col("f32"), ts = Col("ts_ms");
        foreach (BinaryOp op in Comparisons)
        {
            AssertExact(Bin(op, i8, ScalarExpr.NewLiteral(Lit(1000))));      // above every Int8
            AssertExact(Bin(op, i8, ScalarExpr.NewLiteral(Lit(-1000))));     // below
            AssertExact(Bin(op, i8, ScalarExpr.NewLiteral(Lit(2.5))));       // between 2 and 3
            AssertExact(Not(Bin(op, i8, ScalarExpr.NewLiteral(Lit(2.5)))));  // null stays null under NOT
            AssertExact(Bin(op, f32, ScalarExpr.NewLiteral(Lit(0.1))));      // no float is 0.1
            AssertExact(Bin(op, f32, ScalarExpr.NewLiteral(Lit(1e300))));    // beyond every finite float
            AssertExact(Bin(op, ts, ScalarExpr.NewLiteral(Lit(T0.AddTicks(1)))));
        }
    }

    [Fact]
    public void DecimalLiterals_AgainstFloats_LowerOnlyWhereADoubleIsTheSameNumber()
    {
        // Decided on the integers, the same on every runtime (.NET 11's decimal(double) is exact, .NET 10 rounded
        // 0.1 to 0.1M) and whatever an engine's decimal-to-double cast rounds to.
        foreach (string column in (string[])["f32", "f64"])
        foreach (BinaryOp op in Comparisons)
        {
            AssertExact(Bin(op, Col(column), ScalarExpr.NewLiteral(Lit(2.5m))));
            AssertExact(Bin(op, Col(column), ScalarExpr.NewLiteral(Lit(-0.375m))));
            AssertExact(Bin(op, Col(column), ScalarExpr.NewLiteral(Lit(0.5000000000000000000000000000m)))); // scale 28
            AssertExact(Bin(op, Col(column), ScalarExpr.NewLiteral(Lit(9_007_199_254_740_992m))));            // 2^53
            AssertDropped(Bin(op, Col(column), ScalarExpr.NewLiteral(Lit(0.1m))));
            AssertDropped(Bin(op, Col(column), ScalarExpr.NewLiteral(Lit(0.0000000000000000000000000001m)))); // 10^-28
            AssertDropped(Bin(op, Col(column), ScalarExpr.NewLiteral(Lit(9_007_199_254_740_993m))));           // 2^53 + 1
        }
    }

    [Fact]
    public void DatesAndTimesMoved_LowerByWholeUnits()
    {
        ScalarExpr Moved(string column, TimeSpan by) => ScalarExpr.NewFunction(ScalarFunction.DtOffsetBy, ListModule.OfSeq([Col(column), ScalarExpr.NewLiteral(Lit(by))]), Kaminari.Samidare.IR.LogicalType.Unknown);
        foreach (BinaryOp op in Comparisons)
        {
            foreach (int days in (int[])[-1, 0, 5])
            {
                AssertExact(Bin(op, Moved("date32", TimeSpan.FromDays(days)), ScalarExpr.NewLiteral(Lit(new DateOnly(2024, 3, 5)))));
                AssertExact(Bin(op, Col("date32"), Moved("date32", TimeSpan.FromDays(days))));
                AssertExact(Bin(op, Moved("ts_s", TimeSpan.FromDays(days)), ScalarExpr.NewLiteral(Lit(T0))));
            }
            AssertExact(Bin(op, Moved("ts_ms", TimeSpan.FromMilliseconds(1)), ScalarExpr.NewLiteral(Lit(T0.AddMilliseconds(1)))));
            AssertExact(Bin(op, Moved("ts_ns_utc", TimeSpan.FromTicks(-1)), ScalarExpr.NewLiteral(Lit(O0))));
            // A part of the unit a column counts in, and by more than it holds.
            AssertDropped(Bin(op, Moved("date32", TimeSpan.FromHours(30)), ScalarExpr.NewLiteral(Lit(new DateOnly(2024, 3, 5)))));
            AssertDropped(Bin(op, Moved("ts_s", TimeSpan.FromMilliseconds(500)), ScalarExpr.NewLiteral(Lit(T0))));
            AssertDropped(Bin(op, Moved("ts_ns_utc", TimeSpan.MaxValue), ScalarExpr.NewLiteral(Lit(O0))));
        }
    }

    /// <summary>Any of several ranges of a column: those that overlap or touch become one, beside tests of other columns, under NOT and with nulls.</summary>
    [Fact]
    public void RangesOfAColumn_ThatOverlapOrTouch_AreOne()
    {
        Random random = new(8);
        Spec[] ranged = [.. Specs.Where(static s => s.Name is "i8" or "u8" or "i32" or "i64" or "u64" or "dec" or "date32")];
        Table table = RandomTable(random, 400);
        for (int round = 0; round < 1500; round++)
        {
            Spec one = ranged[random.Next(ranged.Length)];
            ScalarExpr Bound(BinaryOp op, Spec spec) => Bin(op, Col(spec.Name), ScalarExpr.NewLiteral(Lit(spec.Literals[random.Next(spec.Literals.Length)])));
            ScalarExpr Range()
            {
                Spec spec = random.Next(5) == 0 ? ranged[random.Next(ranged.Length)] : one;
                ScalarExpr low = Bound(random.Next(2) == 0 ? BinaryOp.GtEq : BinaryOp.Gt, spec), high = Bound(random.Next(2) == 0 ? BinaryOp.LtEq : BinaryOp.Lt, spec);
                return random.Next(8) switch { 0 => low, 1 => high, 2 => Bound(BinaryOp.Eq, spec), _ => Bin(BinaryOp.And, low, high) };
            }
            ScalarExpr any = Enumerable.Range(0, random.Next(2, 5)).Select(_ => Range()).Aggregate(static (a, b) => Bin(BinaryOp.Or, a, b));
            ScalarExpr filter = random.Next(3) == 0 ? Not(any) : any;
            LoweredFilter lowered = FilterLowering.lower(table.Schema, filter);
            if (!lowered.Exact) Assert.Fail(Show(filter));
            int[] truth = Truth(table, filter), got = Selected(table, lowered);
            if (!truth.SequenceEqual(got)) Assert.Fail($"{Show(filter)}\nlost {string.Join(", ", truth.Except(got).Take(5).Select(Values))}\nadded {string.Join(", ", got.Except(truth).Take(5).Select(Values))}");

            string Values(int row) => string.Join(" ", ScalarExprOps.collectColumns(filter).Select(name => $"{name} {table.Model[name][row] ?? "null"}"));
        }

        // TPC-DS Q48's prices, and ranges that only touch: two comparisons. A gap, a single value: as they were written.
        ScalarExpr Between(object low, object high) => Bin(BinaryOp.And, Bin(BinaryOp.GtEq, Col("dec"), ScalarExpr.NewLiteral(Lit(low))), Bin(BinaryOp.LtEq, Col("dec"), ScalarExpr.NewLiteral(Lit(high))));
        // (What a program costs a row is the sum of its tests.)
        double Cost(params ScalarExpr[] parts) => Lower(parts.Aggregate(static (a, b) => Bin(BinaryOp.Or, a, b))).Lowered.Program.Value.Cost;
        double single = Cost(Between(50m, 200m));
        Assert.Equal(single, Cost(Between(100m, 150m), Between(50m, 100m), Between(150m, 200m)));
        Assert.Equal(single, Cost(Between(1m, 2m), Between(2.01m, 3m)));
        Assert.Equal(2 * single, Cost(Between(1m, 2m), Between(2.02m, 3m)));
        Assert.Equal(1.5 * single, Cost(Between(1m, 2m), Bin(BinaryOp.Eq, Col("dec"), ScalarExpr.NewLiteral(Lit(1.5m)))));
    }

    [Fact]
    public void DroppedConjuncts_TakeTheirColumnsAlong()
    {
        // i8 > 1 AND (f64 ** 2 < f64): the second conjunct is left to the engine (powers do not lower).
        ScalarExpr Power(string column) => Bin(BinaryOp.Lt, Bin(BinaryOp.Power, Col(column), Col(column)), Col(column));
        ScalarExpr filter = Bin(BinaryOp.And, Bin(BinaryOp.Gt, Col("i8"), ScalarExpr.NewLiteral(Lit(1))), Power("f64"));
        var (_, lowered) = Lower(filter);
        Assert.False(lowered.Exact);
        Assert.Equal(["i8"], lowered.Program.Value.Columns.Select(c => string.Join('.', c.Path)));

        // A conjunct failing after it named a column takes the column back.
        ScalarExpr late = Bin(BinaryOp.And, Bin(BinaryOp.Gt, Col("i8"), ScalarExpr.NewLiteral(Lit(1))),
            Bin(BinaryOp.Or, Bin(BinaryOp.Eq, Col("f64"), ScalarExpr.NewLiteral(Lit(1.0))), Power("f32")));
        var (_, trimmed) = Lower(late);
        Assert.False(trimmed.Exact);
        Assert.Equal(["i8"], trimmed.Program.Value.Columns.Select(c => string.Join('.', c.Path)));

        var (_, none) = Lower(Power("f64"));
        Assert.False(none.Exact);
        Assert.True(OptionModule.IsNone(none.Program));

        // A column read by several conjuncts is read once; struct fields by their path.
        ScalarExpr twice = Bin(BinaryOp.And, Bin(BinaryOp.Gt, Col("i8"), ScalarExpr.NewLiteral(Lit(1))),
            Bin(BinaryOp.And, Bin(BinaryOp.Lt, Col("i8"), ScalarExpr.NewLiteral(Lit(5))), Bin(BinaryOp.Eq, Field("s", "a"), ScalarExpr.NewLiteral(Lit(2)))));
        var (table, both) = Lower(twice);
        Assert.True(both.Exact);
        Assert.Equal(["i8", "s.a"], both.Program.Value.Columns.Select(c => string.Join('.', c.Path)));
        Assert.Equal(Truth(table, twice), Selected(table, both));
    }

    [Fact]
    public void UnknownColumnsAndCastsThatChangeValues_AreDropped()
    {
        AssertDropped(Bin(BinaryOp.Eq, Col("nope"), ScalarExpr.NewLiteral(Lit(1))));
        AssertDropped(Bin(BinaryOp.Eq, Col("s"), ScalarExpr.NewLiteral(Lit(1))));                 // a struct, not a leaf
        AssertDropped(Bin(BinaryOp.Eq, Field("s", "zz"), ScalarExpr.NewLiteral(Lit(1))));
        AssertDropped(Bin(BinaryOp.Lt, ScalarExpr.NewCast(Col("i64"), Kaminari.Samidare.IR.LogicalType.NewArrow(Int32Type.Default), true),
            ScalarExpr.NewLiteral(Lit(1))));                                                       // narrowing, strict (the engine raises)
        foreach (bool strict in (bool[])[false, true])                                             // a decimal to fewer digits: null, or the engine raises
            AssertDropped(Bin(BinaryOp.Gt, ScalarExpr.NewCast(Col("dec"), Kaminari.Samidare.IR.LogicalType.NewArrow(new Decimal128Type(3, 2)), strict), ScalarExpr.NewLiteral(Lit(1m))));
        AssertDropped(Bin(BinaryOp.Lt, ScalarExpr.NewCast(Col("f64"), Kaminari.Samidare.IR.LogicalType.NewArrow(Int32Type.Default), false),
            ScalarExpr.NewLiteral(Lit(1))));                                                       // floating to integer
        AssertDropped(Bin(BinaryOp.Lt, Bin(BinaryOp.Add, Col("i64"), ScalarExpr.NewLiteral(Lit(1))), ScalarExpr.NewLiteral(Lit(5L)))); // Int64 + Int32: no promotion
        AssertDropped(Bin(BinaryOp.Lt, Bin(BinaryOp.Divide, Col("i64"), ScalarExpr.NewLiteral(Lit(2L))), ScalarExpr.NewLiteral(Lit(5L)))); // the engine's integer division
        AssertDropped(Bin(BinaryOp.Lt, Col("i64"), Col("u64")));                                  // no integer type holds both
        AssertDropped(ScalarExpr.NewUnary(UnaryOp.IsNan, Col("i32")));
        AssertDropped(Bin(BinaryOp.StartsWith, Col("i32"), ScalarExpr.NewLiteral(Lit("1"))));
        AssertDropped(Bin(BinaryOp.EndsWith, Col("i32"), ScalarExpr.NewLiteral(Lit("1"))));
        AssertDropped(Contains(Col("i32"), "1", literal: true));
        foreach (string pattern in (string[])["a.", "a.b", "a+.*b", "(a.*b)", "a.*?b", "[ab].*", "^a.*b", "a.*b$", "a|b", @"\d.*a", @"a\n.*b", "(?i)a", "^(?s:a.b)$", "a\\"])
            AssertDropped(Contains(Col("utf8"), pattern, literal: false));                          // more than pieces: the engine's
        AssertDropped(Bin(BinaryOp.Contains, Col("utf8"), ScalarExpr.NewLiteral(Lit("a"))));        // a pattern too

        static ScalarExpr Contains(ScalarExpr target, string pattern, bool literal) => ScalarExpr.NewFunction(ScalarFunction.StrContains,
            ListModule.OfSeq([target, ScalarExpr.NewLiteral(Lit(pattern)), ScalarExpr.NewLiteral(LiteralValue.NewBool(literal))]),
            Kaminari.Samidare.IR.LogicalType.NewArrow(BooleanType.Default));
        AssertDropped(Bin(BinaryOp.Eq, Col("utf8"), ScalarExpr.NewLiteral(Lit(1))));

    }
}
