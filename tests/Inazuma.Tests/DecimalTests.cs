using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Microsoft.FSharp.Collections;

namespace Inazuma.Tests;

/// <summary>Decimals, and the casts that look at each value, against BigInteger: what they give, and which rows fail the query.</summary>
public sealed class DecimalTests
{
    private static ScalarExpr Col(string name) => ScalarExpr.NewColumn(name);

    private static ScalarExpr Lit(LiteralValue value) => ScalarExpr.NewLiteral(value);

    private static ScalarExpr Dec(decimal value) => Lit(LiteralValue.NewDecimal(value));

    private static ScalarExpr Bin(BinaryOp op, ScalarExpr l, ScalarExpr r) => ScalarExpr.NewBinary(op, l, r);

    private static LogicalType Type(int precision, int scale) => LogicalType.NewArrow(new Decimal128Type(precision, scale));

    private static ScalarExpr Cast(ScalarExpr e, LogicalType type, bool strict) => ScalarExpr.NewCast(e, type, strict);

    private static LogicalPlan Project(LogicalPlan input, params (string, ScalarExpr)[] columns) =>
        LogicalPlan.NewProject(input, ListModule.OfSeq(columns.Select(static c => Tuple.Create(c.Item1, c.Item2))));

    private static LogicalPlan Scan(IBatchSource source) => LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), source.Schema);

    // ---------------------------------------------------------------------------------------------------------------
    // Tables of decimals, integers and booleans; every value a BigInteger (unscaled) or a bool

    private static RecordBatch Batch((string Name, IArrowType Type)[] columns, IReadOnlyList<object?[]> rows)
    {
        Schema schema = new([.. columns.Select(static c => new Field(c.Name, c.Type, true))], null);
        using NativeStructBuilder table = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        for (int c = 0; c < columns.Length; c++)
        {
            foreach (object?[] row in rows)
            {
                if (row[c] is null) table.Children[c].AppendNull();
                else if (columns[c].Type is BooleanType) ((NativeBooleanBuilder)table.Children[c]).Append((bool)row[c]!);
                else if (columns[c].Type is Decimal128Type) ((NativeFixedWidthBuilder<Int128>)table.Children[c]).Append((Int128)(BigInteger)row[c]!);
                else if (columns[c].Type is Int32Type or Date32Type) ((NativeFixedWidthBuilder<int>)table.Children[c]).Append((int)(BigInteger)row[c]!);
                else ((NativeFixedWidthBuilder<long>)table.Children[c]).Append((long)(BigInteger)row[c]!);
            }
        }
        table.EndStructs(rows.Count);
        return table.ExportBatch(schema);
    }

    private static List<object?[]> Run(LogicalPlan plan, IBatchSource source, EngineOptions? options = null)
    {
        CompiledQuery query = CompiledQuery.Create(plan, [SourceBinding.NewTable(source)], options);
        LogicalSchema schema = IrOps.InferSchema(plan);
        for (int c = 0; c < query.Schema.FieldsList.Count; c++)
            Assert.Equal(schema.Fields.ElementAt(c).DataType.Display, LogicalType.NewArrow(query.Schema.FieldsList[c].DataType).Display);
        List<object?[]> rows = [];
        using IBatchStream stream = query.Execute();
        while (stream.ReadNextRecordBatch() is { } batch)
        {
            using (batch)
            {
                for (int i = 0; i < batch.Length; i++) rows.Add([.. Enumerable.Range(0, batch.ColumnCount).Select(c => Value(batch.Column(c), i))]);
            }
        }
        return rows;

        static object? Value(IArrowArray array, int i) => array.IsNull(i) ? null : array switch
        {
            BooleanArray a => a.GetValue(i),
            Decimal128Array a => new BigInteger(a.ValueBuffer.Span.Slice((a.Offset + i) * 16, 16)),
            Int8Array a => (BigInteger)a.GetValue(i)!.Value,
            Int16Array a => (BigInteger)a.GetValue(i)!.Value,
            UInt8Array a => (BigInteger)a.GetValue(i)!.Value,
            Int32Array a => (BigInteger)a.GetValue(i)!.Value,
            UInt32Array a => (BigInteger)a.GetValue(i)!.Value,
            Int64Array a => (BigInteger)a.GetValue(i)!.Value,
            DoubleArray a => a.GetValue(i),
            FloatArray a => a.GetValue(i),
            _ => throw new NotSupportedException(array.Data.DataType.Name),
        };
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Random expressions, each made with what it gives on a row

    /// <summary>A cell whose computation failed: reading it fails too.</summary>
    private static readonly object s_failed = new();

    private sealed record Node(ScalarExpr Expr, IArrowType Type, Func<object?[], object?> Value)
    {
        public int Scale => Type is Decimal128Type d ? d.Scale : 0;

        public BigInteger? Number(object?[] row) => (BigInteger?)Value(row);
    }

    private static BigInteger Pow(int exponent) => BigInteger.Pow(10, exponent);

    private static BigInteger Rounded(BigInteger numerator, BigInteger denominator)
    {
        if (denominator.Sign < 0) (numerator, denominator) = (-numerator, -denominator);
        BigInteger floor = BigInteger.DivRem(numerator, denominator, out BigInteger rest);
        if (rest.Sign < 0) (floor, rest) = (floor - 1, rest + denominator);
        int compared = (2 * rest).CompareTo(denominator);
        return compared > 0 || compared == 0 && !floor.IsEven ? floor + 1 : floor;
    }

    private static BigInteger Rescaled(BigInteger value, int shift) => shift >= 0 ? value * Pow(shift) : Rounded(value, Pow(-shift));

    private static (BigInteger Least, BigInteger Most) Range(IArrowType type) => type switch
    {
        Decimal128Type d => (1 - Pow(d.Precision), Pow(d.Precision) - 1),
        Int16Type => (short.MinValue, short.MaxValue),
        Int32Type => (int.MinValue, int.MaxValue),
        UInt32Type => (uint.MinValue, uint.MaxValue),
        Int64Type => (long.MinValue, long.MaxValue),
        _ => throw new NotSupportedException(type.Name),
    };

    private static BigInteger? Within(BigInteger value, IArrowType type, bool strict)
    {
        (BigInteger least, BigInteger most) = Range(type);
        return value >= least && value <= most ? value : strict ? throw new OverflowException() : null;
    }

    private static Decimal128Type Wider(Decimal128Type x, Decimal128Type y)
    {
        int scale = Math.Max(x.Scale, y.Scale);
        return new(Math.Min(38, Math.Max(x.Precision - x.Scale, y.Precision - y.Scale) + scale), scale);
    }

    private sealed class Expressions(Random random, List<(string Name, IArrowType Type)> columns)
    {
        private static readonly Decimal128Type[] s_types = [new(3, 2), new(5, 0), new(9, 4), new(15, 2), new(16, 2), new(25, 2), new(38, 4), new(38, 0), new(38, 18), new(30, 10)];

        private Node Column(Func<IArrowType, bool> wanted, Func<Node> other)
        {
            int[] all = [.. Enumerable.Range(0, columns.Count).Where(c => wanted(columns[c].Type))];
            if (all.Length == 0) return other();
            int at = all[random.Next(all.Length)];
            return new(Col(columns[at].Name), columns[at].Type, row => row[at] == s_failed ? throw new OverflowException() : row[at]);
        }

        private Node Literal()
        {
            decimal value = new(random.Next(10) == 0 ? random.Next() : random.Next(0, 300), 0, 0, random.Next(2) == 0, (byte)random.Next(5));
            BigInteger unscaled = Rounded((BigInteger)(value * 10_000m), Pow(4 - value.Scale));
            return new(Dec(value), new Decimal128Type(38, value.Scale), _ => unscaled);
        }

        public Node Any(int depth) => random.Next(4) switch { 0 => Integer(depth), 1 => Boolean(depth), _ => Decimal(depth) };

        public Node Decimal(int depth)
        {
            if (depth <= 0) return random.Next(4) == 0 ? Literal() : Column(static t => t is Decimal128Type, Literal);
            switch (random.Next(10))
            {
                case 9:
                    return Round(Decimal(depth - 1));
                case 0:
                {
                    Node operand = Decimal(depth - 1);
                    return random.Next(2) == 0 ? new(ScalarExpr.NewUnary(UnaryOp.Negate, operand.Expr), operand.Type, row => -operand.Number(row))
                        : new(ScalarExpr.NewUnary(UnaryOp.Abs, operand.Expr), operand.Type, row => operand.Number(row) is { } v ? BigInteger.Abs(v) : null);
                }
                case 1 or 2:
                {
                    Node operand = random.Next(3) == 0 ? Integer(depth - 1) : Decimal(depth - 1);
                    Decimal128Type type = s_types[random.Next(s_types.Length)];
                    bool strict = random.Next(3) == 0;
                    return new(Cast(operand.Expr, LogicalType.NewArrow(type), strict), type,
                        row => operand.Number(row) is { } v ? Within(Rescaled(v, type.Scale - operand.Scale), type, strict) : null);
                }
                case 3:
                {
                    Node test = Boolean(depth - 1), yes = Decimal(depth - 1), no = Decimal(depth - 1);
                    Decimal128Type type = Wider((Decimal128Type)yes.Type, (Decimal128Type)no.Type);
                    return new(ScalarExpr.NewConditional(test.Expr, yes.Expr, no.Expr), type, row =>
                    {
                        Node taken = test.Value(row) is true ? yes : no;
                        return taken.Number(row) is { } v ? Within(v * Pow(type.Scale - taken.Scale), type, true) : null;
                    });
                }
                case 4:
                {
                    Node first = Decimal(depth - 1), second = Decimal(depth - 1);
                    Decimal128Type type = Wider((Decimal128Type)first.Type, (Decimal128Type)second.Type);
                    return new(ScalarExpr.NewCoalesce(ListModule.OfArray([first.Expr, second.Expr])), type, row =>
                    {
                        BigInteger? a = first.Number(row), b = second.Number(row); // both on every row
                        a = a is { } x ? Within(x * Pow(type.Scale - first.Scale), type, true) : null;
                        b = b is { } y ? Within(y * Pow(type.Scale - second.Scale), type, true) : null;
                        return a ?? b;
                    });
                }
                default:
                {
                    Node left = Decimal(depth - 1), right = random.Next(5) == 0 ? Integer(depth - 1) : Decimal(depth - 1);
                    if (random.Next(2) == 0) (left, right) = (right, left);
                    if (random.Next(4) == 0) return Product(left, right);
                    int op = random.Next(5);
                    Decimal128Type type = new(38, Math.Max(left.Scale, right.Scale));
                    return new(Bin(op switch { 0 => BinaryOp.Add, 1 => BinaryOp.Subtract, 2 => BinaryOp.Multiply, 4 => BinaryOp.Modulo, _ => BinaryOp.Divide }, left.Expr, right.Expr), type, row =>
                    {
                        BigInteger? x = left.Number(row), y = right.Number(row);
                        if (x is not { } a || y is not { } b || op >= 3 && b.IsZero) return null;
                        return Within(op switch
                        {
                            0 or 1 => a * Pow(type.Scale - left.Scale) + (op == 0 ? b : -b) * Pow(type.Scale - right.Scale),
                            2 => Rescaled(a * b, type.Scale - left.Scale - right.Scale),
                            // What is left has the sign of the dividend, and always a value.
                            4 => BigInteger.Remainder(a * Pow(type.Scale - left.Scale), b * Pow(type.Scale - right.Scale)),
                            _ => Rounded(a * Pow(type.Scale + right.Scale - left.Scale), b),
                        }, type, true);
                    });
                }
            }
        }

        private Node Round(Node value)
        {
            Decimal128Type own = (Decimal128Type)value.Type;
            int digits = random.Next(6), lost = own.Scale - digits, mode = random.Next(3);
            ScalarExpr rounded = ScalarExpr.NewFunction(ScalarFunction.NewRound(mode switch { 0 => RoundMode.HalfToEven, 1 => RoundMode.HalfAwayFromZero, _ => RoundMode.ToZero }),
                ListModule.OfArray([value.Expr, Lit(LiteralValue.NewInt32(digits))]), LogicalType.Unknown);
            if (lost <= 0) return value with { Expr = rounded };
            Decimal128Type type = new(Math.Min(38, own.Precision + (mode == 2 ? 0 : 1)), own.Scale);
            return new(rounded, type, row => value.Number(row) is not { } v ? null : Within(Pow(lost) * mode switch
            {
                0 => Rounded(v, Pow(lost)),
                1 => (BigInteger.Abs(v) + Pow(lost) / 2) / Pow(lost) * v.Sign,
                _ => v / Pow(lost),
            }, type, true));
        }

        /// <summary>A product as SQL writes one: both operands widened to the places of both first, the result cast to its digits.</summary>
        private static Node Product(Node left, Node right)
        {
            int scale = left.Scale + right.Scale;
            if (scale > 38) return left;
            LogicalType wide = Type(38, scale);
            Decimal128Type type = new(Math.Clamp(Digits(left) + Digits(right) + 1, scale, 38), scale);
            return new(Cast(Bin(BinaryOp.Multiply, Cast(left.Expr, wide, false), Cast(right.Expr, wide, false)), LogicalType.NewArrow(type), true), type, row =>
            {
                BigInteger? a = left.Number(row), b = right.Number(row);
                a = a is { } x ? Within(x * Pow(scale - left.Scale), new Decimal128Type(38, scale), false) : null;
                b = b is { } y ? Within(y * Pow(scale - right.Scale), new Decimal128Type(38, scale), false) : null;
                return a is null || b is null ? null : Within(Within(Rescaled(a.Value * b.Value, -scale), new Decimal128Type(38, scale), true)!.Value, type, true);
            });

            static int Digits(Node node) => node.Type switch { Decimal128Type d => d.Precision, Int32Type => 10, _ => 19 };
        }

        private Node Integer(int depth)
        {
            if (depth <= 0 || random.Next(3) == 0)
            {
                int value = random.Next(-3, 4);
                Node literal = new(Lit(LiteralValue.NewInt32(value)), Int32Type.Default, _ => (BigInteger)value);
                return random.Next(4) == 0 ? literal : Column(static t => t is Int32Type or Int64Type, () => literal);
            }
            bool strict = random.Next(3) == 0;
            if (random.Next(3) == 0)
            {
                Node wide = Column(static t => t is Int64Type, () => new(Lit(LiteralValue.NewInt64(7)), Int64Type.Default, static _ => (BigInteger)7));
                return new(Cast(wide.Expr, LogicalTypes.Int32, true), Int32Type.Default, row => wide.Number(row) is { } v ? Within(v, Int32Type.Default, true) : null);
            }
            IArrowType type = random.Next(3) switch { 0 => Int32Type.Default, 1 => Int64Type.Default, _ => Int32Type.Default };
            Node number = Decimal(depth - 1);
            return new(Cast(number.Expr, LogicalType.NewArrow(type), strict), type, row => number.Number(row) is { } v ? Within(BigInteger.Divide(v, Pow(number.Scale)), type, strict) : null);
        }

        public Node Boolean(int depth)
        {
            switch (random.Next(depth <= 0 ? 1 : 7))
            {
                case 0:
                    return Column(static t => t is BooleanType, static () => new(Lit(LiteralValue.NewBool(true)), BooleanType.Default, static _ => true));
                case 1:
                {
                    Node operand = random.Next(4) == 0 ? Integer(depth - 1) : Decimal(depth - 1);
                    return new(ScalarExpr.NewUnary(UnaryOp.IsNull, operand.Expr), BooleanType.Default, row => operand.Value(row) is null);
                }
                case 6:
                {
                    Node test = Boolean(depth - 1), yes = Boolean(depth - 1), no = Boolean(depth - 1);
                    return new(ScalarExpr.NewConditional(test.Expr, yes.Expr, no.Expr), BooleanType.Default, row => test.Value(row) is true ? yes.Value(row) : no.Value(row));
                }
                case 2:
                {
                    Node left = Boolean(depth - 1), right = Boolean(depth - 1);
                    return new(Bin(BinaryOp.And, left.Expr, right.Expr), BooleanType.Default, row =>
                    {
                        object? l = left.Value(row), r = right.Value(row);
                        return l is false || r is false ? false : l is true && r is true ? true : null;
                    });
                }
                default:
                {
                    Node left = Decimal(depth - 1), right = random.Next(4) == 0 ? Integer(depth - 1) : Decimal(depth - 1);
                    if (random.Next(2) == 0) (left, right) = (right, left);
                    int op = random.Next(3);
                    return new(Bin(op switch { 0 => BinaryOp.Lt, 1 => BinaryOp.Eq, _ => BinaryOp.GtEq }, left.Expr, right.Expr), BooleanType.Default, row =>
                    {
                        BigInteger? l = left.Number(row) * Pow(38 - left.Scale), r = right.Number(row) * Pow(38 - right.Scale);
                        return l is null || r is null ? null : op switch { 0 => l < r, 1 => l == r, _ => l >= r };
                    });
                }
            }
        }
    }

    private static readonly (string Name, IArrowType Type)[] s_columns =
        [("price", new Decimal128Type(15, 2)), ("rate", new Decimal128Type(9, 4)), ("wide", new Decimal128Type(38, 6)), ("large", new Decimal128Type(38, 0)), ("i", Int32Type.Default), ("l", Int64Type.Default), ("b", BooleanType.Default)];

    private static object?[] Row(Random random, double nulls, bool extremes) => [.. s_columns.Select(c =>
    {
        if (random.NextDouble() < nulls) return null;
        if (c.Type is BooleanType) return random.Next(2) == 0;
        (BigInteger least, BigInteger most) = Range(c.Type);
        if (extremes && random.Next(60) == 0) return (object)(random.Next(2) == 0 ? least : most);
        return (BigInteger)random.Next(-500, 500) * (extremes && random.Next(100) == 0 ? most / 1000 : 1);
    })];

    [Fact]
    public void RandomPlans_GiveWhatBigIntegersGive_AndFailWhereTheyDo()
    {
        List<string> wrong = [];
        int given = 0, failed = 0;
        long values = 0;
        for (int round = 0; round < 1500; round++)
        {
            Random random = new(round);
            bool extremes = random.Next(2) == 0;
            double nulls = random.Next(3) * 0.2;
            List<object?[]> rows = [.. Enumerable.Range(0, random.Next(4) == 0 ? random.Next(5) : random.Next(1, 300)).Select(_ => Row(random, nulls, extremes))];
            using RecordBatch batch = Batch(s_columns, rows);
            MemoryBatchSource source = new("decimals", batch.Schema, [batch]);
            LogicalPlan plan = Scan(source);
            List<(string Name, IArrowType Type)> columns = [.. s_columns];
            bool mayFail = false, mustFail = false;
            for (int step = random.Next(1, 4); step > 0; step--)
            {
                Expressions expressions = new(random, columns);
                if (random.Next(3) == 0)
                {
                    Node predicate = expressions.Boolean(3);
                    plan = LogicalPlan.NewFilter(plan, predicate.Expr);
                    object?[] kept = [.. rows.Select(r => Cell(predicate, r))];
                    if (kept.Contains(s_failed)) mayFail = mustFail = true;
                    rows = [.. rows.Where((_, i) => kept[i] is true)];
                }
                else
                {
                    Node[] nodes = [.. Enumerable.Range(0, random.Next(1, 4)).Select(_ => expressions.Any(random.Next(1, 5)))];
                    plan = Project(plan, [.. nodes.Select(static (n, i) => ($"c{i}", n.Expr))]);
                    rows = [.. rows.Select(r => (object?[])[.. nodes.Select(n => Cell(n, r))])];
                    mayFail |= rows.Any(static r => r.Contains(s_failed));
                    columns = [.. nodes.Select(static (n, i) => ($"c{i}", n.Type))];
                }
                object? Cell(Node node, object?[] row)
                {
                    try
                    {
                        return node.Value(row);
                    }
                    catch (OverflowException)
                    {
                        return s_failed;
                    }
                }
            }
            // A failed cell of the result, or a filter that read one, fails the query; one that no one reads may.
            mustFail |= rows.Any(static r => r.Contains(s_failed));
            string What() => $"round {round}\n{IrOps.Format(plan)}";
            try
            {
                List<object?[]> actual = Run(plan, source, new(random.Next(2) == 0 ? 64 : 4096, random.Next(3) * 0.5));
                if (mustFail) wrong.Add($"rows were given where the query fails\n{What()}");
                else if (rows.Count != actual.Count) wrong.Add($"{actual.Count} rows, not {rows.Count}\n{What()}");
                else
                {
                    given++;
                    for (int i = 0; i < rows.Count; i++)
                    {
                        for (int c = 0; c < rows[i].Length; c++, values++)
                        {
                            if (Equals(rows[i][c], actual[i][c])) continue;
                            wrong.Add($"row {i}, column {c}: {actual[i][c] ?? "null"}, not {rows[i][c] ?? "null"}\n{What()}");
                            (i, c) = (rows.Count - 1, int.MaxValue - 1);
                            break;
                        }
                    }
                }
            }
            catch (OverflowException e)
            {
                failed++;
                if (!mayFail) wrong.Add($"{e}\n{What()}");
            }
        }
        if (wrong.Count > 0) Assert.Fail($"{wrong.Count} plans went wrong:\n{string.Join("\n\n", wrong.OrderBy(static w => w.Length).Take(4))}");
        Assert.True(given > 900 && failed > 180 && values > 100_000, $"{given} plans gave {values} values, {failed} failed");
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Shapes of the front ends

    private static readonly (string Name, IArrowType Type)[] s_lineitem =
        [("price", new Decimal128Type(15, 2)), ("disc", new Decimal128Type(15, 2)), ("tax", new Decimal128Type(15, 2)), ("day", Date32Type.Default)];

    private static T OnLineItems<T>(Func<IBatchSource, T> run)
    {
        Schema schema = new([.. s_lineitem.Select(static c => new Field(c.Name, c.Type, true))], null);
        using NativeStructBuilder table = (NativeStructBuilder)NativeColumnBuilder.Create(new StructType(schema.FieldsList));
        (Int128 Price, int Disc, int Tax, DateOnly Day)[] rows =
            [(123_456, 6, 8, new(1994, 1, 1)), (9_999_999_999_999, 5, 0, new(1994, 12, 31)), (100, 4, 1, new(1994, 5, 5)), (100, 6, 1, new(1995, 1, 1)), (-250, 7, 2, new(1994, 7, 1))];
        foreach (var (price, disc, tax, day) in rows)
        {
            ((NativeFixedWidthBuilder<Int128>)table.Children[0]).Append(price);
            ((NativeFixedWidthBuilder<Int128>)table.Children[1]).Append(disc);
            ((NativeFixedWidthBuilder<Int128>)table.Children[2]).Append(tax);
            ((NativeFixedWidthBuilder<int>)table.Children[3]).Append(day.DayNumber - new DateOnly(1970, 1, 1).DayNumber);
        }
        table.EndStructs(rows.Length);
        using RecordBatch batch = table.ExportBatch(schema);
        return run(new MemoryBatchSource("lineitem", schema, [batch]));
    }

    private static Step[] Steps(LogicalPlan plan, IBatchSource source) => Kaminari.Inazuma.Binding.PlanBinder.Bind(plan, [SourceBinding.NewTable(source)]).Stages.Single().Pipelines.Single().Steps;

    /// <summary>TPC-H Q6 as SQL writes it, its literals computed: what is known when the plan is bound is computed then, and the product is the raw one.</summary>
    [Fact]
    public void Q6_InSql_ComputesItsLiteralsOnce_AndMultipliesOnce() => OnLineItems(source =>
    {
        ScalarExpr Bound(BinaryOp op) => Cast(Cast(Bin(op, Cast(Dec(0.06m), Type(2, 2), false), Cast(Dec(0.01m), Type(2, 2), false)), Type(3, 2), true), Type(15, 2), false);
        ScalarExpr start = Lit(LiteralValue.NewDate(new DateOnly(1994, 1, 1)));
        ScalarExpr nextYear = ScalarExpr.NewFunction(ScalarFunction.DtOffsetMonths, ListModule.OfArray([start, Lit(LiteralValue.NewInt32(12))]), LogicalTypes.Date);
        LogicalPlan plan = Scan(source);
        foreach (ScalarExpr filter in (ScalarExpr[])[Bin(BinaryOp.GtEq, Col("day"), start), Bin(BinaryOp.Lt, Col("day"), nextYear),
            Bin(BinaryOp.GtEq, Col("disc"), Bound(BinaryOp.Subtract)), Bin(BinaryOp.LtEq, Col("disc"), Bound(BinaryOp.Add))])
            plan = LogicalPlan.NewFilter(plan, filter);
        ScalarExpr product = Bin(BinaryOp.Multiply, Cast(Col("price"), Type(38, 4), false), Cast(Col("disc"), Type(38, 4), false));
        plan = Project(plan, ("revenue", Cast(Cast(product, Type(31, 4), true), Type(38, 4), false)));
        Step[] steps = Steps(plan, source);
        Assert.Equal([typeof(FilterStep), typeof(FilterStep), typeof(FilterStep), typeof(FilterStep), typeof(DecimalStep)], steps.Select(static s => s.GetType()));
        Assert.Equal([740_736, 49_999_999_999_995, -1750], Run(plan, source).Select(static r => (BigInteger)r[0]!));
        return 0;
    });

    /// <summary>TPC-H Q1's charge as LINQ and as SQL write it: one subtraction, one addition, two products.</summary>
    [Fact]
    public void Q1_ComputesNoCasts() => OnLineItems(source =>
    {
        ScalarExpr linqPrice = Bin(BinaryOp.Multiply, Cast(Col("price"), Type(38, 4), true), Bin(BinaryOp.Subtract, Dec(1m), Col("disc")));
        ScalarExpr linq = Bin(BinaryOp.Multiply, linqPrice, Cast(Bin(BinaryOp.Add, Dec(1m), Col("tax")), Type(38, 6), true));
        ScalarExpr One(BinaryOp op, string column) => Cast(Bin(op, Cast(Dec(1m), Type(15, 2), false), Col(column)), Type(16, 2), true);
        ScalarExpr sqlPrice = Cast(Bin(BinaryOp.Multiply, Cast(Col("price"), Type(38, 4), false), Cast(One(BinaryOp.Subtract, "disc"), Type(38, 4), false)), Type(32, 4), true);
        ScalarExpr sql = Bin(BinaryOp.Multiply, Cast(sqlPrice, Type(38, 6), false), Cast(One(BinaryOp.Add, "tax"), Type(38, 6), false));
        foreach (ScalarExpr charge in (ScalarExpr[])[linq, sql])
        {
            LogicalPlan plan = Project(Scan(source), ("charge", charge));
            Step[] steps = Steps(plan, source);
            Assert.Equal(4, steps.OfType<DecimalStep>().Count());
            Assert.DoesNotContain(steps, static s => s.Computes && s is not DecimalStep);
            Assert.Equal((BigInteger)123_456 * 94 * 108, Run(plan, source)[0][0]);
        }
        return 0;
    });

    // ---------------------------------------------------------------------------------------------------------------
    // Which rows fail

    private static readonly BigInteger s_most = Pow(38) - 1;

    internal static List<object?[]> OnRows((string, IArrowType)[] columns, object?[][] rows, Func<LogicalPlan, LogicalPlan> plan, EngineOptions? options = null)
    {
        using RecordBatch batch = Batch(columns, rows);
        MemoryBatchSource source = new("t", batch.Schema, [batch]);
        return Run(plan(Scan(source)), source, options);
    }

    [Fact]
    public void ARoundedDecimal_BeyondItsDigits_FailsWhereItIsAsked()
    {
        (string, IArrowType)[] columns = [("a", new Decimal128Type(38, 2)), ("i", Int32Type.Default)];
        object?[][] rows = [[s_most, (BigInteger)99], [(BigInteger)995, (BigInteger)1], [null, (BigInteger)2]];
        ScalarExpr Round(RoundMode mode, int digits) => ScalarExpr.NewFunction(ScalarFunction.NewRound(mode), ListModule.OfArray([Col("a"), Lit(LiteralValue.NewInt32(digits))]), LogicalType.Unknown);
        ScalarExpr away = Round(RoundMode.HalfAwayFromZero, 1);
        var error = Assert.Throws<OverflowException>(() => OnRows(columns, rows, scan => Project(scan, ("x", away))));
        Assert.StartsWith($"{new string('9', 36)}.99 rounded to 1 decimal places has more than the 38 digits a decimal holds: round(", error.Message);
        ScalarExpr small = Bin(BinaryOp.Lt, Col("i"), Lit(LiteralValue.NewInt32(10)));
        Assert.Equal([BigInteger.Zero, (BigInteger)1000, null], OnRows(columns, rows, scan => Project(scan, ("x", ScalarExpr.NewConditional(small, away, Dec(0m))))).Select(static r => r[0]));
        // Cut, there is room.
        Assert.Equal([s_most - 9, (BigInteger)990, null], OnRows(columns, rows, scan => Project(scan, ("x", Round(RoundMode.ToZero, 1)))).Select(static r => r[0]));
    }

    [Fact]
    public void AnOverflow_FailsTheQuery_OnlyWhereItsValueIsAsked()
    {
        (string, IArrowType)[] columns = [("a", new Decimal128Type(38, 0)), ("i", Int32Type.Default)];
        object?[][] rows = [[s_most, (BigInteger)99], [(BigInteger)5, (BigInteger)1], [null, (BigInteger)2]];
        ScalarExpr twice = Bin(BinaryOp.Add, Col("a"), Col("a")), small = Bin(BinaryOp.Lt, Col("i"), Lit(LiteralValue.NewInt32(10)));
        ScalarExpr kept = ScalarExpr.NewConditional(small, twice, Dec(0m)), other = ScalarExpr.NewConditional(ScalarExpr.NewUnary(UnaryOp.Not, small), Dec(0m), twice);
        string digits = new('9', 38);

        var error = Assert.Throws<OverflowException>(() => OnRows(columns, rows, scan => Project(scan, ("x", twice))));
        Assert.Equal($"{digits} + {digits} has more than the 38 digits a decimal holds at 0 decimal places: (col(\"a\") + col(\"a\"))", error.Message);
        // A branch the row does not take, then or else, also within another.
        Assert.Equal([BigInteger.Zero, (BigInteger)10, null], OnRows(columns, rows, scan => Project(scan, ("x", kept))).Select(static r => r[0]));
        Assert.Equal([BigInteger.Zero, (BigInteger)10, null], OnRows(columns, rows, scan => Project(scan, ("x", other))).Select(static r => r[0]));
        ScalarExpr nested = ScalarExpr.NewConditional(Bin(BinaryOp.Gt, Col("i"), Lit(LiteralValue.NewInt32(0))), kept, twice);
        Assert.Equal([BigInteger.Zero, (BigInteger)10, null], OnRows(columns, rows, scan => Project(scan, ("x", nested))).Select(static r => r[0]));
        // Also where the conditional is a filter, or the test of another.
        ScalarExpr isPositive = ScalarExpr.NewConditional(small, Bin(BinaryOp.Gt, twice, Dec(0m)), Lit(LiteralValue.NewBool(false)));
        Assert.Equal([(BigInteger)5], OnRows(columns, rows, scan => LogicalPlan.NewFilter(scan, isPositive)).Select(static r => r[0]));
        Assert.Equal([BigInteger.Zero, BigInteger.One, BigInteger.Zero], OnRows(columns, rows, scan => Project(scan, ("x", ScalarExpr.NewConditional(isPositive, Dec(1m), Dec(0m))))).Select(static r => r[0]));
        // What a failed value leaves behind does not fail what is computed from it.
        ScalarExpr few = Cast(Bin(BinaryOp.Multiply, Col("a"), Dec(0.1m)), Type(5, 0), true);
        Assert.Throws<OverflowException>(() => OnRows(columns, rows, scan => Project(scan, ("x", few))));
        ScalarExpr shorter = Cast(Cast(Bin(BinaryOp.Divide, Col("a"), Dec(10.0m)), Type(5, 0), true), Type(38, 33), true);
        Assert.Equal([BigInteger.Zero, BigInteger.Zero, null], OnRows(columns, [[Pow(36), (BigInteger)99], .. rows[1..]], scan => Project(scan, ("x", ScalarExpr.NewConditional(small, shorter, Dec(0m))))).Select(static r => r[0]));
        // Computed for a branch, it is not known for every row.
        Assert.Throws<OverflowException>(() => OnRows(columns, rows, scan => Project(scan, ("x", kept), ("y", twice))));
        Assert.Throws<OverflowException>(() => OnRows(columns, rows, scan => Project(scan, ("y", twice), ("x", kept))));
        Assert.Throws<OverflowException>(() => OnRows(columns, rows, scan => Project(scan, ("x", ScalarExpr.NewConditional(small, Dec(0m), twice)))));
        // A row filtered out before, whether the rows are compacted or not; no operand of COALESCE or AND shields another.
        foreach (double compactBelow in (double[])[0, 1])
            Assert.Equal([(BigInteger)10, null], OnRows(columns, rows, scan => Project(LogicalPlan.NewFilter(scan, small), ("x", twice)), new(CompactBelow: compactBelow)).Select(static r => r[0]));
        Assert.Throws<OverflowException>(() => OnRows(columns, rows, scan => Project(scan, ("x", ScalarExpr.NewCoalesce(ListModule.OfArray([Col("a"), twice]))))));
        Assert.Throws<OverflowException>(() => OnRows(columns, rows, scan => LogicalPlan.NewFilter(scan, Bin(BinaryOp.And, small, Bin(BinaryOp.Gt, twice, Dec(0m))))));
        // What no one reads is not computed.
        Assert.Equal(3, OnRows(columns, rows, scan => Project(Project(scan, ("x", twice), ("i", Col("i"))), ("i", Col("i")))).Count);
        // A literal that would fail does so on a row, not when the plan is bound.
        ScalarExpr tooLarge = Cast(Dec(1000m), Type(3, 0), true);
        Assert.Empty(OnRows(columns, [], scan => Project(scan, ("x", tooLarge))));
        Assert.StartsWith("1000 does not fit Decimal(3, 0)", Assert.Throws<OverflowException>(() => OnRows(columns, rows, scan => Project(scan, ("x", tooLarge)))).Message);
        Assert.Equal([null], OnRows(columns, rows[..1], scan => Project(scan, ("x", Cast(Dec(1000m), Type(3, 0), false))))[0]);
    }

    [Fact]
    public void CastsBetweenDecimalsAndNumbers()
    {
        (string, IArrowType)[] columns = [("d", new Decimal128Type(20, 2)), ("l", Int64Type.Default)];
        object?[][] rows = [[(BigInteger)(-12_599), (BigInteger)(-3)], [(BigInteger)30_000_000_000_00, (BigInteger)3_000_000_000], [null, null]];
        ScalarExpr d = Col("d"), l = Col("l");
        ScalarExpr Floating(LogicalType type) => ScalarExpr.NewFunction(ScalarFunction.DecimalToFloating, ListModule.OfArray([d]), type);
        List<object?[]> given = OnRows(columns, rows, scan => Project(scan,
            ("int32", Cast(d, LogicalTypes.Int32, false)), ("int64", Cast(d, LogicalTypes.Int64, true)), ("uint8", Cast(d, LogicalTypes.UInt8, false)),
            ("double", Floating(LogicalTypes.Float64)), ("float", Floating(LogicalTypes.Float32)),
            ("ofLong", Cast(l, Type(22, 3), true)), ("short", Cast(l, Type(4, 0), false)), ("sum", Bin(BinaryOp.Add, l, d))));
        Assert.Equal([(BigInteger)(-125), (BigInteger)(-125), null, -125.99, -125.99f, (BigInteger)(-3000), (BigInteger)(-3), (BigInteger)(-12_899)], given[0]);
        Assert.Equal([null, (BigInteger)30_000_000_000, null, 3e10, 3e10f, (BigInteger)3_000_000_000_000, null, (BigInteger)33_000_000_000_00], given[1]);
        Assert.All(given[2], Assert.Null);

        string Fails(ScalarExpr e) => Assert.Throws<OverflowException>(() => OnRows(columns, rows, scan => Project(scan, ("x", e)))).Message;
        Assert.Equal("30000000000.00 is outside the range of Int32: CAST(col(\"d\") AS Int32 STRICT)", Fails(Cast(d, LogicalTypes.Int32, true)));
        Assert.Equal("3000000000 is outside the range of Int32: CAST(col(\"l\") AS Int32 STRICT)", Fails(Cast(l, LogicalTypes.Int32, true)));
        Assert.Equal("-3 is outside the range of UInt32: CAST(col(\"l\") AS UInt32 STRICT)", Fails(Cast(l, LogicalTypes.UInt32, true)));
        // A non-strict cast of integers wraps, as .NET's.
        Assert.Equal((BigInteger)unchecked((int)3_000_000_000), OnRows(columns, rows, scan => Project(scan, ("x", Cast(l, LogicalTypes.Int32, false))))[1][0]);
    }

    [Fact]
    public void DigitsASourceDidNotPromise_AreRefused()
    {
        using RecordBatch batch = Batch([("d", new Decimal128Type(20, 2))], [[(BigInteger)1]]);
        MemoryBatchSource source = new("liar", new Schema([new Field("d", new Decimal128Type(5, 2), true)], null), [batch]);
        Assert.Contains("gave column 'd' as Decimal(20, 2), not Decimal(5, 2)", Assert.Throws<InvalidDataException>(() => Run(Scan(source), source)).Message);
    }

    /// <summary>Literals of one value are not one literal: the scale of a decimal is that of its quotients, a zero has a sign.</summary>
    [Fact]
    public void LiteralsOfOneValue_KeepTheirScaleAndSign()
    {
        (string, IArrowType)[] columns = [("i", Int32Type.Default)];
        object?[][] rows = [[(BigInteger)99], [BigInteger.One]];
        ScalarExpr Third(decimal three) => Bin(BinaryOp.Divide, Col("i"), Dec(three));
        List<object?[]> given = OnRows(columns, rows, scan => Project(scan, ("x", Third(3.0m)), ("y", Third(3.00m)), ("sum", Bin(BinaryOp.Add, Third(3.0m), Third(3.00m))), ("lit", Dec(3.00m)), ("more", Bin(BinaryOp.Add, Col("i"), Dec(3.0m)))));
        Assert.Equal([(BigInteger)3, (BigInteger)33, (BigInteger)63, (BigInteger)300, (BigInteger)40], given[1]);
        List<object?[]> zeros = OnRows(columns, rows, scan => Project(scan, ("x", Lit(LiteralValue.NewFloat64(0.0))), ("y", Lit(LiteralValue.NewFloat64(-0.0)))));
        Assert.Equal([false, true], zeros[0].Select(static z => double.IsNegative((double)z!)));
    }

    [Fact]
    public void ANullBranch_HasTheTypeOfTheOther()
    {
        (string, IArrowType)[] columns = [("d", new Decimal128Type(10, 2)), ("b", BooleanType.Default)];
        ScalarExpr chosen = ScalarExpr.NewConditional(Col("b"), Lit(LiteralValue.NewNull(Type(10, 6))), Col("d"));
        // Run compares each column's type with the declared one.
        List<object?[]> given = OnRows(columns, [[(BigInteger)150, true], [(BigInteger)150, false]], scan => Project(scan, ("x", chosen), ("y", Bin(BinaryOp.Add, chosen, Col("d")))));
        Assert.Equal([null, null], given[0]);
        Assert.Equal([(BigInteger)150, (BigInteger)300], given[1]);
    }

    /// <summary>
    /// .NET's decimals are of 18 places, whatever the column has: what is computed with fewer (its values, sums, doubles) is what those give, and fails where those have no room.
    /// </summary>
    [Fact]
    public void NumbersGivenMorePlacesThanTheyNeed_AreWhatTheyAreWithThem()
    {
        (string, IArrowType)[] columns = [("q", Int64Type.Default), ("p", new Decimal128Type(7, 2)), ("t", new Decimal128Type(15, 2)), ("b", BooleanType.Default)];
        static ScalarExpr Wide(ScalarExpr e) => Cast(e, Type(38, 18), true);
        static ScalarExpr Sum(ScalarExpr e, AggKind? kind = null) => ScalarExpr.NewAggregation(kind ?? AggKind.Sum, Microsoft.FSharp.Core.FSharpOption<ScalarExpr>.Some(e), false);
        static ScalarExpr Double(ScalarExpr e) => ScalarExpr.NewFunction(ScalarFunction.DecimalToFloating, ListModule.OfArray([e]), LogicalTypes.Float64);
        ScalarExpr q = Wide(Col("q")), p = Wide(Col("p")), t = Wide(Col("t")), one = Dec(1.000m);
        ScalarExpr times = Bin(BinaryOp.Multiply, q, p), less = Bin(BinaryOp.Multiply, p, Bin(BinaryOp.Subtract, Wide(one), p)), taxed = Bin(BinaryOp.Multiply, less, Bin(BinaryOp.Add, Wide(one), t));
        ScalarExpr some = ScalarExpr.NewConditional(Col("b"), less, Wide(Dec(0m)));
        BigInteger unit = BigInteger.Pow(10, 18);
        for (int round = 0; round < 40; round++)
        {
            Random random = new(round);
            object?[][] rows = [.. Enumerable.Range(0, random.Next(1, 200)).Select(_ => (object?[])
            [
                random.Next(9) == 0 ? null : (BigInteger)random.NextInt64(-100_000, 100_000),
                random.Next(9) == 0 ? null : (BigInteger)random.Next(-9_999_999, 9_999_999),
                random.Next(9) == 0 ? null : (BigInteger)random.NextInt64(-1000, round % 2 == 0 ? 1000 : 99_999_999),
                random.Next(9) == 0 ? null : random.Next(2) == 0,
            ])];
            // The oracle: with 18 places all the way.
            static BigInteger? Q(object?[] r) => r[0] is BigInteger v ? v * BigInteger.Pow(10, 18) : null;
            static BigInteger? Cents(object? v) => v is BigInteger n ? n * BigInteger.Pow(10, 16) : null;
            BigInteger? Times(object?[] r) => Q(r) * Cents(r[1]) / unit;
            BigInteger? Less(object?[] r) => Cents(r[1]) * (unit - Cents(r[1])) / unit;
            BigInteger? Taxed(object?[] r) => Less(r) * (unit + Cents(r[2])) / unit;
            BigInteger Total(Func<object?[], BigInteger?> value) => rows.Aggregate(BigInteger.Zero, (sum, r) => sum + (value(r) ?? 0));
            List<object?[]> values = OnRows(columns, rows, scan => Project(scan, ("a", times), ("b", less), ("c", taxed)));
            Assert.Equal(rows.Select(r => (Times(r), Less(r), Taxed(r))), values.Select(static r => ((BigInteger?)r[0], (BigInteger?)r[1], (BigInteger?)r[2])));
            object?[] sums = OnRows(columns, rows, scan => Project(scan, ("a", Sum(times)), ("b", Sum(less)), ("c", Sum(taxed)), ("d", Sum(some)), ("e", Sum(times, AggKind.SumOrNull)), ("f", Sum(q)))).Single();
            Assert.Equal([Total(Times), Total(Less), Total(Taxed), Total(r => r[3] is true ? Less(r) : 0), rows.Any(r => Times(r) is not null) ? Total(Times) : null, Total(Q)], sums);
        }
        // Room for 38 digits with the 18 places: 10^20 has none.
        object?[][] edge = [[BigInteger.Pow(10, 17), (BigInteger)99_999, null, true]], beyond = [[BigInteger.Pow(10, 17), (BigInteger)100_000, null, true]];
        Assert.Equal(BigInteger.Pow(10, 33) * 99_999, OnRows(columns, edge, scan => Project(scan, ("a", Sum(times)))).Single()[0]);
        foreach (ScalarExpr e in (ScalarExpr[])[times, Sum(times), Double(times), Bin(BinaryOp.Gt, times, Dec(0m))])
            Assert.StartsWith("100000000000000000 * 1000.00 has more than the 38 digits a decimal holds at 18 decimal places", Assert.Throws<OverflowException>(() => OnRows(columns, beyond, scan => Project(scan, ("a", e)))).Message);
        // Two that have it, whose sum has not.
        Assert.Throws<OverflowException>(() => OnRows(columns, [edge[0], edge[0]], scan => Project(scan, ("a", Sum(times)))));
    }

    [Fact]
    public void WhatIsRefused_IsNamedOnce_AllOfIt()
    {
        MemoryBatchSource source = new("t", new Schema([new Field("d", new Decimal128Type(38, 2), true), new Field("e", new Decimal128Type(38, 2), true), new Field("n", new Decimal128Type(10, -2), true), new Field("b", BooleanType.Default, true)], null), []);
        string[] Refused(ScalarExpr e) => [.. Assert.Throws<UnsupportedPlanException>(() => CompiledQuery.Create(Project(Scan(source), ("x", e)), [SourceBinding.NewTable(source)])).Parts];
        ScalarExpr d = Col("d"), e = Col("e"), n = Col("n"), unknownD = Unknown(d), unknownE = Unknown(e);
        static ScalarExpr Unknown(ScalarExpr x) => ScalarExpr.NewFunction(ScalarFunction.NewCustom("no_such_function"), ListModule.OfArray([x]), Type(38, 2));
        Assert.Equal(2, Refused(Bin(BinaryOp.Add, unknownD, unknownE)).Length);
        Assert.Equal(2, Refused(Bin(BinaryOp.Lt, unknownD, Cast(unknownE, Type(38, 4), false))).Length);
        Assert.Single(Refused(ScalarExpr.NewConditional(Bin(BinaryOp.Gt, unknownD, Dec(1m)), Bin(BinaryOp.Add, d, e), Dec(0m))));
        // A negative scale, which nothing computes with.
        ScalarExpr toDouble = ScalarExpr.NewFunction(ScalarFunction.DecimalToFloating, ListModule.OfArray([n]), LogicalTypes.Float64);
        foreach (ScalarExpr scaled in (ScalarExpr[])[ScalarExpr.NewConditional(Col("b"), n, d), ScalarExpr.NewCoalesce(ListModule.OfArray([n, d])), Bin(BinaryOp.Lt, n, d), Bin(BinaryOp.Add, n, d), Cast(n, Type(38, 2), false), toDouble])
            Assert.NotEmpty(Refused(scaled));
    }

    /// <summary>A CASE of many branches, and an expression that reads what it is made of twice, take no time that doubles with each level.</summary>
    [Fact]
    public void DeepExpressions_AreBoundAndNamedInTime()
    {
        (string, IArrowType)[] columns = [("i", Int32Type.Default), ("d", new Decimal128Type(5, 0))];
        ScalarExpr chain = Col("i");
        for (int level = 0; level < 60; level++) chain = ScalarExpr.NewConditional(Bin(BinaryOp.Gt, Col("i"), Lit(LiteralValue.NewInt32(level))), Lit(LiteralValue.NewInt32(level)), chain);
        Assert.Equal((BigInteger)118, OnRows(columns, [[(BigInteger)500, BigInteger.One]], scan => Project(scan, ("x", Cast(Bin(BinaryOp.Add, chain, chain), LogicalTypes.Int64, true))))[0][0]);
        var error = Assert.Throws<OverflowException>(() => OnRows(columns, [[BigInteger.One, BigInteger.One]], scan =>
        {
            for (int level = 0; level < 60; level++) scan = Project(scan, ("d", Bin(BinaryOp.Subtract, Col("d"), Col("d"))));
            return Project(scan, ("x", Cast(Bin(BinaryOp.Add, Col("d"), Dec(1000m)), Type(2, 0), true)));
        }));
        Assert.Equal("1000 does not fit Decimal(2, 0): an expression of more than 200 parts", error.Message);
    }
}
