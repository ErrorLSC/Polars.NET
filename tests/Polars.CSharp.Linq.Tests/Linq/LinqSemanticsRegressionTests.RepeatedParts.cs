#nullable enable annotations
using System.Linq.Expressions;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Polars.CSharp.Linq;
using Polars.NET.Core.Linq.Backend;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Expressions that read a part many times: an Expression instance in several places (as expression builders make), or
/// values a translation reads twice. Written out, the part is copied once per path to it, 2^k copies for k levels; the
/// plan computes each such part once, in a column (CommonSubexpressions), and stays small (2026-12-15).
/// </summary>
public partial class LinqSemanticsRegressionTests
{
    /// <summary><paramref name="inner"/> under <paramref name="step"/> <paramref name="times"/> times, each level's value
    /// one node in every place the step reads it.</summary>
    private static Expression<Func<ScRow, T>> Nested<T>(Expression<Func<ScRow, T>> inner, Expression<Func<T, T>> step, int times)
    {
        var body = inner.Body;
        for (int i = 0; i < times; i++) body = new Replace(step.Parameters[0], body).Visit(step.Body);
        return Expression.Lambda<Func<ScRow, T>>(body, inner.Parameters);
    }

    private sealed class Replace(ParameterExpression parameter, Expression value) : ExpressionVisitor
    {
        protected override Expression VisitParameter(ParameterExpression node) => node == parameter ? value : node;
    }

    /// <summary>The plan, which holds each repeated part once: written out, it would hold millions of nodes.</summary>
    private static string SmallPlan<T>(IQueryable<T> query)
    {
        var plan = LogicalPlanOf(query);
        Assert.True(plan.Length < 20_000, $"a plan of {plan.Length} characters:\n{plan[..Math.Min(plan.Length, 2_000)]}");
        Assert.Contains("__cse_", plan);
        return plan;
    }

    [Fact]
    public void A_Date_Read_At_Every_Level_Is_Computed_Once_Per_Level()
    {
        // Shared 4 took 14 s in the engine's planner, each level reading its date some eight times.
        var first = Nested(x => x.At.AddHours(x.Id % 50), t => t.AddDays(1 - t.Day), 6);
        AssertScalars(q => q.Select(first));
        using var frame = DataFrame.From(ScRows);
        SmallPlan(frame.AsQueryable<ScRow>().Select(first));
    }

    [Fact]
    public void A_Number_Read_Twice_At_Every_Level_Is_Computed_Once_Per_Level()
    {
        var doubled = Nested(x => x.I % 7, a => a + a, 12);
        AssertScalars(q => q.Select(doubled));
        var branching = Nested(x => (long)x.I, e => e > 0 ? e + 1 : e * 2, 7);
        AssertScalars(q => q.Select(branching));
        using var frame = DataFrame.From(ScRows);
        SmallPlan(frame.AsQueryable<ScRow>().Select(branching));
    }

    [Fact]
    public void A_Repeated_Part_Of_A_Filter_Leaves_The_Rows_As_They_Were()
    {
        // The temporary columns of a filter are not columns of its rows.
        var test = Nested(x => (long)x.I, e => e > 0 ? e + 1 : e * 2, 7);
        var keep = Expression.Lambda<Func<ScRow, bool>>(Expression.GreaterThan(test.Body, Expression.Constant(3L)), test.Parameters);
        AssertScalars(q => q.Where(keep));
        AssertScalars(q => q.Where(keep).Select(x => new { x.Id, x.At }));
        var date = Nested(x => x.At.AddHours(x.Id % 50), t => t.AddDays(1 - t.Day), 6);
        var early = Expression.Lambda<Func<ScRow, bool>>(Expression.LessThan(date.Body, Expression.Constant(new DateTime(2001, 1, 1))), date.Parameters);
        AssertScalars(q => q.Where(early));
        using var frame = DataFrame.From(ScRows);
        SmallPlan(frame.AsQueryable<ScRow>().Where(keep));
        using var kept = frame.AsQueryable<ScRow>().Where(keep).ToDataFrame();
        Assert.Equal(frame.Columns, kept.Columns);
    }

    [Fact]
    public void A_Repeated_Part_Beside_The_Whole_Row_Leaves_The_Row_As_It_Was()
    {
        // The value is a column added to the row's own (WithColumns), whose temporary columns are not the row's.
        var value = Nested(x => (long)x.I, e => e > 0 ? e + 1 : e * 2, 7);
        var beside = Expression.Lambda<Func<ScRow, (ScRow Row, long V)>>(
            Expression.New(typeof((ScRow, long)).GetConstructor([typeof(ScRow), typeof(long)])!, value.Parameters[0], value.Body),
            value.Parameters);
        AssertScalars(q => q.Select(beside));
        AssertScalars(q => q.Select(beside).Where(p => p.V > 3).Select(p => p.Row));
        // Beside rows without a repeated part: both sides have the same columns.
        AssertScalars(q => q.Select(beside).Concat(q.Select(x => new ValueTuple<ScRow, long>(x, 0L))).Select(p => p.Item2));
        using var frame = DataFrame.From(ScRows);
        SmallPlan(frame.AsQueryable<ScRow>().Select(beside));
        using var rows = frame.AsQueryable<ScRow>().Select(beside).Where(p => p.V > 3).Select(p => p.Row).ToDataFrame();
        Assert.Equal(frame.Columns, rows.Columns);
        using var pairs = frame.AsQueryable<ScRow>().Select(beside).ToDataFrame();
        Assert.DoesNotContain(pairs.Columns, c => c.StartsWith("__cse_", StringComparison.Ordinal));
    }

    [Fact]
    public void A_Repeated_Part_Is_Computed_Once_Only_When_That_Saves_Enough()
    {
        // f(e) = e > 0 ? e + 1 : e * 2 nested: at 2 levels the repeats save 26 nodes, less than a column costs; at 3, 92.
        using var frame = DataFrame.From(ScRows);
        Assert.DoesNotContain("__cse_", LogicalPlanOf(frame.AsQueryable<ScRow>().Select(Nested(x => (long)x.I, e => e > 0 ? e + 1 : e * 2, 2))));
        Assert.Contains("__cse_", LogicalPlanOf(frame.AsQueryable<ScRow>().Select(Nested(x => (long)x.I, e => e > 0 ? e + 1 : e * 2, 3))));
    }

    [Fact]
    public void A_Callback_In_A_Repeated_Part_Runs_In_Every_Place_It_Is_Written()
    {
        // A callback runs once for each place it is written in, as in memory: 2^7 places, each for every row.
        int Calls(IQueryable<ScRow> rows)
        {
            int calls = 0;
            int Counted(int v)
            {
                Interlocked.Increment(ref calls);
                return v % 3;
            }
            Func<int, int> counted = Counted;
            _ = rows.Select(Nested(x => counted(x.I), a => a + a, 7)).ToList();
            return calls;
        }
        using var frame = DataFrame.From(ScRows);
        Assert.Equal(Calls(ScRows.AsQueryable()), Calls(frame.AsQueryable<ScRow>()));
        // In the engine's plan, not run on the client.
        Func<int, int> callback = v => v % 3;
        Assert.Contains("UDF:", LogicalPlanOf(frame.AsQueryable<ScRow>().Select(Nested(x => callback(x.I), a => a + a, 7))));
    }

    [Fact]
    public void A_Repeated_Part_Inside_A_Window_Stays_In_It()
    {
        // The shift reads the rows of its partition: computed on its own, it would read the rows before it in the frame.
        using var frame = DataFrame.From(ScRows);
        var shifted = frame.AsQueryable<ScRow>().OrderBy(x => x.Id).Select(x => ((double?)x.D).Shift(1).Over(x.I % 2, x.Id) ?? -1.0).ToList();
        var repeated = frame.AsQueryable<ScRow>().OrderBy(x => x.Id).Select(Nested(x => ((double?)x.D).Shift(1).Over(x.I % 2, x.Id) ?? -1.0, e => e + e, 7)).ToList();
        Assert.Equal(shifted.Select(v => v * 128), repeated);
    }

    [Fact]
    public void A_Repeated_Part_Of_The_Elements_Of_A_List_Stays_With_Them()
    {
        // Read in the lambda over a list's elements, the part is of each element, not of the row.
        Expression<Func<string, string>> element = p => p.ToUpper();
        Expression<Func<string, string>> step = s => s + "-" + s;
        var body = element.Body;
        for (int i = 0; i < 6; i++) body = new Replace(step.Parameters[0], body).Visit(step.Body);
        var each = Expression.Lambda<Func<string, string>>(body, element.Parameters);
        Expression<Func<ScRow, string[]>> parts = x => x.S.Split(',', StringSplitOptions.None);
        var joined = Expression.Lambda<Func<ScRow, string>>(
            Expression.Call(
                typeof(string).GetMethod(nameof(string.Join), [typeof(string), typeof(IEnumerable<string>)])!,
                Expression.Constant("|"),
                Expression.Call(typeof(Enumerable), nameof(Enumerable.Select), [typeof(string), typeof(string)], parts.Body, each)),
            parts.Parameters);
        AssertScalars(q => q.Select(joined));
    }

    [Fact]
    public void A_Filter_Over_Plain_Columns_Still_Reaches_The_Rows_Below_A_Repeated_Part()
    {
        var paired = Paired(Nested(x => (long)x.I, e => e > 0 ? e + 1 : e * 2, 7));
        AssertScalars(q => q.Select(paired).Where(r => r.Id > 1));
        using var frame = DataFrame.From(ScRows);
        var plan = SmallPlan(frame.AsQueryable<ScRow>().Select(paired).Where(r => r.Id > 1));
        // The filter reads no temporary column: it goes past them, down to the rows.
        Assert.True(plan.IndexOf("Filter", StringComparison.Ordinal) > plan.LastIndexOf("__cse_", StringComparison.Ordinal), plan);
    }

    /// <summary>The row's id beside <paramref name="value"/>.</summary>
    private static Expression<Func<ScRow, (int Id, long V)>> Paired(Expression<Func<ScRow, long>> value) =>
        Expression.Lambda<Func<ScRow, (int, long)>>(
            Expression.New(typeof((int, long)).GetConstructor([typeof(int), typeof(long)])!, Expression.Property(value.Parameters[0], nameof(ScRow.Id)), value.Body),
            value.Parameters);

    [Fact]
    public void Chained_Selections_That_Read_The_Last_Value_Twice_Stay_Small()
    {
        // Each selection reads the one before twice; collapsing them into one writes the first out 2^k times.
        var query = (IQueryable<ScRow> q) => q
            .Select(x => new { x.Id, A = x.At.AddHours(x.I % 50) })
            .Select(r => new { r.Id, A = r.A.AddDays(1 - r.A.Day) })
            .Select(r => new { r.Id, A = r.A.AddDays(1 - r.A.Day) })
            .Select(r => new { r.Id, A = r.A.AddDays(1 - r.A.Day) })
            .Select(r => new { r.Id, A = r.A.AddDays(1 - r.A.Day) })
            .Select(r => new { r.Id, A = r.A.AddDays(1 - r.A.Day) });
        AssertScalars(query);
        using var frame = DataFrame.From(ScRows);
        SmallPlan(query(frame.AsQueryable<ScRow>()));
    }

    [Fact]
    public void A_Repeated_Checked_Part_Raises_Only_Where_It_Is_Reached()
    {
        // Computed once in a column for every row, a checked product keeps its guard: it raises only on the rows whose
        // branch reads it, as in place.
        var product = Nested(x => checked(x.I * 1_000_000_000), a => checked(a + a) / 2, 8);
        // Reached for -1 and 0 only: 2, 7 and 100 overflow.
        var guarded = Expression.Lambda<Func<ScRow, int>>(
            Expression.Condition(
                Expression.LessThan(Expression.Property(product.Parameters[0], nameof(ScRow.I)), Expression.Constant(2)),
                product.Body,
                Expression.Constant(0)),
            product.Parameters);
        AssertScalars(q => q.Select(guarded));
        using var frame = DataFrame.From(ScRows);
        SmallPlan(frame.AsQueryable<ScRow>().Select(guarded));
        // Reached where the product overflows: the query fails as in memory.
        Assert.Throws<OverflowException>(() => ScRows.AsQueryable().Select(product).ToList());
        Assert.Throws<OverflowException>(() => frame.AsQueryable<ScRow>().Select(product).ToList());
    }

    [Fact]
    public void Repeated_Parts_That_Differ_In_The_Sign_Of_A_Zero_Stay_Apart()
    {
        // 0.0 and -0.0 are equal as values, not as constants: 1 / (d * -0.0) is the other infinity.
        var positive = Nested(x => x.D * 0.0, e => e + e, 8);
        var negative = Nested(x => x.D * -0.0, e => e + e, 8);
        var x = positive.Parameters[0];
        var both = Expression.Lambda<Func<ScRow, (double, double)>>(
            Expression.New(typeof((double, double)).GetConstructor([typeof(double), typeof(double)])!,
                Expression.Divide(Expression.Constant(1.0), positive.Body),
                Expression.Divide(Expression.Constant(1.0), new Replace(negative.Parameters[0], x).Visit(negative.Body))),
            x);
        ScRow[] rows = [.. ScRows.Where(r => r.D > 0)];
        AssertScalars(q => q.Select(both), rows);
        Assert.All(rows.AsQueryable().Select(both), v => Assert.True(double.IsPositiveInfinity(v.Item1) && double.IsNegativeInfinity(v.Item2)));
    }

    [Fact]
    public void A_Captured_Value_In_A_Repeated_Part_Is_Read_Once()
    {
        // The captured value becomes a constant in one node, which every place still shares.
        int factor = 3;
        long offset = 5;
        var scaled = Nested(x => x.I * factor, a => a + a, 10);
        AssertScalars(q => q.Select(scaled));
        var branching = Nested(x => (long)x.I - offset, e => e > offset ? e + 1 : e * 2, 6);
        AssertScalars(q => q.Select(branching));
        using var frame = DataFrame.From(ScRows);
        SmallPlan(frame.AsQueryable<ScRow>().Select(scaled));
    }

    [Fact]
    public void A_Node_In_Several_Places_Is_Translated_Once()
    {
        // 2^12 paths, one translation per node: each level's operands are one object.
        Expression<Func<ScRow, int>> part = x => x.I % 7 * 3;
        var body = part.Body;
        for (int i = 0; i < 12; i++) body = Expression.Add(body, body);
        var schema = LogicalSchema.OfFields([Tuple.Create("I", LogicalTypes.Int32)]);
        var translated = QueryCompiler.TryTranslateScalar(PolarsQueryBackend.Instance, TranslationContext.NewEntity(part.Parameters[0].Name), schema, body);
        for (int level = 0; level < 12; level++)
        {
            var sum = Assert.IsType<ScalarExpr.Binary>(translated);
            Assert.Same(sum.left, sum.right);
            translated = sum.left;
        }
    }

    private static int Tenfold(int v) => v * 10;

    [Fact]
    public void A_Callback_In_Several_Places_Runs_Under_The_Guards_Of_Each()
    {
        // One call in two branches whose tests exclude each other: each place runs it where its own test holds. A method
        // of the user's (a captured delegate would be made a constant anew in each place, before translation).
        Expression<Func<ScRow, int>> call = x => Tenfold(x.I);
        var x = call.Parameters[0];
        var i = Expression.Property(x, nameof(ScRow.I));
        var both = Expression.Lambda<Func<ScRow, int>>(
            Expression.Add(
                Expression.Condition(Expression.GreaterThan(i, Expression.Constant(5)), call.Body, Expression.Constant(0)),
                Expression.Condition(Expression.LessThan(i, Expression.Constant(5)), call.Body, Expression.Constant(1))),
            x);
        AssertScalars(q => q.Select(both));
        // Beside a branch, on every row: where it divides by zero, the query fails.
        Func<int, int> divide = v => 100 / (v - 7);
        Expression<Func<ScRow, int>> risky = y => divide(y.I);
        var y = risky.Parameters[0];
        var guardedAndNot = Expression.Lambda<Func<ScRow, int>>(
            Expression.Add(
                Expression.Condition(Expression.NotEqual(Expression.Property(y, nameof(ScRow.I)), Expression.Constant(7)), risky.Body, Expression.Constant(0)),
                risky.Body),
            y);
        AssertScalars(q => q.Select(guardedAndNot), [.. ScRows.Where(r => r.I != 7)]);
        using var frame = DataFrame.From(ScRows);
        Assert.ThrowsAny<Exception>(() => ScRows.AsQueryable().Select(guardedAndNot).ToList());
        Assert.ThrowsAny<Exception>(() => frame.AsQueryable<ScRow>().Select(guardedAndNot).ToList());
    }

    [Fact]
    public void A_Subquery_In_Several_Places_Is_A_Subquery_In_Each()
    {
        AssertScalars(q =>
        {
            Expression<Func<ScRow, int>> below = x => q.Count(o => o.I < x.I);
            var twice = Expression.Lambda<Func<ScRow, int>>(Expression.Add(below.Body, Expression.Multiply(below.Body, Expression.Constant(10))), below.Parameters);
            return q.Select(twice);
        });
    }
}
