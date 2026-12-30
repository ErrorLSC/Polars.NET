using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Seseragi.Files.Tests;

namespace Inazuma.Tests;

// As-of joins: each left row with the nearest right one.
public sealed partial class PlanTests
{
    private static LogicalPlan AsOf(LogicalPlan left, LogicalPlan right, AsofKind kind, AsofStrategy strategy, string on, string[] by, bool allowEq = true, bool ordered = true, AsofTolerance? tolerance = null, string? rightOn = null) =>
        LogicalPlan.NewJoinAsOf(left, right, new(kind, Col(on), Col(rightOn ?? on), ListModule.OfSeq(by.Select(Col)), ListModule.OfSeq(by.Select(Col)), strategy, tolerance is null ? null : FSharpOption<AsofTolerance>.Some(tolerance), allowEq, false, ordered, FSharpOption<string>.Some("_of")));

    /// <summary>Every kind, strategy and type of key, over random plans and beneath them, on one thread and on more, against a look at every right row.</summary>
    [Fact]
    public void RandomAsOfJoins_GiveWhatTheModelGives()
    {
        AsofKind[] kinds = [AsofKind.Inner, AsofKind.Left, AsofKind.Right, AsofKind.Full, AsofKind.Semi, AsofKind.Anti];
        AsofStrategy[] strategies = [AsofStrategy.Backward, AsofStrategy.Forward, AsofStrategy.Nearest];
        string[] ons = ["I", "L", "S", "U", "F", "D", "Day", "At", "M"], bys = ["T", "I", "B", "S", "V", "Day"];
        int[] lengths = [0, 1, 64, 65, 200, 400];
        List<string> wrong = [];
        long compared = 0;
        for (int round = 0; round < 240; round++)
        {
            Random random = new(61000000 + round);
            Row[] rows = [.. Enumerable.Range(0, lengths[random.Next(lengths.Length)]).Select(_ => Tables.Random(random, random.Next(3) * 0.2))];
            s_start = Start(rows);
            var (left, model) = (Scan(), s_start);
            if (random.Next(3) == 0) (left, model) = Grow(random, left, model);
            string on = ons[random.Next(ons.Length)];
            string[] by = [.. bys.Except([on]).OrderBy(_ => random.Next()).Take(random.Next(3))];
            if (!by.Append(on).All(name => model.Columns.Any(c => c.Name == name && c.Type.Equals(s_start.Columns.Find(o => o.Name == name).Type)))) (left, model) = (Scan(), s_start);
            var (right, other) = (Scan(), s_start);
            if (random.Next(2) == 0)
            {
                ScalarExpr predicate = new RandomExpressions(random).Of(LogicalTypes.Boolean, other.Columns, 2);
                (right, other) = (LogicalPlan.NewFilter(right, predicate), other with { Rows = [.. other.Rows.Where(r => IrEvaluator.Eval(predicate, other.At(r)) is true)] });
            }
            AsofKind kind = kinds[round % kinds.Length];
            AsofStrategy strategy = strategies[random.Next(3)];
            bool allowEq = random.Next(3) > 0, ordered = random.Next(3) > 0;
            var (tolerance, within) = random.Next(3) > 0 ? (null, null) : on switch
            {
                "Day" => (AsofTolerance.NewDuration(TimeSpan.FromHours(50)), (object?)2m),
                "At" => (AsofTolerance.NewDuration(TimeSpan.FromMicroseconds(1.5)), 10m), // in ticks
                "F" or "D" => (AsofTolerance.NewFloat(0.5), 0.5),
                _ => (AsofTolerance.NewInteger(2), 2m),
            };
            LogicalPlan plan = AsOf(left, right, kind, strategy, on, by, allowEq, ordered, tolerance);
            Model result = Expected();
            if (result.Columns.DistinctBy(static c => c.Name).Count() < result.Columns.Count) continue;
            if (random.Next(3) == 0) (plan, result) = Grow(random, plan, result);
            EngineOptions options = new(BlockRows: random.Next(2) == 0 ? 64 : 128, CompactBelow: random.Next(3) * 0.5, BatchRows: random.Next(2) == 0 ? 1 : 65536, Threads: random.Next(2) == 0 ? 1 : 4, MorselRows: 128, RowsApart: random.Next(2) * 7);
            try
            {
                List<object?[]> actual = WithRows(random, rows, source => Tables.Run(plan, source, options));
                compared += actual.Count;
                if (Difference(result, actual) is { } difference) wrong.Add($"round {round}: {difference}\n{IrOps.Format(plan)}");
            }
            catch (Exception e)
            {
                wrong.Add($"round {round}: {e}\n{IrOps.Format(plan)}");
            }

            Model Expected()
            {
                object?[]?[] matches = [.. model.Rows.Select(l => Nearest(l))];
                HashSet<object?[]> taken = new(matches.OfType<object?[]>(), ReferenceEqualityComparer.Instance);
                bool inOrder = ordered && model.InOrder;
                if (kind.IsSemi || kind.IsAnti) return model with { Rows = [.. model.Rows.Where((_, i) => matches[i] is null == kind.IsAnti)], InOrder = inOrder };
                object?[] noLeft = new object?[model.Columns.Count], noRight = new object?[other.Columns.Count];
                List<object?[]> joined = [.. model.Rows.Index().Where(l => matches[l.Index] is not null || kind.IsLeft || kind.IsFull).Select(l => (object?[])[.. l.Item, .. matches[l.Index] ?? noRight])];
                if (kind.IsRight || kind.IsFull) joined.AddRange(other.Rows.Where(r => !taken.Contains(r)).Select(r => (object?[])[.. noLeft, .. r]));
                return new([.. model.Columns, .. other.Columns.Select(c => (model.Columns.Exists(m => m.Name == c.Name) ? c.Name + "_of" : c.Name, c.Type))], joined) { InOrder = inOrder };
            }

            object?[]? Nearest(object?[] l)
            {
                object?[]? best = null;
                if (Number(model.At(l)(on)) is not { } want || by.Any(name => model.At(l)(name) is null)) return null;
                foreach (object?[] r in other.Rows)
                {
                    if (Number(other.At(r)(on)) is not { } value || !by.All(name => Equals(model.At(l)(name), other.At(r)(name)))) continue;
                    int order = Compare(value, want);
                    if (order == 0 && !allowEq || order > 0 && strategy.IsBackward || order < 0 && strategy.IsForward || within is not null && Compare(Apart(value, want), within) > 0) continue;
                    if (best is not null)
                    {
                        object before = Number(other.At(best)(on))!;
                        int better = strategy.IsForward || order > 0 && Compare(before, want) > 0 ? Compare(before, value) : strategy.IsNearest && order * Compare(before, want) <= 0 && Compare(Apart(before, want), Apart(value, want)) is not 0 and var nearer ? nearer : Compare(value, before);
                        if (better < 0 || better == 0 && strategy.IsForward) continue;
                    }
                    best = r;
                }
                return best;
            }
        }
        if (wrong.Count > 0) Assert.Fail($"{wrong.Count} plans went wrong:\n{string.Join("\n\n", wrong.OrderBy(static w => w.Length).Take(4))}");
        Assert.True(compared > 7_000, $"only {compared} rows were compared");

        // Doubles, or decimals; a NaN is above all.
        static object? Number(object? value) => value switch
        {
            null => null,
            float f => (double)f,
            double => value,
            DateOnly day => (decimal)day.DayNumber,
            DateTime at => (decimal)at.Ticks,
            _ => Convert.ToDecimal(value),
        };

        static int Compare(object a, object b) => a is double x && b is double y ? double.IsNaN(x) ? double.IsNaN(y) ? 0 : 1 : double.IsNaN(y) ? -1 : x.CompareTo(y) : ((decimal)a).CompareTo((decimal)b);

        static object Apart(object a, object b)
        {
            if (a is not double x || b is not double y) return Math.Abs((decimal)a - (decimal)b);
            double apart = Compare(a, b) == 0 ? 0 : Math.Abs(x - y);
            return double.IsNaN(apart) ? double.PositiveInfinity : apart;
        }
    }

    /// <summary>On keys of two types meet in one that holds both; what cannot be ordered or measured so is refused by name.</summary>
    [Fact]
    public void AsOfKeys_OfTwoTypes_AndThoseRefused()
    {
        Row[] rows = [.. Enumerable.Range(0, 100).Select(static i => new Row(i, i * 3, (short)i, null, null, i, $"{i}", null, null, null, null, i / 2m))];
        WithRows(new Random(1), rows, source =>
        {
            LogicalPlan wide = Project(AsOf(Scan(), Scan(), AsofKind.Left, AsofStrategy.Backward, "S", [], rightOn: "L"), ("I", Col("I")), ("L_of", Col("L_of")));
            Assert.Equal(rows.Select(static r => (object?)(long)(r.I! / 3 * 3)), Tables.Run(wide, source).Select(static r => r[1]));
            LogicalPlan exact = Project(AsOf(Scan(), Scan(), AsofKind.Left, AsofStrategy.Forward, "I", [], rightOn: "M", tolerance: AsofTolerance.NewInteger(0)), ("M_of", Col("M_of")));
            Assert.Equal(rows.Select(static r => r.I < 50 ? (object?)(decimal)r.I! : null), Tables.Run(exact, source).Select(static r => r[0]));
            Refused(AsOf(Scan(), Scan(), AsofKind.Left, AsofStrategy.Backward, "T", []), "an on key of ");
            Refused(AsOf(Scan(), Scan(), AsofKind.Left, AsofStrategy.Backward, "I", [], rightOn: "D"), "keys of int32 and double");
            Refused(AsOf(Scan(), Scan(), AsofKind.Left, AsofStrategy.Backward, "At", [], tolerance: AsofTolerance.NewBackendText("2h")), "a tolerance of the text '2h'");
            Refused(AsOf(Scan(), Scan(), AsofKind.Left, AsofStrategy.Backward, "I", [], tolerance: AsofTolerance.NewDuration(TimeSpan.FromHours(1))), "a tolerance of the time 01:00:00 for an on key of int32");
            Refused(AsOf(Scan(), Scan(), AsofKind.Left, AsofStrategy.Backward, "I", [], tolerance: AsofTolerance.NewInteger(-1)), "a tolerance of -1");
            return 0;

            void Refused(LogicalPlan plan, string why) => Assert.Contains(why, Assert.Throws<UnsupportedPlanException>(() => CompiledQuery.Create(plan, [SourceBinding.NewTable(source)])).Message);
        });
    }

    /// <summary>Without a right row no left one is read where only matches come out.</summary>
    [Fact]
    public void AnAsOfJoinWithoutRightRows_SparesTheLeftSide() => WithRows(new Random(2), Thousands[..300], source =>
    {
        LogicalPlan none = LogicalPlan.NewFilter(Scan(), Bin(BinaryOp.Lt, Col("I"), Int(0))), other = LogicalPlan.NewScan(LogicalPlanSource.NewSlot(1), Tables.Schema);
        foreach (var (kind, rows) in ((AsofKind, int)[])[(AsofKind.Inner, 0), (AsofKind.Right, 0), (AsofKind.Semi, 0), (AsofKind.Left, 300), (AsofKind.Full, 300), (AsofKind.Anti, 300)])
        foreach (string[] by in (string[][])[[], ["S"]])
        {
            Counting probed = new(source, times: 1);
            LogicalPlan plan = AsOf(other, none, kind, AsofStrategy.Backward, "I", by);
            Assert.Equal(rows, Tables.Run(CompiledQuery.Create(plan, [SourceBinding.NewTable(source), SourceBinding.NewTable(probed)], SideBySide), plan).Count);
            Assert.Equal(rows == 0 ? 0 : 1, probed.Closed);
        }
        return 0;
    });
}
