using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Joining;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Execution;

/// <summary>What a source is told of the joins its rows go to, once those have their build sides.</summary>
internal static class SourceAsk
{
    /// <summary>
    /// What the source of <paramref name="pipeline"/> is asked to filter by: the plan's filter, and the keys that joins on the way look for
    /// where they are few, or their range (other rows match none); and the tests it is handed beside that, each a join's own table to ask
    /// for the keys of its rows. The joins' build sides are among <paramref name="gathered"/>.
    /// </summary>
    public static (ScalarExpr? Filter, IReadOnlyList<IRowTest> Tests) Of(Stage stage, Pipeline pipeline, SharedRows?[] gathered, EngineOptions options)
    {
        ScalarExpr? asked = pipeline.Filter;
        List<IRowTest> tests = [];
        // The test that leaves the fewest rows, where those are few by how many of the source's values its keys are.
        (JoinKeyTest? Test, double Share) fewest = (null, MostFirst);
        // The share of them all the keys leave that the source is told, one by one or as a range: it filters by those first, before any test that leaves more.
        double told = 1;
        // Down the way of its rows, as far as one left out here is not missed: which of the registers there are columns of the source.
        Dictionary<int, SourceColumn> known = pipeline.Columns.ToDictionary(static c => c.Register);
        // (Nor where the first rows are counted: which those are the rows left out would change.)
        if (pipeline.Window is null && !pipeline.Columns.Any(static c => c.Ordinal == SourceColumn.RowNumber)) Walk();
        // A source of few rows is read in fewer pieces with a test than without one. Beside a filter of the plan, or keys asked for one by
        // one, the tests are handed in too: a source reads their columns after those of its filter, for the rows that keeps.
        // (The rows are asked for only where there is a test: a source may have to read for them.)
        if (tests.Count > 0 && pipeline.Source is ISourceStatistics { EstimatedRows: { } rows } && OptionModule.IsSome(rows) && rows.Value < options.KeyTestRows) tests.Clear();
        if (fewest.Test is { } first && fewest.Share < told && !tests.Any(static t => t.ComesFirst)) first.ComesFirst = true;
        return (asked, tests);

        JoinRows Built(int number) => (JoinRows)gathered[number]!.Blocks;

        void Walk()
        {
            for (Pipeline at = pipeline; ;)
            {
                foreach (Step step in at.Steps)
                {
                    // (A column named in another width than the source is to give it in: a test is asked of it as it is named.)
                    if (step is WidenStep widened && known.TryGetValue(widened.Source, out SourceColumn? narrow)) known[widened.Writes] = narrow with { Register = widened.Writes, Type = ArrowTypes.WithWideDecimals(narrow.Type) };
                    // A limit takes the first of all rows; whatever else keeps rows by those it saw may keep others of fewer.
                    if (step is SelectingStep and not FilterStep and not JoinStep) return;
                    if (step is JoinStep { NeedsMatch: true } join) Add(join.Table, join.Keys);
                }
                if (at.Probe is { } probe)
                {
                    if (!probe.KeepsUnmatched) Add(probe.Table, probe.Keys);
                    if (probe.Marks) return; // a row that finds something tells of the build side's
                }
                if (at.Next < 0)
                {
                    // Of all rows the first ones alone are asked for, by a column of the source.
                    if (stage.Sink is SortSink { First: { } first } sort && sort.FirstKey is var (register, order) && known.TryGetValue(register, out SourceColumn? key)) tests.Add(new FirstRowsTest(first, key.Name, key.Type, order));
                    return;
                }
                Pipeline next = stage.Pipelines[at.Next];
                known = next.Columns.Where(c => c.Ordinal >= 0 && c.Ordinal < at.Output.Length && known.ContainsKey(at.Output[c.Ordinal])).ToDictionary(static c => c.Register, c => known[at.Output[c.Ordinal]]);
                at = next;
            }
        }

        // A join that leaves out the rows without a match: what the source can be told of its keys.
        void Add(int built, int[] keys)
        {
            if (Built(built).Table is not { Rows: > 0 } table) return;
            bool isTold = keys.Length == 1 && table.KeyRange is var (least, greatest) && known.TryGetValue(keys[0], out SourceColumn? column) && Told(table, least, greatest, column);
            if (keys.Length > 1) TellOne(built, table, keys);
            if (!isTold && Test(built, keys) is { } test)
            {
                tests.Add(test);
                if (keys.Length == 1 && ValuesOf(known[keys[0]]) is var (from, to)) Weigh(test, table.Distinct / (double)(to - from + 1));
            }
        }

        void Weigh(JoinKeyTest test, double share)
        {
            if (share <= fewest.Share) fewest = (test, share);
        }

        // Asks for the values that one column of a key has, where they are few: that which leaves the fewest rows. Whether a row has the whole key is for a test to tell, of the rows left.
        // Of more values that are few of the source's all the same a test is handed in, to be asked first.
        void TellOne(int built, JoinTable table, int[] keys)
        {
            // (To look through the build side's rows costs about what it takes to read as many.)
            bool isLarge = table.Rows > MostKeys;
            if (isLarge && (pipeline.Source is not ISourceStatistics { EstimatedRows: { } all } || !OptionModule.IsSome(all) || all.Value < RowsForARow * table.Rows)) return;
            (ScalarExpr Filter, double Share)? best = null;
            (int Part, double Share) first = (-1, MostFirst);
            for (int k = 0; k < keys.Length; k++)
            {
                if (!known.TryGetValue(keys[k], out SourceColumn? column)) continue;
                if (isLarge && ValuesOf(column) is var (low, high) && table.MarksOf(k) is { } marks && marks.Distinct / (double)(high - low + 1) is var marked && marked < first.Share && Test(built, keys) is not null) first = (k, marked);
                if (table.FewValues(k, MostKeys) is not { Length: > 0 } few) continue;
                double values = ValuesOf(column) is var (from, to) ? (double)(to - from + 1) : double.PositiveInfinity, share = few.Length / values;
                // (A column more, decoded of every row: beside a filter of the plan, which may leave as few, never; beside the keys of other joins where it leaves fewer
                // than those, which are then asked of its rows.)
                if (asked is { } own && !ScalarExprOps.collectColumns(own).Contains(column.Name) && (pipeline.Filter is not null || share > told)) continue;
                if (2 * share >= 1 || !Pays(few.Length) || best is { } other && share >= other.Share) continue;
                if (few.Select(v => Literal(v, column.Type)?.value).ToArray() is var list && !list.Contains(null))
                    best = (ScalarExpr.NewInList(ScalarExpr.NewColumn(column.Name), InListSource.NewLiterals(ListModule.OfArray(list!)), false, false), share);
            }
            if (best is var (filter, part)) Ask(filter, part > 0 ? part : 1); // (0: how many values there are is not known)
            // (Beside a filter its columns are read first, and the tests of whole keys for the rows that leaves.)
            else if (first.Part >= 0 && asked is null && known[keys[first.Part]] is var one)
            {
                JoinKeyTest test = new(gathered[built]!, [one.Name], [one.Type], part: first.Part);
                tests.Add(test);
                Weigh(test, first.Share);
            }
        }

        // (Each key told is worth many rows read: of a source of few rows, all of them are read sooner.)
        bool Pays(int keys) => pipeline.Source is not ISourceStatistics { EstimatedRows: { } rows } || !OptionModule.IsSome(rows) || rows.Value >= (long)options.KeyRows * keys;

        // The rows of the source, where it says so; else as many as it is handed a test for at least.
        long SourceRows() => pipeline.Source is ISourceStatistics { EstimatedRows: { } rows } && OptionModule.IsSome(rows) ? rows.Value : options.KeyTestRows;

        // The least and the greatest value the source has in a column, where it says so.
        (Int128 From, Int128 To)? ValuesOf(SourceColumn column) =>
            pipeline.Source is IColumnStatisticsSource source && source.TryGetColumnRange(column.Name)?.Value is var (low, high) && Whole(low, column.Type) is { } from && Whole(high, column.Type) is { } to ? (from, to) : null;

        // Asks for the keys of one whole number one by one where they are few, else for their range; whether the source then leaves out
        // every row without a match, or has none.
        bool Told(JoinTable table, Int128 least, Int128 greatest, SourceColumn column)
        {
            ScalarExpr key = ScalarExpr.NewColumn(column.Name);
            // The values the source has, where it says so: what it has no others of is not worth asking.
            Int128 values = Int128.MaxValue;
            bool inRange = false;
            if (ValuesOf(column) is var (from, to))
            {
                values = to - from + 1;
                inRange = from >= least && to <= greatest;
            }
            // Every number between the least key and the greatest is one, and the source has no other: no row that has a key is left out by
            // it (those without one are, by the join alone), and there is nothing to say, nor a test to hand in.
            bool whole = table.Distinct == greatest - least + 1;
            if (inRange && whole) return true;
            // Beside a filter of the plan, or keys another join has told, the key column would be decoded for every row, not for those the
            // filter leaves: only worth it for whole parts of the file left out.
            if (asked is { } own && !ScalarExprOps.collectColumns(own).Contains(column.Name) && 4 * (greatest - least) > values) return false;
            // (Nor is a list of them: two comparisons a row tell as much as a search of it.)
            if (!whole && Pays(table.Distinct) && 2 * (Int128)table.Distinct < values && table.FewKeys(MostKeys) is { } few && few.Select(k => Literal(k, column.Type)?.value).ToArray() is var list && !list.Contains(null))
            {
                return Ask(ScalarExpr.NewInList(key, InListSource.NewLiterals(ListModule.OfArray(list!)), false, false), Share(table.Distinct));
            }
            // Within the range, or nearly, with gaps in it: the range says nothing, and the test of the keys would have to wait for it.
            if (inRange || !whole && values != Int128.MaxValue && greatest - least > values - values / 4) return false;
            // Every number between the least key and the greatest is one: the range says all there is to say.
            if (Literal(least, column.Type) is not { } first || Literal(greatest, column.Type) is not { } last) return false;
            return Ask(ScalarExpr.NewBinary(BinaryOp.And, ScalarExpr.NewBinary(BinaryOp.GtEq, key, first), ScalarExpr.NewBinary(BinaryOp.LtEq, key, last)), Share(greatest - least + 1)) && whole;

            double Share(Int128 asked) => values == Int128.MaxValue ? 1 : Math.Min(1, (double)asked / (double)values);
        }

        // The join's table itself for the source to ask, where the keys are columns of the source as the join compares them.
        JoinKeyTest? Test(int built, int[] keys)
        {
            if (keys.Length == 0 || !keys.All(known.ContainsKey)) return null;
            SourceColumn[] of = [.. keys.Select(k => known[k])];
            IArrowType[] types = Built(built).KeyTypes;
            for (int k = 0; k < of.Length; k++)
            {
                // (Decimals of one scale are compared alike, whatever digits they have.)
                if (!(of[k].Type is Decimal64Type ? ValueTypes.Same(of[k].Type, types[k]) : ArrowTypes.SameType(ValueTypes.ValueType(of[k].Type), ValueTypes.ValueType(types[k]))) && !(ValueTypes.IsBytes(of[k].Type) && ValueTypes.IsBytes(types[k]))) return null;
            }
            // One whole number is asked of its marks: a bit tells what else takes a hash and a search. Not where to make them costs what they save: for many
            // rows built, or a wide range, beside the source's rows, or for a source that will be handed no test.
            long asks = SourceRows();
            bool isMarked = keys.Length == 1 && asks >= options.KeyTestRows && Built(built).Table is { } table && asks >= RowsForARow * table.Rows
                && table.KeyRange is var (least, greatest) && (greatest - least) / 64 < asks && table.MarksOf(0) is not null;
            return new(gathered[built]!, [.. of.Select(static c => c.Name)], [.. of.Select(static c => c.Type)], part: isMarked ? 0 : -1);
        }

        bool Ask(ScalarExpr more, double share)
        {
            if (!pipeline.Source!.Filters(more)) return false;
            told *= share;
            asked = asked is null ? more : ScalarExpr.NewBinary(BinaryOp.And, asked, more);
            return true;
        }

        // (A decimal is the whole number it is stored as.)
        static Int128? Whole(LiteralValue value, IArrowType type) => value switch
        {
            LiteralValue.Int64 v => v.Item,
            LiteralValue.UInt64 v => v.Item,
            LiteralValue.Decimal d when type is Decimal64Type { Scale: var scale } && DecimalScaling.TryScale(d.Item, scale, (UInt128)long.MaxValue, out Int128 unscaled) => unscaled,
            _ => null,
        };

        static ScalarExpr.Literal? Literal(Int128 value, IArrowType type) => type switch
        {
            Date32Type => (long)value + s_epoch is >= 0L and var day && day <= DateOnly.MaxValue.DayNumber ? (ScalarExpr.Literal)ScalarExpr.NewLiteral(LiteralValue.NewDate(DateOnly.FromDayNumber((int)day))) : null,
            Decimal64Type { Scale: var scale } when value >= long.MinValue && value <= long.MaxValue && DecimalScaling.TryUnscale(value, scale, out decimal d) => (ScalarExpr.Literal)ScalarExpr.NewLiteral(LiteralValue.NewDecimal(d)),
            IntegerType => (ScalarExpr.Literal)(value > long.MaxValue ? ScalarExpr.NewLiteral(LiteralValue.NewUInt64((ulong)value)) : ScalarExpr.NewLiteral(LiteralValue.NewInt64((long)value))),
            _ => null, // times have units of their own
        };
    }

    /// <summary>The most keys a source is given one by one, rather than their range.</summary>
    private const int MostKeys = 4096;

    /// <summary>The rows a source has for each row of a build side whose columns are looked through for what to tell it.</summary>
    private const long RowsForARow = 4;

    /// <summary>The share of a source's values that a column of a join's keys has at most for it to be asked before all else, and of a key of several columns by itself: the rows are as many as if each value came as often.</summary>
    private const double MostFirst = 0.25;

    private static readonly int s_epoch = new DateOnly(1970, 1, 1).DayNumber;
}
