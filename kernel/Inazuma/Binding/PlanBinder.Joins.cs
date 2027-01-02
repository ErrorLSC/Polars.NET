using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Joining;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Ordering;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Binding;

// Joins: which side is built and which probes, by hashing or by merging sides that come in the order of their keys.
internal sealed partial class PlanBinder
{
    /// <summary>
    /// The rows of a join. Where one side is stored in the order of the keys the other way round than the other comes, it is read from its end
    /// (<see cref="TurnedKeys"/>), and the two are merged.
    /// </summary>
    private Bound? Join(LogicalPlan.Join join)
    {
        bool merges = _merge && (join.how.IsInner || join.how.IsLeft || join.how.IsSemi || join.how.IsAnti);
        bool leftMay = merges && !join.maintainOrder && Turns(join.left), rightMay = merges && Turns(join.right);
        // A side that is not to be turned is bound first: how a join or a grouping beneath it is done says what order it comes in. (The order of one that may be is its table's.)
        Bound? left = leftMay ? null : Node(join.left), right = leftMay && !rightMay ? Node(join.right) : null;
        LogicalPlan.Join facing = Facing(join, leftMay, rightMay) ?? join;
        if (leftMay) left = Node(facing.left);
        if (!leftMay || rightMay) right = Node(facing.right);
        if (left is null || right is null) return null;
        int merged = _merged;
        Bound? rows = Join(facing, ToGoOn(left), ToGoOn(right));
        // With the right side turned the rows are in the left one's order still, which is told of the node the plan has. With the left one turned they are not.
        if (_merged > merged && facing != join && ReferenceEquals(facing.left, join.left)) _orders.Keeps(join);
        return rows;
    }

    /// <summary>
    /// The join with one of its sides sorted as the other one comes, where that sort is a read of the side from its end and the join then merges; null: it
    /// merges as it is, or not that way either. The side of fewer rows is turned where either may be: turning copies its rows. One whose rows must stay in order
    /// is not, and the other is then turned however many rows it has.
    /// </summary>
    private LogicalPlan.Join? Facing(LogicalPlan.Join join, bool leftMay, bool rightMay)
    {
        if (!leftMay && !rightMay || HoldsShared(join.left) || HoldsShared(join.right) || _orders.Merge(join, out _, out _).Length > 0) return null;
        LogicalPlan.Join? right = rightMay ? Turned(true) : null, left = leftMay ? Turned(false) : null;
        return left is null || right is null ? left ?? right : _estimates.Rows(join.left) < _estimates.Rows(join.right) ? left : right;

        LogicalPlan.Join? Turned(bool ofRight)
        {
            if (_orders.Facing(join, ofRight) is not { IsEmpty: false } order || !join.leftOn.Zip(join.rightOn).All(k => AreCompared(k.First, k.Second))) return null;
            var sorted = (LogicalPlan.Sort)LogicalPlan.NewSort(ofRight ? join.right : join.left, order);
            if (TurnedKeys(sorted, out _).Length == 0) return null;
            var turned = (LogicalPlan.Join)LogicalPlan.NewJoin(ofRight ? join.left : sorted, ofRight ? sorted : join.right, join.leftOn, join.rightOn, join.how, join.suffix, join.coalesce, join.nullsEqual, join.maintainOrder);
            return _orders.Merge(turned, out _, out _).Length > 0 ? turned : null;
        }

        // Whether two keys are merged as the types they have, or as an integer that holds both: else the join is hashed, and nothing is to be turned for it.
        bool AreCompared(ScalarExpr l, ScalarExpr r) =>
            IrOps.InferType(IrOps.InferSchema(join.left), l) is LogicalType.Arrow { arrowType: var a } && IrOps.InferType(IrOps.InferSchema(join.right), r) is LogicalType.Arrow { arrowType: var b }
            && (ValueTypes.Same(ValueTypes.AsViews(a), ValueTypes.AsViews(b)) || a is IntegerType && b is IntegerType && Common(a, b) is IntegerType);
    }

    /// <summary>
    /// The rows of <paramref name="left"/> with those of <paramref name="right"/> that have their keys. One side ends a stage,
    /// which builds its table; the other one's pipeline probes it, and goes on into the next with the rows found. That
    /// side's rows stay in order, those of the other among the rows of a key. Rows of the built side that must come out
    /// without a match (or, of a semi join, with one) are read from it once every probe is done.
    /// </summary>
    private Bound? Join(LogicalPlan.Join join, Bound left, Bound right)
    {
        JoinKind kind = join.how;
        bool onlyLeft = kind.IsSemi || kind.IsAnti;
        if (join.leftOn.IsEmpty && !kind.IsCross)
        {
            _unsupported.Add("Join: without keys");
            return null;
        }
        if (Keys() is not var (ofLeft, ofRight)) return null; // noted
        if (Merging(ofLeft, ofRight) is { } merging) return merging;
        if (ReadsLeftFirst(join))
        {
            // The left side, kept with a table of its keys, lets those right rows through that match; then it is the one to probe the few.
            Draft first = left.Draft;
            first.Sink = SinkOf(left, ofLeft, KeyTypes(left, ofLeft, right, ofRight), marks: false);
            JoinStep matching = new([.. ofRight], anti: false, right.Draft.Joins++, on: []);
            right.Expressions.Steps.Add(matching);
            right.Draft.Kept.Add((matching, first));
            left = Moved(left, new Draft(_unsupported) { Reads = first });
            (ofLeft, ofRight) = Keys()!.Value;
        }
        if (kind.IsCross)
        {
            // Every row has the one key.
            ScalarExpr one = ScalarExpr.NewLiteral(LiteralValue.NewInt32(1));
            (ofLeft, ofRight) = ([left.Expressions.BindKey(one, left.Scope, "Join")], [right.Expressions.BindKey(one, right.Scope, "Join")]);
        }

        bool buildsLeft = BuildsLeft(join);
        var (build, probe, buildKeys, probeKeys) = buildsLeft ? (left, right, ofLeft, ofRight) : (right, left, ofRight, ofLeft);
        // The built side's rows that come after the probes.
        BuildRows after = kind.IsFull || buildsLeft && (kind.IsLeft || kind.IsAnti) ? BuildRows.Unmatched : buildsLeft && kind.IsSemi ? BuildRows.Matched : BuildRows.All;
        build.Draft.Sink = SinkOf(build, buildKeys, KeyTypes(left, ofLeft, right, ofRight), after != BuildRows.All);
        if (onlyLeft && !buildsLeft)
        {
            JoinStep step = new([.. probeKeys], kind.IsAnti, probe.Draft.Joins++, on: []) { InOrder = join.maintainOrder };
            probe.Expressions.Steps.Add(step);
            probe.Draft.Kept.Add((step, build.Draft));
            return probe;
        }

        probe.Draft.Given = onlyLeft ? [] : Carried(probe);
        probe.Draft.Probe = (build.Draft, new(-1, [.. probeKeys], kind.IsFull || kind.IsLeft && !buildsLeft, [], [], probe.Draft.Joins++, after != BuildRows.All, !onlyLeft, On: []) { InOrder = join.maintainOrder });
        // The next pipeline's columns: those of the side that probes, then those of the one built.
        Draft joined = new(_unsupported) { Inputs = Probed(probe, build, after) };
        if (onlyLeft) return Moved(build, joined);
        Bound carried = Moved(probe, joined), added = Moved(build, joined);
        var (ofLeftSide, ofRightSide) = buildsLeft ? (added, carried) : (carried, added);

        return Named(joined, ofLeftSide, ofRightSide);

        // The columns of a join whose rows a pipeline has: the left side's, then the right one's under names of their own, without the keys
        // that are one with the left one's.
        Bound? Named(Draft into, Bound leftRows, Bound rightRows, bool quiet = false)
        {
            string[] merged = IrOps.CoalescedRightKeys(kind, join.coalesce, join.leftOn, join.rightOn);
            List<(string Name, int Register, string? WhyNot)> columns = [.. leftRows.Scope.Columns];
            if (kind.IsFull && merged.Length > 0)
            {
                // Rows without a left one have the right one's key, in the type that holds both (the schema's).
                foreach (var (l, r) in join.leftOn.Zip(join.rightOn, static (l, r) => (((ScalarExpr.Column)l).name, ((ScalarExpr.Column)r).name)).DistinctBy(static k => k.Item1))
                {
                    int at = columns.FindIndex(c => c.Name == l);
                    Bound both = new(into, new([("left", columns[at].Register, null), ("right", rightRows.Scope.Find(r), null)]));
                    ScalarExpr leftKey = ScalarExpr.NewColumn("left"), rightKey = ScalarExpr.NewColumn("right");
                    IArrowType a = into.Expressions.TypeOf(columns[at].Register), b = into.Expressions.TypeOf(both.Scope.Find("right"));
                    if (a is not NullType && b is not NullType && !ValueTypes.Same(a, b) && Common(a, b) is not null)
                    {
                        IArrowType wide = ((LogicalType.Arrow)IrOps.InferSchema(join).Fields.First(f => f.Name == l).DataType).arrowType;
                        if (wide is IntegerType && !(Keeps(a, wide) && Keeps(b, wide)))
                        {
                            _unsupported.Add($"Join: one key column of {a.Name} and {b.Name}");
                            return null;
                        }
                        (leftKey, rightKey) = (To(leftKey, a), To(rightKey, b));

                        ScalarExpr To(ScalarExpr key, IArrowType has) => ValueTypes.Same(has, wide) ? key : ScalarExpr.NewCast(key, LogicalType.NewArrow(wide), true);
                    }
                    columns[at] = (l, into.Expressions.Bind(ScalarExpr.NewCoalesce(ListModule.OfArray([leftKey, rightKey])), both.Scope, "Join"), null);
                }
            }
            return Beside(into, columns, rightRows, merged, join.suffix, quiet ? null : "Join");
        }

        // The join as a merge of its inputs, where their rows come in the order of its keys and merging is not refused (it is the engine's way wherever it can be); null: it is hashed.
        // Each side then is stages of its own, read as the merge needs its rows: a subplan others read too cannot be among them.
        // Whether it is merged depends on the join and what is beneath it alone: what is told of it (RowOrders.Keeps) holds wherever the node stands.
        Bound? Merging(List<int> ofLeft, List<int> ofRight)
        {
            if (!_merge || HoldsShared(join.left) || HoldsShared(join.right) || Within(left.Draft) >= MostWithin || Within(right.Draft) >= MostWithin) return null;
            MergeKey[] keys = _orders.Merge(join, out int leftSlot, out int rightSlot);
            if (keys.Length == 0) return null;
            string?[] leftNames = [.. join.leftOn.Select(k => _orders.KeyColumn(join.left, k))], rightNames = [.. join.rightOn.Select(k => _orders.KeyColumn(join.right, k))];
            List<int> leftKeys = [], rightKeys = [];
            foreach (MergeKey key in keys)
            {
                int at = Enumerable.Range(0, leftNames.Length).FirstOrDefault(i => leftNames[i] == key.Left && rightNames[i] == key.Right, -1);
                if (at < 0) return null;
                var (l, r) = (ofLeft[at], ofRight[at]);
                IArrowType a = left.Expressions.TypeOf(l), b = right.Expressions.TypeOf(r);
                // The columns the orders speak of, as they are or cast to a type that keeps every value: then the key compared is in
                // the column's order, with a null where it has one. A cast that may change a value makes nulls, in no order.
                if (!InOrderOf(left, key.Left, l) || !InOrderOf(right, key.Right, r) || !ValueTypes.Same(ValueTypes.AsViews(a), ValueTypes.AsViews(b)) || !ArrowOrder.CanOrder(a)) return null;
                leftKeys.Add(l);
                rightKeys.Add(r);
            }
            MergeKind how = kind.IsInner ? MergeKind.Inner : kind.IsLeft ? MergeKind.Left : kind.IsSemi ? MergeKind.Semi : MergeKind.Anti;
            SortKey[] order = [.. keys.Select(static k => KeyOf(k.Descending, k.NullsLast))];
            Draft reader = new(_unsupported)
            {
                Merge = new(left.Draft, right.Draft, Carried(left), onlyLeft ? [] : Carried(right), [.. leftKeys], [.. rightKeys], [.. keys.Select(static k => (k.Left, k.Right))], order, how, join.nullsEqual, Checks(leftSlot), Checks(rightSlot)),
            };
            Bound leftRows = Moved(left, reader);
            // Columns that cannot be named are refused whichever way the join is done: said once, by the other way.
            if ((onlyLeft ? leftRows : Named(reader, leftRows, Moved(right, reader), quiet: true)) is not { } rows) return null;
            if (leftSlot >= 0) _inOrder.Add(leftSlot);
            if (rightSlot >= 0) _inOrder.Add(rightSlot);
            _merged++;
            // Its rows come in the left side's order, whether the plan asks for it or not: what a join above it may merge by.
            _orders.Keeps(join);
            return rows;
        }

        // The rows of a side with a table of their keys, which are of the types given.
        JoinSink SinkOf(Bound side, List<int> keys, IArrowType[] types, bool marks) => new(Columns(side), [.. keys.Select(r => ColumnOf(side, r))], types, join.nullsEqual, marks);

        (List<int> Left, List<int> Right)? Keys() => KeysOf(left, join.leftOn, right, join.rightOn, join.nullsEqual, "Join");
    }

    /// <summary>
    /// Whether a key's register holds the values of the column it reads (<see cref="RowOrders.KeyColumn"/>), each as it is. (A name two columns of a side have says
    /// nothing of which one is in order.)
    /// </summary>
    private static bool InOrderOf(Bound side, string column, int key)
    {
        int register = side.Scope.FindOnly(column);
        if (register == ExpressionBinder.None || side.Expressions.TypeOf(register) is NullType) return false;
        return key == side.Expressions.Held(register) || key == register || side.Expressions.TypeOf(register) is IntegerType && side.Expressions.TypeOf(key) is IntegerType && Keeps(side.Expressions.TypeOf(register), side.Expressions.TypeOf(key));
    }

    /// <summary>
    /// The rows of an as-of join: each left one with the right one nearest to it by the <c>on</c> keys among those of its <c>by</c> keys. The right side is
    /// the one built (<see cref="NearestRows"/>), whatever order either comes in; the left rows stay in theirs. The right rows that are no
    /// one's match are read from it once every probe is done. Where both sides are known to come ascending by the <c>on</c> keys, alone or behind some <c>by</c> keys, nothing is built: they are merged (<see cref="MergedNearest"/>).
    /// </summary>
    private Bound? Join(LogicalPlan.JoinAsOf join, Bound left, Bound right)
    {
        const string Node = "JoinAsOf";
        var (spec, kind) = (join.spec, join.spec.How);
        // (An on key the common type does not hold would still have a nearest one.)
        if (KeysOf(left, spec.LeftBy, right, spec.RightBy, nullsEqual: false, Node) is not var (ofLeft, ofRight)
            || KeyPair(left, spec.LeftOn, right, spec.RightOn, nullsCount: true, Node, ", which no type holds all of") is not var (leftOn, rightOn)
            || Rule(KeyType(left, leftOn, right, rightOn)) is not { } rule) return null;
        if (Merging() is { } merging) return merging;
        BuildRows after = kind.IsRight || kind.IsFull ? BuildRows.Unmatched : BuildRows.All;
        right.Draft.Sink = new JoinSink(Columns(right), [.. ofRight.Select(r => ColumnOf(right, r))], KeyTypes(left, ofLeft, right, ofRight), nullsEqual: false, marks: after != BuildRows.All, (ColumnOf(right, rightOn), rule));
        if (kind.IsSemi || kind.IsAnti)
        {
            JoinStep step = new([.. ofLeft], kind.IsAnti, left.Draft.Joins++, [leftOn]) { InOrder = spec.MaintainOrder };
            left.Expressions.Steps.Add(step);
            left.Draft.Kept.Add((step, right.Draft));
            return left;
        }
        left.Draft.Given = Carried(left);
        left.Draft.Probe = (right.Draft, new(-1, [.. ofLeft], kind.IsLeft || kind.IsFull, [], [], left.Draft.Joins++, after != BuildRows.All, Joins: true, [leftOn]) { InOrder = spec.MaintainOrder });
        Draft joined = new(_unsupported) { Inputs = Probed(left, right, after) };
        Bound ofLeftSide = Moved(left, joined);
        return Beside(joined, [.. ofLeftSide.Scope.Columns], Moved(right, joined), [], spec.Suffix, Node);

        // As Merging of a join by equal keys: the way of every join that asks for the last row up to a value, both sides ascending by it, unless its keys are very many, and of one that asks for the next
        // row where the rows of each key stand together. (Else that one, as one that asks for the right rows that are no one's match, would have to wait for rows that may be far behind; one within a
        // distance is hashed as well.)
        Bound? Merging()
        {
            if (!_merge || spec.Strategy.IsNearest || spec.Tolerance is not null || kind.IsRight || kind.IsFull
                || HoldsShared(join.left) || HoldsShared(join.right) || Within(left.Draft) >= MostWithin || Within(right.Draft) >= MostWithin) return null;
            // The keys both sides come sorted by: some of the by keys, the on key behind them.
            MergeKey[] keys = _orders.MergeNearest(join, out int leftSlot, out int rightSlot);
            if (keys is not [.., { Descending: false }]) return null;
            List<int> leftKeys = [], rightKeys = [];
            string?[] leftNames = [.. spec.LeftBy.Select(k => _orders.KeyColumn(join.left, k))], rightNames = [.. spec.RightBy.Select(k => _orders.KeyColumn(join.right, k))];
            for (int k = 0; k < keys.Length; k++)
            {
                MergeKey key = keys[k];
                int at = k == keys.Length - 1 ? -1 : Enumerable.Range(0, leftNames.Length).First(i => leftNames[i] == key.Left && rightNames[i] == key.Right);
                var (l, r) = at < 0 ? (leftOn, rightOn) : (ofLeft[at], ofRight[at]);
                IArrowType a = left.Expressions.TypeOf(l), b = right.Expressions.TypeOf(r);
                if (!InOrderOf(left, key.Left, l) || !InOrderOf(right, key.Right, r) || !ValueTypes.Same(ValueTypes.AsViews(a), ValueTypes.AsViews(b)) || !ArrowOrder.CanOrder(a)) return null;
                leftKeys.Add(l);
                rightKeys.Add(r);
            }
            if (ofLeft.Exists(k => left.Expressions.TypeOf(k) is NullType) || ofRight.Exists(k => right.Expressions.TypeOf(k) is NullType)) return null;
            int lead = keys.Length - 1;
            bool together = ofLeft.Zip(ofRight).All(k => leftKeys.Take(lead).Zip(rightKeys).Contains(k));
            // As many keys as a stretch has right rows, and it has a last row for most of those: one thread then takes in most of the side, which a hashed join puts in its place with all of them.
            if (!together && (spec.Strategy.IsForward || _estimates.Keys(join.right, rightNames) > MergedNearest.MostKeys)) return null;
            bool onlyLeft = kind.IsSemi || kind.IsAnti;
            Draft reader = new(_unsupported)
            {
                Merge = new(left.Draft, right.Draft, Carried(left), onlyLeft ? [] : Carried(right), [.. leftKeys], [.. rightKeys], [.. keys.Select(static k => (k.Left, k.Right))], [.. keys.Select(static k => KeyOf(k.Descending, k.NullsLast))],
                    kind.IsInner ? MergeKind.Inner : kind.IsLeft ? MergeKind.Left : kind.IsSemi ? MergeKind.Semi : MergeKind.Anti, NullsEqual: false, Checks(leftSlot), Checks(rightSlot),
                    new([.. ofLeft], [.. ofRight], KeyTypes(left, ofLeft, right, ofRight), lead, together, spec.AllowEq, Next: spec.Strategy.IsForward)),
            };
            Bound ofLeftSide = Moved(left, reader);
            // Columns that cannot be named are refused whichever way the join is done: said once, by the other way.
            if ((onlyLeft ? ofLeftSide : Beside(reader, [.. ofLeftSide.Scope.Columns], Moved(right, reader), [], spec.Suffix, node: null)) is not { } rows) return null;
            if (leftSlot >= 0) _inOrder.Add(leftSlot);
            if (rightSlot >= 0) _inOrder.Add(rightSlot);
            _merged++;
            _orders.Keeps(join);
            return rows;
        }

        NearestRule? Rule(IArrowType on)
        {
            if (on is not (NullType or IntegerType or HalfFloatType or FloatType or DoubleType or Decimal128Type or Date32Type or Date64Type or Time32Type or Time64Type or TimestampType or DurationType))
            {
                _unsupported.Add($"{Node}: an on key of {on.Name}");
                return null;
            }
            NearestSide side = spec.Strategy.IsBackward ? NearestSide.Below : spec.Strategy.IsForward ? NearestSide.Above : NearestSide.Either;
            NearestRule all = new(side, spec.AllowEq);
            if (spec.Tolerance?.Value is not { } tolerance || on is NullType) return all;
            // In the units the keys are stored in, a part of one left off: no key is that far away.
            NearestRule? within = (tolerance, on) switch
            {
                (AsofTolerance.Duration { Item: { Ticks: >= 0 and var ticks } }, _) when Units(on) is var (units, inTicks) => all with { Within = (UInt128)ticks * (UInt128)units / (UInt128)inTicks },
                (AsofTolerance.Integer { Item: >= 0 and var most }, Decimal128Type { Scale: var scale }) => all with { Within = Scaled((ulong)most, scale) },
                (AsofTolerance.Integer { Item: >= 0 and var most }, HalfFloatType or FloatType or DoubleType) => all with { WithinFloating = most },
                (AsofTolerance.Integer { Item: >= 0 and var most }, _) => all with { Within = (UInt128)most },
                (AsofTolerance.Float { Item: >= 0 and var most }, HalfFloatType or FloatType or DoubleType) => all with { WithinFloating = most },
                _ => null,
            };
            if (within is null) _unsupported.Add($"{Node}: a tolerance of {Shown(tolerance)} for an on key of {on.Name}");
            return within;
        }

        // How many units of a time's type there are in how many ticks of .NET.
        static (long Units, long Ticks)? Units(IArrowType type) => type switch
        {
            Date32Type => (1, TimeSpan.TicksPerDay),
            Date64Type => (1000, TimeSpan.TicksPerSecond),
            TimeBasedType time => (ArrowTypes.UnitsPerSecond(time.Unit), TimeSpan.TicksPerSecond),
            _ => null,
        };

        // A whole number as a decimal is stored; one beyond them all is as good as none.
        static UInt128 Scaled(ulong most, int scale)
        {
            UInt128 power = (UInt128)PowersOfTen.Int128s[scale];
            return most > UInt128.MaxValue / power ? UInt128.MaxValue : most * power;
        }

        static string Shown(AsofTolerance tolerance) => tolerance switch
        {
            AsofTolerance.Duration d => $"the time {d.Item}",
            AsofTolerance.Integer i => $"{i.Item}",
            AsofTolerance.Float f => $"{f.Item}",
            _ => $"the text '{((AsofTolerance.BackendText)tolerance).Item}'",
        };
    }

    /// <summary>
    /// The pipelines whose rows a join's next one takes: the side that probes, its probe set, and with <paramref name="after"/> the rows of the built side read again behind it,
    /// nulls in place of the other's columns.
    /// </summary>
    private Draft[] Probed(Bound probe, Bound build, BuildRows after)
    {
        if (after == BuildRows.All) return [probe.Draft];
        Draft rest = new(_unsupported) { Reads = build.Draft, Part = after };
        int[] own = Carried(Moved(build, rest));
        int none = probe.Draft.Given.Length == 0 ? -1 : rest.Expressions.Bind(s_none, new([]), "Join");
        rest.Given = [.. probe.Draft.Given.Select(_ => none), .. own];
        return [probe.Draft, rest];
    }

    /// <summary>The left side's <paramref name="columns"/>, then the right one's but for those named in <paramref name="merged"/>, with the suffix where the left has the name; null: two would have one name (noted for <paramref name="node"/>, if one).</summary>
    private Bound? Beside(Draft into, List<(string Name, int Register, string? WhyNot)> columns, Bound right, string[] merged, FSharpOption<string>? suffix, string? node)
    {
        HashSet<string> leftNames = [.. columns.Select(static c => c.Name)], names = [.. leftNames];
        foreach (var column in right.Scope.Columns)
        {
            if (merged.Contains(column.Name)) continue;
            string name = leftNames.Contains(column.Name) ? column.Name + (suffix?.Value ?? IrOps.DefaultRightSuffix) : column.Name;
            if (!names.Add(name))
            {
                if (node is not null) _unsupported.Add($"{node}: two columns named '{name}'");
                return null;
            }
            columns.Add(column with { Name = name });
        }
        return new(into, new(columns));
    }

    /// <summary>The keys of both sides of a join, pair by pair, as registers; null: one is not supported (noted for <paramref name="node"/>).</summary>
    private (List<int> Left, List<int> Right)? KeysOf(Bound left, FSharpList<ScalarExpr> leftOn, Bound right, FSharpList<ScalarExpr> rightOn, bool nullsEqual, string node)
    {
        List<int> ofLeft = [], ofRight = [];
        foreach (var (l, r) in leftOn.Zip(rightOn))
        {
            if (KeyPair(left, l, right, r, nullsEqual, node, mayBeNarrow: true) is not var (one, other)) return null;
            ofLeft.Add(one);
            ofRight.Add(other);
        }
        return (ofLeft, ofRight);
    }

    /// <summary>
    /// The keys of a pair as registers of one type. A value that type does not hold equals none of the other side's, and is a null there, which matches nothing;
    /// where such a null would say more than that (<paramref name="nullsCount"/>) the pair is refused.
    /// </summary>
    private (int, int)? KeyPair(Bound left, ScalarExpr l, Bound right, ScalarExpr r, bool nullsCount, string node, string where = " where nulls are equal", bool mayBeNarrow = false)
    {
        int one = left.Expressions.BindKey(l, left.Scope, node), other = right.Expressions.BindKey(r, right.Scope, node);
        if (one == ExpressionBinder.None || other == ExpressionBinder.None) return null;
        IArrowType a = left.Expressions.TypeOf(one), b = right.Expressions.TypeOf(other);
        if (a is NullType || b is NullType) return (one, other);
        if (ValueTypes.Same(ValueTypes.AsViews(a), ValueTypes.AsViews(b)))
        {
            // (Decimals in 64 bits where both sides have them so.)
            int held = left.Expressions.KeyOf(one, l, left.Scope, node, typed: false), otherHeld = right.Expressions.KeyOf(other, r, right.Scope, node, typed: false);
            return mayBeNarrow && ValueTypes.Same(left.Expressions.TypeOf(held), right.Expressions.TypeOf(otherHeld)) ? (held, otherHeld) : (one, other);
        }
        if (Common(a, b) is not { } common)
        {
            _unsupported.Add($"{node}: keys of {a.Name} and {b.Name}");
            return null;
        }
        if (nullsCount && !(HoldsAll(common, a) && HoldsAll(common, b)))
        {
            _unsupported.Add($"{node}: keys of {a.Name} and {b.Name}{where}");
            return null;
        }
        one = As(left, l, a, common);
        other = As(right, r, b, common);
        return one == ExpressionBinder.None || other == ExpressionBinder.None ? null : (one, other);

        int As(Bound side, ScalarExpr key, IArrowType has, IArrowType wanted) => side.Expressions.Bind(
            ValueTypes.Same(has, wanted) ? key : ScalarExpr.NewCast(key, LogicalType.NewArrow(wanted), Keeps(has, wanted)), side.Scope, node);
    }

    // Whether every number of a type is one of another: beside those that need no look at it (Keeps) those that become a decimal with room for all digits.
    private static bool HoldsAll(IArrowType to, IArrowType from) => Keeps(from, to) || to is Decimal128Type wide && from switch
    {
        IntegerType whole => (whole.BitWidth switch { 8 => 3, 16 => 5, 32 => 10, _ => whole.IsSigned ? 19 : 20 }) <= wide.Precision - wide.Scale,
        Decimal128Type narrow => narrow.Scale <= wide.Scale && narrow.Precision - narrow.Scale <= wide.Precision - wide.Scale,
        _ => false,
    };

    // The type of a pair of keys: the left one's, or the right one's beside a left one that is all nulls.
    private static IArrowType KeyType(Bound left, int l, Bound right, int r) => left.Expressions.TypeOf(l) is NullType ? right.Expressions.TypeOf(r) : left.Expressions.TypeOf(l);

    private static IArrowType[] KeyTypes(Bound left, List<int> ofLeft, Bound right, List<int> ofRight) => [.. ofLeft.Zip(ofRight, (l, r) => KeyType(left, l, right, r))];

    private static bool Keeps(IArrowType from, IArrowType to) => ExpressionBinder.Holds(to, from) || FilterShapes.castKeepsValuesOf(LogicalType.NewArrow(from), LogicalType.NewArrow(to));

    // A type that holds the numbers of both, where they are integers or decimals; of nested values, the one they both are of as they lie.
    private static IArrowType? Common(IArrowType a, IArrowType b)
    {
        if (a is NestedType && b is NestedType) return ExpressionBinder.Together(a, b);
        if (a is IntegerType && b is IntegerType)
            return ((IArrowType[])[a, b, Int16Type.Default, Int32Type.Default, Int64Type.Default]).FirstOrDefault(t => Keeps(a, t) && Keeps(b, t)) ?? new Decimal128Type(20, 0);
        int? ofA = Places(a), ofB = Places(b);
        return ofA is { } x && ofB is { } y ? new Decimal128Type(38, Math.Max(x, y)) : null;
    }

    private static int? Places(IArrowType type) => type switch
    {
        IntegerType => 0,
        Decimal128Type d => d.Scale,
        _ => null,
    };

    /// <summary>Whether a subplan that several nodes read is among the nodes of <paramref name="plan"/>: its stage is not one to run for one reader alone.</summary>
    private bool HoldsShared(LogicalPlan plan)
    {
        if (_holdsShared.TryGetValue(plan, out bool known)) return known;
        return _holdsShared[plan] = plan is LogicalPlan.Shared shared && _uses[shared.id] > 1 || LogicalPlanOps.getInputs(plan).Any(HoldsShared);
    }

    private readonly Dictionary<LogicalPlan, bool> _holdsShared = new(ReferenceEqualityComparer.Instance);

    /// <summary>How rows are sorted by a column an order is said of: its nulls first where the order says they are not last.</summary>
    private static SortKey KeyOf(bool descending, FSharpValueOption<bool> nullsLast) => new(descending, nullsLast.IsSome && !nullsLast.Value);

    /// <summary>The source an order leans on, where it has that checked: whoever reads rows by that order then checks them too.</summary>
    private string? Checks(int slot) => slot >= 0 && _sources[slot] is SourceBinding.Table { source: IBatchSource { ChecksOrder: true } source } ? source.Name : null;

    /// <summary>
    /// Which side is built: the one with fewer rows, where both may be. The left side's rows must stay in order where the
    /// plan says so, and only those of the side that probes do, or those of a build side read again (a semi or anti join's).
    /// </summary>
    private bool BuildsLeft(LogicalPlan.Join join) =>
        !join.how.IsFull && (!join.maintainOrder || join.how.IsSemi || join.how.IsAnti)
        && (_build is { } side ? side == JoinSide.Left : Lasts(join) ?? _estimates.Rows(join.left) < _estimates.Rows(join.right));

    /// <summary>Whether the left side is the one that has the same rows in each run of a plan that is run round after round, its table then made once; null: both are such, or none.</summary>
    private bool? Lasts(LogicalPlan.Join join) => _round is null || ReadsRound(join.left) is var left && left == ReadsRound(join.right) ? null : !left;

    private bool ReadsRound(LogicalPlan plan)
    {
        if (_readsRound.TryGetValue(plan, out bool known)) return known;
        bool reads = plan is LogicalPlan.Scan { source: LogicalPlanSource.Slot slot } && _sources[slot.index] is SourceBinding.Table { source: var source } && source == _round
            || LogicalPlanOps.getInputs(plan).Any(ReadsRound);
        return _readsRound[plan] = reads;
    }

    private readonly Dictionary<LogicalPlan, bool> _readsRound = new(ReferenceEqualityComparer.Instance);

    /// <summary>
    /// Whether the left side is read first although the right one is built: its rows must stay in order, but it has so few
    /// that most right ones match none of them. Those are left out before the table is made.
    /// </summary>
    private bool ReadsLeftFirst(LogicalPlan.Join join) =>
        _round is null && join.maintainOrder && (join.how.IsInner || join.how.IsLeft)
        && (_build is { } side ? side == JoinSide.Left : _estimates.Rows(join.left) is var rows && rows <= MostHeld && FewerBy * rows < _estimates.Rows(join.right) && _estimates.Knows(join.left));

    /// <summary>How many times fewer: the left side is held, and the right one searches a table before it is one.</summary>
    private const double FewerBy = 4;

    /// <summary>And the most rows it may have for that: a limit behind the join no longer stops it, and all of them are in memory.</summary>
    private const double MostHeld = 4_000_000;
}
