using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Kernels;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Binding;

// Lists, maps and structs looked into: a step each (NestedSteps). The types come from the registers, not from the IR's
// inference, which knows a list made by a function as its own list type and not as Arrow's.
internal sealed partial class ExpressionBinder
{
    /// <summary>The register of a function of lists or maps, a comparison of two nested values or a null test of one; null for another expression, or operands it does not take.</summary>
    private int? Nested(ScalarExpr e, string node)
    {
        switch (e)
        {
            case ScalarExpr.Function { func: { IsMapLen: true } or { IsListLen: true }, args: [var counted] } f:
            {
                int lists = Bind(counted, node);
                if (lists == None) return None;
                if (!(f.func.IsMapLen ? TypeOf(lists) is MapType : ItemOf(TypeOf(lists)) is not null)) return null;
                return Made(e, UInt32Type.Default, [lists], target => new ListLengthStep(target, lists));
            }
            case ScalarExpr.Function { func: { IsMapKeys: true } or { IsMapValues: true }, args: [var whole] } f:
            {
                int maps = Bind(whole, node);
                if (maps == None) return None;
                if (TypeOf(maps) is not MapType map) return null;
                return Made(e, new ListType(f.func.IsMapKeys ? map.KeyField.DataType : map.ValueField.DataType), [maps], target => new MapPartStep(target, maps, f.func.IsMapKeys ? 0 : 1));
            }
            case ScalarExpr.Function { func: { IsMapGet: true } or { IsMapContainsKey: true }, args: [var whole, var looked] } f:
            {
                int maps = Bind(whole, node), key = Bind(looked, node);
                if (maps == None || key == None) return None;
                if (TypeOf(maps) is not MapType map || !SameKind(map.KeyField.DataType, TypeOf(key))) return null;
                IArrowType type = f.func.IsMapGet ? ValueTypes.ValueType(map.ValueField.DataType) : BooleanType.Default;
                return Made(e, type, [maps, key], target => new MapKeyStep(target, maps, key, f.func.IsMapContainsKey), OwnDigits(type));
            }
            // An aggregate of a list's items (PlanBinder writes it so, of what steps leave of a group's rows): the one value there is of all of them.
            case ScalarExpr.Function { func.IsListGet: true, args: [ScalarExpr.Function { func.IsListEval: true, args: [var whole, ScalarExpr.Aggregation { isDistinct: false, kind: var kind, expr.Value: ScalarExpr.Column { name: "" } }] },
                ScalarExpr.Literal { value: LiteralValue.Int64 { Item: 0 } }] }:
            {
                int lists = Bind(whole, node);
                if (lists == None) return None;
                if (ItemOf(TypeOf(lists)) is not { } item || !ByItems(kind, item)) return null;
                IArrowType type = kind is AggKind.Quantile { interpolation.IsLinear: false } ? item : DoubleType.Default;
                return Made(e, type, [lists], target => new ListAggregateStep(target, lists, kind, item), OwnDigits(type));
            }
            case ScalarExpr.Function { func.IsListGet: true, args: [var whole, var at] }:
            {
                int lists = Bind(whole, node), index = Bind(at, node);
                if (lists == None || index == None) return None;
                IArrowType? item = ItemOf(TypeOf(lists));
                if (item is null || TypeOf(index) is not (Int32Type or Int64Type or NullType)) return null;
                item = ValueTypes.ValueType(item);
                return Made(e, item, [lists, index], target => new ListItemStep(target, lists, index), OwnDigits(item));
            }
            // The sum of a list's integers taken in a wider type, which holds it whatever the items (the frontends' checked
            // sums: a CheckedNarrow around it brings the total back): the items are added as they lie, widened one by one.
            case ScalarExpr.Function { func.IsListSum: true, args: [ScalarExpr.Cast { expr: var narrow, targetType: var listed }] } when WideItems(listed) is { } wide:
            {
                int lists = Bind(narrow, node);
                if (lists == None) return None;
                if ((ItemOf(TypeOf(lists)), wide) is not ((Int32Type, Int64Type) or (Int64Type, Decimal128Type { Scale: 0, Precision: DecimalMath.MaxDigits }))) return null;
                // (Of longs: the 19 digits of an item and the 10 of how many a list has at most.)
                return Made(e, wide, [lists], target => new ListSumStep(target, lists, StorageTypes.InBlocks(wide)), 29);
            }
            case ScalarExpr.Function { func: { IsListSum: true } or { IsListMean: true } or { IsListMin: true } or { IsListMax: true }, args: [var whole] } f:
            {
                int lists = Bind(whole, node);
                if (lists == None) return None;
                if (ItemOf(TypeOf(lists)) is not { } item || StorageTypes.TryOf(item) is null) return null;
                item = ValueTypes.ValueType(item);
                StorageType items = StorageTypes.InBlocks(item);
                if (f.func.IsListSum)
                {
                    // Numbers and durations have a sum (not dates or times, however they are stored).
                    if (item is not (IntegerType or FloatType or DoubleType or Decimal128Type or DurationType) || ListBlocks.SumOf(items) is not { } sums) return null;
                    if (item is Decimal128Type decimals)
                    {
                        // It may fail: on the rows of the branch being bound alone.
                        return Failing(e, new Decimal128Type(DecimalMath.MaxDigits, decimals.Scale), [lists], true, true, DecimalMath.MaxDigits, node,
                            (total, active, shown) => new ListDecimalSumStep(total, lists, active!, shown));
                    }
                    // Of integers of fewer than 32 bits it is a long.
                    return Made(e, sums == items ? item : Int64Type.Default, [lists], target => new ListSumStep(target, lists, sums));
                }
                if (f.func.IsListMean)
                {
                    if (item is not (IntegerType or FloatType or DoubleType) || !ListBlocks.HasMean(items)) return null;
                    return Made(e, DoubleType.Default, [lists], target => new ListMeanStep(target, lists));
                }
                else
                {
                    if (!ListBlocks.HasExtreme(items) || ValueTypes.IsNarrowDecimal(item)) return null;
                    return Made(e, item, [lists], target => new ListExtremeStep(target, lists, f.func.IsListMax), OwnDigits(item));
                }
            }
            case ScalarExpr.Function { func: ScalarFunction.ListContains { nullsEqual: var nullsEqual }, args: [var whole, var looked] }:
            {
                int lists = Bind(whole, node), value = Bind(looked, node);
                if (lists == None || value == None) return None;
                if (ItemOf(TypeOf(lists)) is not { } item || StorageTypes.Carried(item) is null || !SameKind(ValueTypes.ValueType(item), TypeOf(value))) return null;
                return Made(e, BooleanType.Default, [lists, value], target => new ListContainsStep(target, lists, value, nullsEqual));
            }
            case ScalarExpr.Function { func: ScalarFunction.ListMode { greatest: var greatest }, args: [var whole] }:
            {
                int lists = Bind(whole, node);
                if (lists == None) return None;
                if (ItemOf(TypeOf(lists)) is not { } item || !ListBlocks.HasOrder(StorageTypes.InBlocks(item))) return null;
                item = ValueTypes.ValueType(item);
                return Made(e, item, [lists], target => new ListModeStep(target, lists, item, greatest), OwnDigits(item));
            }
            case ScalarExpr.Function { func.IsListPosition: true, args: [var whole, var looked] }:
            {
                int lists = Bind(whole, node), value = Bind(looked, node);
                if (lists == None || value == None) return None;
                if (ItemOf(TypeOf(lists)) is not { } item || StorageTypes.Carried(item) is null || !SameKind(ValueTypes.ValueType(item), TypeOf(value))) return null;
                return Made(e, Int64Type.Default, [lists, value], target => new ListPositionStep(target, lists, value));
            }
            case ScalarExpr.Function { func.IsListFlatten: true, args: [var whole] }:
            {
                int lists = Bind(whole, node);
                if (lists == None) return None;
                if (ItemOf(TypeOf(lists)) is not { } inner || ItemOf(inner) is null) return null;
                return Made(e, OfAnySize(inner), [lists], target => new ListFlattenStep(target, lists));
            }
            case ScalarExpr.Function { func: ScalarFunction.ListJoin { skipNulls: var skipNulls }, args: [var whole, ScalarExpr.Literal { value: LiteralValue.String separator }] }:
            {
                int lists = Bind(whole, node);
                if (lists == None) return None;
                // Whole numbers as their digits, which .NET writes too.
                if (ItemOf(TypeOf(lists)) is IntegerType)
                {
                    ScalarExpr digits = ScalarExpr.NewFunction(ScalarFunction.ListEval, ListModule.OfArray([Name(lists), ScalarExpr.NewCast(ScalarExpr.NewColumn(""), LogicalTypes.String, false)]), LogicalTypes.ListOfUnknown);
                    return Bind(ScalarExpr.NewFunction(ScalarFunction.NewListJoin(skipNulls), ListModule.OfArray([digits, ScalarExpr.NewLiteral(separator)]), LogicalTypes.String), node);
                }
                if (ItemOf(TypeOf(lists)) is not (StringType or StringViewType or NullType)) return null;
                return Made(e, StringViewType.Default, [lists], target => new ListJoinStep(target, lists, System.Text.Encoding.UTF8.GetBytes(separator.Item), skipNulls));
            }
            // Lists made of a list's items: the type is the list's own, of any number of items.
            case ScalarExpr.Function { func: { IsListHead: true } or { IsListTail: true } or { IsListSlice: true }, args: var sliced } f when sliced.Length == (f.func.IsListSlice ? 3 : 2):
            {
                ScalarExpr[] numbers = [.. sliced.Skip(1)];
                int lists = Bind(sliced[0], node);
                // (Every item from an offset on is written as a count no list has.)
                int[] counts = [.. numbers.Select(number => number is ScalarExpr.Literal { value: LiteralValue.Int64 { Item: long.MaxValue } } ? int.MinValue : Bind(number, node))];
                if (lists == None || counts.Contains(None)) return None;
                if (ItemOf(TypeOf(lists)) is null || counts.Any(count => count != int.MinValue && TypeOf(count) is not (Int32Type or Int64Type or NullType))) return null;
                for (int c = 0; c < counts.Length; c++) counts[c] = counts[c] == int.MinValue ? None : counts[c];
                return Made(e, OfAnySize(TypeOf(lists)), [lists, .. counts.Where(static count => count != None)], target => f.func.IsListSlice ? new ListSliceStep(target, lists, counts[0], counts[1], false) : new ListSliceStep(target, lists, None, counts[0], f.func.IsListTail));
            }
            case ScalarExpr.Function { func.IsListReverse: true, args: [var whole] }:
            {
                int lists = Bind(whole, node);
                if (lists == None) return None;
                if (ItemOf(TypeOf(lists)) is null) return null;
                return Made(e, OfAnySize(TypeOf(lists)), [lists], target => new ListReverseStep(target, lists));
            }
            case ScalarExpr.Function { func: { IsListSort: true } or { IsListUnique: true }, args: var sorted } f
                when f.func.IsListUnique ? sorted.Length == 1 : sorted.Length == 2 && sorted[1] is ScalarExpr.Literal { value: LiteralValue.Bool }:
            {
                int lists = Bind(sorted[0], node);
                if (lists == None) return None;
                if (ItemOf(TypeOf(lists)) is not { } item || !ListBlocks.HasOrder(StorageTypes.InBlocks(item))) return null;
                return Made(e, OfAnySize(TypeOf(lists)), [lists], target => new ListSortStep(target, lists, f.func.IsListSort && IsTrue(sorted[1]), f.func.IsListUnique));
            }
            case ScalarExpr.Function { func: { IsListIntersection: true } or { IsListUnion: true } or { IsListDifference: true }, args: [var one, var other] } f:
            {
                int first = Bind(one, node), second = Bind(other, node);
                if (first == None || second == None) return None;
                if (ItemOf(TypeOf(first)) is not { } item || ItemOf(TypeOf(second)) is not { } items || !ListBlocks.HasOrder(StorageTypes.InBlocks(item)) || !SameKind(ValueTypes.ValueType(item), ValueTypes.ValueType(items))) return null;
                return Made(e, OfAnySize(TypeOf(first)), [first, second], target => new ListSetStep(target, first, second, f.func.IsListIntersection ? ListBlocks.SetKind.Both : f.func.IsListUnion ? ListBlocks.SetKind.Either : ListBlocks.SetKind.FirstAlone));
            }
            case ScalarExpr.Function { func.IsListConcat: true, args: [var one, var other] }:
            {
                int first = Bind(one, node), second = Bind(other, node);
                if (first == None || second == None) return None;
                if (ItemOf(TypeOf(first)) is not { } item || ItemOf(TypeOf(second)) is not { } items || StorageTypes.Carried(item) is null || Together(TypeOf(first), TypeOf(second)) is not { } type) return null;
                return Made(e, OfAnySize(type), [first, second], target => new ListConcatStep(target, first, second));
            }
            case ScalarExpr.Function { func.IsListNumbers: true, args: [var whole] }:
            {
                int lists = Bind(whole, node);
                if (lists == None) return None;
                if (ItemOf(TypeOf(lists)) is null) return null;
                return Made(e, new ListType(Int64Type.Default), [lists], target => new ListNumbersStep(target, lists));
            }
            case ScalarExpr.Function { func.IsListIndices: true, args: [var count] }:
            {
                int counts = Bind(count, node);
                if (counts == None) return None;
                if (TypeOf(counts) is not (Int64Type or NullType)) return null;
                return Failing(e, new ListType(Int64Type.Default), [counts], true, true, 0, node, (target, active, _) => new ListIndicesStep(target, counts, active!));
            }
            case ScalarExpr.Function { func: ScalarFunction.SeriesCount { includesStop: var includesStop }, args: [var from, var to, var by, var guard] } when IsTrue(guard):
            {
                int first = Bind(from, node), stop = Bind(to, node), step = Bind(by, node);
                if (first == None || stop == None || step == None) return None;
                if (((int[])[first, stop, step]).Any(r => TypeOf(r) is not (Int64Type or NullType))) return null;
                return Failing(e, Int64Type.Default, [first, stop, step], true, true, 0, node, (target, active, shown) => new SeriesCountStep(target, first, stop, step, includesStop, active, shown));
            }
            // (The fields are named by the arguments' aliases, as a struct's: InRegisters.)
            case ScalarExpr.Function { func: ScalarFunction.ListZip { shortest: var shortest }, args: var named } when named.Length > 0 && named.All(static field => field is ScalarExpr.Alias):
            {
                int[] lists = [.. named.Select(field => Bind(((ScalarExpr.Alias)field).expr, node))];
                if (lists.Contains(None)) return None;
                string[] names = [.. named.Select(static field => ((ScalarExpr.Alias)field).alias)];
                IArrowType?[] items = [.. lists.Select(l => ItemOf(TypeOf(l)))];
                if (names.Distinct().Count() < names.Length || items.Contains(null)) return null;
                var type = new ListType(new Field("item", new StructType([.. items.Select((item, f) => new Field(names[f], ValueTypes.AsViews(ValueTypes.ValueType(item!)), true))]), true));
                if (StorageTypes.Carried(type) is null) return null;
                return Made(e, type, lists, target => new ListZipStep(target, lists, shortest));
            }
            case ScalarExpr.Function { func: ScalarFunction.VectorDistance { metric: var metric }, args: [var one, var other, var guard], returnType: LogicalType.Arrow { arrowType: (FloatType or DoubleType) and var number } } when IsTrue(guard):
                return number is FloatType ? Vectors<float>(one, other, metric, number) : Vectors<double>(one, other, metric, number);
            // A list of the row's values, which are of one type.
            case ScalarExpr.Function { func.IsListOf: true, args: var items } when items.Length > 0:
            {
                int[] parts = [.. items.Select(item => Bind(item, node))];
                if (parts.Contains(None)) return None;
                IArrowType? item = parts.Select(TypeOf).FirstOrDefault(static t => t is not NullType);
                foreach (int part in parts) item = item is null ? null : Together(item, TypeOf(part));
                if (item is null || StorageTypes.Carried(item) is null) return null;
                return Made(e, new ListType(new Field("item", ValueTypes.AsViews(item), true)), parts, target => new ListOfStep(target, parts));
            }
            // The registers of the fields are the struct's as they lie; the fields are named by their aliases (InRegisters).
            case ScalarExpr.Function { func.IsAsStruct: true, args: var named } when named.Length > 0 && named.All(static field => field is ScalarExpr.Alias):
            {
                int[] fields = [.. named.Select(field => Bind(((ScalarExpr.Alias)field).expr, node))];
                if (fields.Contains(None)) return None;
                string[] names = [.. named.Select(static field => ((ScalarExpr.Alias)field).alias)];
                if (names.Distinct().Count() < names.Length) return null;
                var type = new StructType([.. fields.Select((field, f) => new Field(names[f], ValueTypes.AsViews(TypeOf(field)), true))]);
                if (StorageTypes.Carried(type) is null) return null;
                return Made(e, type, fields, target => new StructOfStep(target, fields, [.. fields.Select(StorageOf)]));
            }
            // (Not what a pattern's group of a name captured: it is read by itself, no struct of them all is made.)
            case ScalarExpr.Function { func: { IsStructFieldByName: true } or { IsStructFieldByIndex: true }, args: [var whole, ScalarExpr.Literal { value: var which }] } f when whole is not ScalarExpr.Function { func.IsStrExtractGroups: true }:
            {
                int structs = Bind(whole, node);
                if (structs == None) return None;
                if (TypeOf(structs) is not StructType type) return null;
                int field = which switch
                {
                    LiteralValue.String name when f.func.IsStructFieldByName => type.GetFieldIndex(name.Item, StringComparer.Ordinal),
                    LiteralValue.Int32 at when f.func.IsStructFieldByIndex => at.Item,
                    LiteralValue.Int64 at when f.func.IsStructFieldByIndex => (int)Math.Clamp(at.Item, -1, int.MaxValue),
                    _ => -1,
                };
                if ((uint)field >= (uint)type.Fields.Count) return null;
                IArrowType item = ValueTypes.ValueType(type.Fields[field].DataType);
                return Made(e, item, [structs], target => new StructFieldStep(target, structs, field), OwnDigits(item));
            }
            // [key; value; ...; guard]: off the guard's rows the map is null, and no key fails.
            case ScalarExpr.Function { func.IsMapOf: true, args: var args, returnType: LogicalType.Arrow { arrowType: MapType map } } when args.Length % 2 == 1 && args.Length > 1
                && StorageTypes.Carried(map.KeyField.DataType) is not null && StorageTypes.Carried(map.ValueField.DataType) is not null:
            {
                ScalarExpr reached = args[args.Length - 1];
                bool always = IsTrue(reached);
                int guard = always ? None : Bind(reached, node);
                if (!always && guard == None) return None;
                if (!always && TypeOf(guard) is not (BooleanType or NullType)) return null;
                int[] parts = [.. args.Take(args.Length - 1).Select(a => Bind(a, node))];
                if (parts.Contains(None)) return None;
                for (int p = 0; p < parts.Length; p++)
                {
                    IArrowType part = p % 2 == 0 ? map.KeyField.DataType : map.ValueField.DataType;
                    if (!(part is NestedType ? Holds(part, TypeOf(parts[p])) : SameKind(part, TypeOf(parts[p])))) return null;
                }
                ScalarExpr[] keys = [.. ScalarExprOps.mapKeys(args)];
                // A key that may be null may fail: on the rows of the branch being bound alone.
                return Failing(e, map, guard == None ? parts : [.. parts, guard], true, !ScalarExprOps.mapKeysNeverNull(args), 0, node,
                    (target, active, shown) => new MapOfStep(target, parts, guard, Distinct(keys), active!, shown));
            }
            // [entries; guard]: as MapOf.
            case ScalarExpr.Function { func.IsMapOfEntries: true, args: [var whole, var reached], returnType: LogicalType.Arrow { arrowType: MapType map } }:
            {
                bool always = IsTrue(reached);
                int entries = Bind(whole, node), guard = always ? None : Bind(reached, node);
                if (entries == None || !always && guard == None) return None;
                if (!always && TypeOf(guard) is not (BooleanType or NullType)) return null;
                if (ItemOf(TypeOf(entries)) is not StructType { Fields: [var key, var mapped] } || !Holds(map.KeyField.DataType, key.DataType) || !Holds(map.ValueField.DataType, mapped.DataType)) return null;
                return Failing(e, map, always ? [entries] : [entries, guard], true, true, 0, node, (target, active, shown) => new MapOfEntriesStep(target, entries, guard, active!, shown));
            }
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: MapType to } } cast:
            {
                int maps = Bind(cast.expr, node);
                if (maps == None) return None;
                if (TypeOf(maps) is not MapType from) return null;
                if (ValueTypes.Same(from, to)) return maps;
                // Each entry made anew, as the items of a list are. (Keys that a cast changes, or has no value for, might be one key, or none.)
                IArrowType key = from.KeyField.DataType, other = to.KeyField.DataType;
                if (!Holds(other, key) && !FilterShapes.castKeepsValues(key, other)) return null;
                ScalarExpr entry = ScalarExpr.NewFunction(ScalarFunction.AsStruct, ListModule.OfArray([Part(0, other), Part(1, to.ValueField.DataType)]), LogicalType.Unknown);
                return Items(e, ScalarFunction.ListEval, maps, new StructType([from.KeyField, from.ValueField]), entry, node, to);

                // (Named by its number: what a map's fields are called is the map's.)
                ScalarExpr Part(int field, IArrowType type)
                {
                    IArrowType own = field == 0 ? key : from.ValueField.DataType;
                    ScalarExpr part = ScalarExpr.NewFunction(ScalarFunction.StructFieldByIndex, ListModule.OfArray([ScalarExpr.NewColumn(""), ScalarExpr.NewLiteral(LiteralValue.NewInt32(field))]), LogicalType.NewArrow(own));
                    return ScalarExpr.NewAlias(Holds(type, own) ? part : ScalarExpr.NewCast(part, LogicalType.NewArrow(type), cast.isStrict), $"{field}");
                }
            }
            // Lists as ones of a fixed size: each has that many items, or fails (a cast that is not strict: is null).
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: FixedSizeListType to } } cast:
                return OfSize(cast.expr, to, cast.isStrict);
            case ScalarExpr.Function { func.IsCheckedCast: true, args: [var value, var guard], returnType: LogicalType.Arrow { arrowType: FixedSizeListType to } } when IsTrue(guard):
                return OfSize(value, to, strict: true);
            // Lists of a fixed size as lists of any: they lie alike.
            case ScalarExpr.Cast { targetType: var to } cast when Written(to) is ListType or LargeListType && LooksNested(cast.expr):
            {
                int lists = Bind(cast.expr, node);
                if (lists == None) return None;
                if (Written(to) is not { } any || Sizes(TypeOf(lists)) == Sizes(any) || !Holds(any, TypeOf(lists))) return null;
                return Made(e, any, [lists], target => new SameStorageStep(target, lists));
            }
            case ScalarExpr.Binary { op: { IsEq: true } or { IsNotEq: true } } b when LooksNested(b.left) || LooksNested(b.right):
            {
                int left = Bind(b.left, node), right = Bind(b.right, node);
                if (left == None || right == None) return None;
                if (!StorageTypes.IsNested(_registers[left].Storage) || !SameKind(TypeOf(left), TypeOf(right))) return null;
                return Made(e, BooleanType.Default, [left, right], target => new NestedEqualStep(target, left, right, b.op.IsNotEq));
            }
            // Null equal to null: as `=` says where neither is null, else whether both are.
            case ScalarExpr.Binary { op: { IsEqMissing: true } or { IsNotEqMissing: true } } b when LooksNested(b.left) || LooksNested(b.right):
            {
                int left = Bind(b.left, node), right = Bind(b.right, node);
                if (left == None || right == None) return None;
                if (!StorageTypes.IsNested(_registers[left].Storage) || !SameKind(TypeOf(left), TypeOf(right))) return null;
                ScalarExpr l = Name(left), r = Name(right);
                ScalarExpr neither = ScalarExpr.NewBinary(BinaryOp.And, ScalarExpr.NewUnary(UnaryOp.IsNull, l), ScalarExpr.NewUnary(UnaryOp.IsNull, r));
                ScalarExpr same = ScalarExpr.NewCoalesce(ListModule.OfArray([ScalarExpr.NewBinary(BinaryOp.Eq, l, r), neither]));
                return Bind(b.op.IsEqMissing ? same : ScalarExpr.NewUnary(UnaryOp.Not, same), node);
            }
            case ScalarExpr.Unary { op: { IsIsNull: true } or { IsIsNotNull: true } } u when LooksNested(u.expr):
            {
                int value = Bind(u.expr, node);
                if (value == None) return None;
                if (!StorageTypes.IsNested(_registers[value].Storage)) return null;
                return Made(e, BooleanType.Default, [value], target => new NestedNullStep(target, value, u.op.IsIsNotNull));
            }
            case ScalarExpr.Function { args: [var whole, var body] } f when IsOfItems(f.func):
            {
                int lists = Bind(whole, node);
                if (lists == None) return None;
                // (Refused here where it is: nothing else may look into the body, whose column is none of these registers.)
                return ItemOf(TypeOf(lists)) is { } item ? Items(e, f.func, lists, ValueTypes.ValueType(item), body, node) ?? None : None;
            }
            default:
                return null;
        }

        int? Vectors<T>(ScalarExpr one, ScalarExpr other, VectorMetric metric, IArrowType number) where T : unmanaged, IBinaryFloatingPointIeee754<T>
        {
            // One that is written out is known here: it is no register (of neither, the first of two is one).
            T[]? vector = ConstantVector.Of<T>(other);
            if (vector is null && (vector = ConstantVector.Of<T>(one)) is not null) one = other;
            int first = Lists(one), second = vector is null ? Lists(other) : None;
            if (first == None || vector is null && second == None) return None;
            foreach (int lists in (int[])[first, .. vector is null ? (int[])[second] : []])
            {
                if (TypeOf(lists) is NullType) return Literal(LiteralValue.NewNull(LogicalType.NewArrow(number)), e);
                if (!(ItemOf(TypeOf(lists)) is { } item && (ValueTypes.Same(item, number) || number is DoubleType && item is FloatType))) return null;
            }
            VectorMeasure measure = metric.IsEuclidean ? VectorMeasure.Distance : metric.IsInnerProduct ? VectorMeasure.InnerProduct : VectorMeasure.CosineSimilarity;
            return Failing(e, number, vector is null ? [first, second] : [first], true, true, 0, node, (target, active, shown) => new VectorStep<T>(target, first, second, vector, measure, active!, shown));

            // Lists of floats taken as ones of doubles are widened by the step, a vector at a time: not all of a block's as a column of their own.
            int Lists(ScalarExpr lists)
            {
                if (number is DoubleType && lists is ScalarExpr.Function { func.IsListEval: true, args: [var narrow, ScalarExpr.Cast { expr: ScalarExpr.Column { name: "" }, targetType: LogicalType.Arrow { arrowType: DoubleType } }] })
                {
                    int register = Bind(narrow, node);
                    if (register == None || ItemOf(TypeOf(register)) is FloatType) return register;
                }
                return Bind(lists, node);
            }
        }

        int? OfSize(ScalarExpr value, FixedSizeListType to, bool strict)
        {
            int lists = Bind(value, node);
            if (lists == None) return None;
            IArrowType from = TypeOf(lists);
            if (!Holds(OfAnySize(to), from)) return null;
            if (Holds(to, from)) return ValueTypes.Same(to, from) ? lists : Made(e, to, [lists], target => new SameStorageStep(target, lists));
            return Failing(e, to, [lists], strict, true, 0, node, (target, active, shown) => new ListOfSizeStep(target, lists, to.ListSize, active, shown));
        }

        // The type of the items of a list type that is one of whole numbers of 64 bits or of decimals; null for another type.
        static IArrowType? WideItems(LogicalType type) => type switch
        {
            LogicalType.ListOf { element: LogicalType.Arrow { arrowType: Int64Type or Decimal128Type } wide } => wide.arrowType,
            LogicalType.Arrow { arrowType: var list } when ItemOf(list) is Int64Type or Decimal128Type => ItemOf(list),
            _ => null,
        };

        // Whether no row has one of the keys twice: literals, each another value of one kind.
        static bool Distinct(ScalarExpr[] keys)
        {
            LiteralValue?[] values = [.. keys.Select(Literal)];
            if (values.Contains(null)) return false;
            for (int i = 0; i < values.Length; i++)
            {
                if (values[i]!.GetType() != values[0]!.GetType()) return false;
                for (int j = 0; j < i; j++)
                {
                    if (values[i]!.Equals(values[j])) return false;
                }
            }
            return true;

            static LiteralValue? Literal(ScalarExpr key) => key switch
            {
                ScalarExpr.Literal { value: var value } => value,
                ScalarExpr.Cast { isStrict: true, expr: var inner } => Literal(inner),
                _ => null,
            };
        }
    }

    /// <summary>Whether the second argument of a function is worked out for each item of the lists that are the first (it reads the item as the column "").</summary>
    internal static bool IsOfItems(ScalarFunction function) => function.IsListEval || function.IsListFilter || function.IsListAny || function.IsListAll;

    /// <summary>
    /// What is worked out for each item of <paramref name="lists"/> by <paramref name="body"/>: a program with registers of its own, whose columns are the
    /// item (the column "" of the body) and what the body reads of the row the list is of. What may fail in it does so on the rows of the branch being bound alone. Null: the body gives what
    /// <paramref name="function"/> does not take. <paramref name="made"/>: the type of what is made of each item, where that is no list.
    /// </summary>
    private int? Items(ScalarExpr e, ScalarFunction function, int lists, IArrowType item, ScalarExpr body, string node, IArrowType? made = null)
    {
        ExpressionBinder inner = new(unsupported);
        int read = inner.Column("item", item);
        List<int> rows = [];
        ScalarExpr ofItem = OfItem(body);
        if (rows.Contains(None)) return None;
        int[] taken = [.. rows.Select(r => inner.Column(this, r))];
        int given = inner.Bind(ofItem, new([("", read, null), .. rows.Select((r, i) => (Taken(i), taken[i], (string?)null))]), node);
        if (given == None) return None;
        IArrowType type = inner.TypeOf(given);
        ItemResult result = function.IsListEval ? ItemResult.Each : function.IsListFilter ? ItemResult.Where : function.IsListAny ? ItemResult.Any : ItemResult.All;
        if (result == ItemResult.Each ? type is NullType : type is not (BooleanType or NullType)) return null;
        if (result == ItemResult.Each && given == read) return TypeOf(lists) is FixedSizeListType ? Made(e, OfAnySize(TypeOf(lists)), [lists], target => new SameStorageStep(target, lists)) : lists;
        Pipeline program = Pipeline.Pruned(new(null, -1, true, -1, [new(0, "", item, read), .. rows.Select((r, i) => new SourceColumn(i + 1, Taken(i), TypeOf(r), taken[i]))], [.. inner.Steps], [given], [.. inner.Literals], inner.Registers, inner.Predicates, [], 0, BuildRows.All, null),
            inner.StorageOf, gathers: false);
        return Failing(e, result switch { ItemResult.Each => made ?? new ListType(new Field("item", ValueTypes.AsViews(type), true)), ItemResult.Where => OfAnySize(TypeOf(lists)), _ => BooleanType.Default },
            [lists, .. rows], strict: true, program.Steps.Any(static s => s.MayFail), 0, node, (target, active, _) => new ItemsStep(target, lists, [.. rows], program, inner.StorageOf(given), result, active!));

        static string Taken(int number) => $"of the row {number}";

        // The body with what reads the row alone as columns of its program, computed once for a row. (Not what may fail, which fails for no list without
        // items, nor arithmetic of decimals, which may: the columns it reads are.)
        ScalarExpr OfItem(ScalarExpr e)
        {
            if (e is ScalarExpr.Literal || !ReadsRow(e)) return e;
            if (e is ScalarExpr.Alias named) return ScalarExpr.NewAlias(OfItem(named.expr), named.alias);
            if (ScalarExprOps.readsElement(e) || !(e is ScalarExpr.Column || !MayFail(e) && !OfDecimals(e))) return ScalarExprOps.mapChildren(FuncConvert.FromFunc<ScalarExpr, ScalarExpr>(OfItem), e);
            int register = Bind(e, node), at = rows.IndexOf(register);
            if (at < 0)
            {
                at = rows.Count;
                rows.Add(register);
            }
            return ScalarExpr.NewColumn(Taken(at));
        }

        static bool Computes(ScalarExpr e) => e is ScalarExpr.Binary { op: not ({ IsAnd: true } or { IsOr: true }) and var op } && !IsComparison(op) || ScalarExprOps.children(e).Any(Computes);

        static bool ReadsRow(ScalarExpr e) => e is ScalarExpr.Column c ? ScalarExprOps.ElementOf(c.name) < 0 : ScalarExprOps.children(e).Any(ReadsRow);

        // (Of what is worked out for the items of another list no types are known here: any arithmetic may be one of decimals.)
        bool OfDecimals(ScalarExpr e) => e is ScalarExpr.Function { args: [var lists, var body] } f && IsOfItems(f.func) ? OfDecimals(lists) || Computes(body) : e is ScalarExpr.Binary or ScalarExpr.Function && TypeOf(e) is Decimal128Type || ScalarExprOps.children(e).Any(OfDecimals);
    }

    /// <summary>The type of a list's items; null for another type.</summary>
    internal static IArrowType? ItemOf(IArrowType? type) => type switch
    {
        ListType list => list.ValueDataType,
        LargeListType list => list.ValueDataType,
        FixedSizeListType list => list.ValueDataType,
        _ => null,
    };

    /// <summary>The type of lists made of the items of lists of <paramref name="type"/>: itself, of lists of a fixed size those of any.</summary>
    private static IArrowType OfAnySize(IArrowType type) => type is FixedSizeListType list ? new ListType(list.ValueField) : type;

    // How many of the types a type is made of are lists of a fixed size.
    private static int Sizes(IArrowType type) => (type is FixedSizeListType ? 1 : 0) + (type is NestedType nested ? nested.Fields.Sum(static f => Sizes(f.DataType)) : 0);

    /// <summary>Whether the values of one type are those of another as they lie in blocks (<see cref="Together"/>).</summary>
    private static bool SameKind(IArrowType type, IArrowType other) => Together(type, other) is not null;

    /// <summary>Whether values of <paramref name="other"/> are values of <paramref name="type"/> as they lie: decimals of no more digits than it says, too.</summary>
    internal static bool Holds(IArrowType type, IArrowType other) => Together(type, other) is { } both && ArrowTypes.SameType(both, type);

    /// <summary>
    /// The type of values of two types that lie in blocks alike: the same type, strings and binaries of any layout, lists by 32-bit and by 64-bit
    /// offsets, all the way down; laid out as the first, its decimals of as many digits as either's; of lists of one fixed size and of another,
    /// or of any, lists of any. Null: they do not.
    /// </summary>
    internal static IArrowType? Together(IArrowType type, IArrowType other)
    {
        switch (type, other)
        {
            case (_, NullType) or (StringType or StringViewType, StringType or StringViewType) or (BinaryType or BinaryViewType, BinaryType or BinaryViewType):
                return type;
            case (Decimal128Type x, Decimal128Type y):
                return x.Scale != y.Scale ? null : x.Precision >= y.Precision ? x : y;
            case (MapType x, MapType y):
                return Part(x.KeyField, y.KeyField) is { } key && Part(x.ValueField, y.ValueField) is { } value ? new MapType(key, value, x.KeySorted) : null;
            case (StructType x, StructType y):
            {
                if (x.Fields.Count != y.Fields.Count) return null;
                Field?[] fields = [.. x.Fields.Zip(y.Fields, static (a, b) => a.Name == b.Name ? Part(a, b) : null)];
                return fields.Contains(null) ? null : new StructType([.. fields.Select(static f => f!)]);
            }
            case (FixedSizeListType x, FixedSizeListType y) when x.ListSize == y.ListSize:
                return Part(x.ValueField, y.ValueField) is { } even ? new FixedSizeListType(even, x.ListSize) : null;
            case (ListType or LargeListType or FixedSizeListType, ListType or LargeListType or FixedSizeListType):
                if (Part(Items(type), Items(other)) is not { } item) return null;
                return type is LargeListType ? new LargeListType(item) : new ListType(item);
            default:
                return ValueTypes.Same(type, other) ? type : null;
        }

        static Field? Part(Field a, Field b) => Together(a.DataType, b.DataType) is { } type ? new Field(a.Name, type, a.IsNullable, a.Metadata) : null;

        static Field Items(IArrowType list) => ((NestedType)list).Fields[0];
    }

    // The Arrow type of an expression's type as written; null where it has none.
    private static IArrowType? Written(LogicalType type) => LogicalTypes.tryArrow(type)?.Value;

    // Whether an expression over registers gives lists, maps or structs, as far as it shows before it is bound.
    private bool LooksNested(ScalarExpr e) => e switch
    {
        ScalarExpr.Function { func: { IsMapOf: true } or { IsMapKeys: true } or { IsMapValues: true } or { IsAsStruct: true } or { IsListOf: true } or { IsListEval: true } or { IsListFilter: true }
            or { IsListHead: true } or { IsListTail: true } or { IsListSlice: true } or { IsListReverse: true } or { IsListSort: true } or { IsListUnique: true }
            or { IsListIntersection: true } or { IsListUnion: true } or { IsListDifference: true } or { IsListConcat: true } or { IsListZip: true } or { IsListNumbers: true } or { IsListIndices: true } or { IsListFlatten: true } or { IsMapOfEntries: true } } => true,
        ScalarExpr.Cast { targetType: var to } when Written(to) is NestedType => true,
        ScalarExpr.Function { func.IsCheckedCast: true, returnType: LogicalType.Arrow { arrowType: NestedType } } => true,
        ScalarExpr.Literal { value: LiteralValue.Null none } when Written(none.DataType) is NestedType => true,
        ScalarExpr.Conditional c => LooksNested(c.ifTrue) || LooksNested(c.ifFalse),
        _ => Read(e) is { } type && StorageTypes.Carried(type) is { } storage && StorageTypes.IsNested(storage),
    };

    // The type of what a column, or a read of a part of one (a field, an item, a map's value, its keys or values), gives; null for another expression.
    private IArrowType? Read(ScalarExpr e) => e switch
    {
        ScalarExpr.Column c => TypeOf(Number(c.name)),
        ScalarExpr.Function { func.IsStructFieldByName: true, args: [var whole, ScalarExpr.Literal { value: LiteralValue.String name }] } =>
            Read(whole) is StructType type && type.GetFieldIndex(name.Item, StringComparer.Ordinal) is >= 0 and var field ? type.Fields[field].DataType : null,
        ScalarExpr.Function { func.IsListGet: true, args: [var whole, _] } => ItemOf(Read(whole)),
        ScalarExpr.Function { func.IsListMode: true, args: [var whole] } => ItemOf(Read(whole)),
        ScalarExpr.Function { func.IsListFlatten: true, args: [var whole] } => ItemOf(Read(whole)),
        ScalarExpr.Function { func.IsMapGet: true, args: [var whole, _] } => Read(whole) is MapType map ? map.ValueField.DataType : null,
        ScalarExpr.Function { func: { IsMapKeys: true } or { IsMapValues: true }, args: [var whole] } f =>
            Read(whole) is MapType map ? new ListType(f.func.IsMapKeys ? map.KeyField.DataType : map.ValueField.DataType) : null,
        // A list made of a list's items is of the list's type.
        ScalarExpr.Function { func: { IsListHead: true } or { IsListTail: true } or { IsListSlice: true } or { IsListReverse: true } or { IsListSort: true } or { IsListUnique: true }
            or { IsListIntersection: true } or { IsListUnion: true } or { IsListDifference: true } or { IsListConcat: true }, args: { IsEmpty: false } args } => Read(args.Head),
        _ => null,
    };
}
