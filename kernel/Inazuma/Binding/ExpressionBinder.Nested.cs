using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Kernels;
using Microsoft.FSharp.Collections;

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
                if (!(f.func.IsMapLen ? TypeOf(lists) is MapType : TypeOf(lists) is ListType or LargeListType)) return null;
                int target = Add(UInt32Type.Default, e, Under(lists));
                Steps.Add(new ListLengthStep(target, lists));
                return target;
            }
            case ScalarExpr.Function { func: { IsMapKeys: true } or { IsMapValues: true }, args: [var whole] } f:
            {
                int maps = Bind(whole, node);
                if (maps == None) return None;
                if (TypeOf(maps) is not MapType map) return null;
                int target = Add(new ListType(f.func.IsMapKeys ? map.KeyField.DataType : map.ValueField.DataType), e, Under(maps));
                Steps.Add(new MapPartStep(target, maps, f.func.IsMapKeys ? 0 : 1));
                return target;
            }
            case ScalarExpr.Function { func: { IsMapGet: true } or { IsMapContainsKey: true }, args: [var whole, var looked] } f:
            {
                int maps = Bind(whole, node), key = Bind(looked, node);
                if (maps == None || key == None) return None;
                if (TypeOf(maps) is not MapType map || !SameKind(map.KeyField.DataType, TypeOf(key))) return null;
                IArrowType type = f.func.IsMapGet ? ValueTypes.ValueType(map.ValueField.DataType) : BooleanType.Default;
                int target = Add(type, e, Under(maps, key), type is Decimal128Type decimals ? decimals.Precision : 0);
                Steps.Add(new MapKeyStep(target, maps, key, f.func.IsMapContainsKey));
                return target;
            }
            case ScalarExpr.Function { func.IsListGet: true, args: [var whole, var at] }:
            {
                int lists = Bind(whole, node), index = Bind(at, node);
                if (lists == None || index == None) return None;
                IArrowType? item = TypeOf(lists) switch
                {
                    ListType list => list.ValueDataType,
                    LargeListType list => list.ValueDataType,
                    _ => null,
                };
                if (item is null || TypeOf(index) is not (Int32Type or Int64Type or NullType)) return null;
                item = ValueTypes.ValueType(item);
                int target = Add(item, e, Under(lists, index), item is Decimal128Type decimals ? decimals.Precision : 0);
                Steps.Add(new ListItemStep(target, lists, index));
                return target;
            }
            // The sum of a list's integers taken in a wider type, which holds it whatever the items (the frontends' checked
            // sums: a CheckedNarrow around it brings the total back): the items are added as they lie, widened one by one.
            case ScalarExpr.Function { func.IsListSum: true, args: [ScalarExpr.Cast { expr: var narrow, targetType: var listed }] } when WideItems(listed) is { } wide:
            {
                int lists = Bind(narrow, node);
                if (lists == None) return None;
                if ((ItemOf(TypeOf(lists)), wide) is not ((Int32Type, Int64Type) or (Int64Type, Decimal128Type { Scale: 0, Precision: DecimalMath.MaxDigits }))) return null;
                // (Of longs: the 19 digits of an item and the 10 of how many a list has at most.)
                int target = Add(wide, e, Under(lists), 29);
                Steps.Add(new ListSumStep(target, lists, Storage(wide)));
                return target;
            }
            case ScalarExpr.Function { func: { IsListSum: true } or { IsListMean: true } or { IsListMin: true } or { IsListMax: true }, args: [var whole] } f:
            {
                int lists = Bind(whole, node);
                if (lists == None) return None;
                if (ItemOf(TypeOf(lists)) is not { } item || StorageTypes.TryOf(item) is null) return null;
                item = ValueTypes.ValueType(item);
                StorageType items = Storage(item);
                if (f.func.IsListSum)
                {
                    // Numbers alone have a sum (not dates or times, however they are stored).
                    if (item is not (IntegerType or FloatType or DoubleType or Decimal128Type) || ListBlocks.SumOf(items) is not { } sums) return null;
                    if (item is Decimal128Type decimals)
                    {
                        // It may fail: on the rows of the branch being bound alone.
                        int total = Add(new Decimal128Type(DecimalMath.MaxDigits, decimals.Scale), e, _guard, DecimalMath.MaxDigits);
                        Steps.Add(new ListDecimalSumStep(total, lists, Active(node), _registers[total].Shown));
                        return total;
                    }
                    // Of integers of fewer than 32 bits it is a long.
                    int target = Add(sums == items ? item : Int64Type.Default, e, Under(lists));
                    Steps.Add(new ListSumStep(target, lists, sums));
                    return target;
                }
                if (f.func.IsListMean)
                {
                    if (item is not (IntegerType or FloatType or DoubleType) || !ListBlocks.HasMean(items)) return null;
                    int target = Add(DoubleType.Default, e, Under(lists));
                    Steps.Add(new ListMeanStep(target, lists));
                    return target;
                }
                else
                {
                    if (!ListBlocks.HasExtreme(items)) return null;
                    int target = Add(item, e, Under(lists), item is Decimal128Type decimals ? decimals.Precision : 0);
                    Steps.Add(new ListExtremeStep(target, lists, f.func.IsListMax));
                    return target;
                }
            }
            case ScalarExpr.Function { func: ScalarFunction.ListContains { nullsEqual: var nullsEqual }, args: [var whole, var looked] }:
            {
                int lists = Bind(whole, node), value = Bind(looked, node);
                if (lists == None || value == None) return None;
                if (ItemOf(TypeOf(lists)) is not { } item || StorageTypes.Carried(item) is null || !SameKind(ValueTypes.ValueType(item), TypeOf(value))) return null;
                int target = Add(BooleanType.Default, e, Under(lists, value));
                Steps.Add(new ListContainsStep(target, lists, value, nullsEqual));
                return target;
            }
            case ScalarExpr.Function { func: ScalarFunction.ListJoin { skipNulls: var skipNulls }, args: [var whole, ScalarExpr.Literal { value: LiteralValue.String separator }] }:
            {
                int lists = Bind(whole, node);
                if (lists == None) return None;
                if (ItemOf(TypeOf(lists)) is not (StringType or StringViewType or NullType)) return null;
                int target = Add(StringViewType.Default, e, Under(lists));
                Steps.Add(new ListJoinStep(target, lists, System.Text.Encoding.UTF8.GetBytes(separator.Item), skipNulls));
                return target;
            }
            // Lists made of a list's items: the type is the list's own.
            case ScalarExpr.Function { func: { IsListHead: true } or { IsListTail: true } or { IsListSlice: true }, args: var sliced } f when sliced.Length == (f.func.IsListSlice ? 3 : 2):
            {
                ScalarExpr[] numbers = [.. sliced.Skip(1)];
                int lists = Bind(sliced[0], node);
                // (Every item from an offset on is written as a count no list has.)
                int[] counts = [.. numbers.Select(number => number is ScalarExpr.Literal { value: LiteralValue.Int64 { Item: long.MaxValue } } ? int.MinValue : Bind(number, node))];
                if (lists == None || counts.Contains(None)) return None;
                if (ItemOf(TypeOf(lists)) is null || counts.Any(count => count != int.MinValue && TypeOf(count) is not (Int32Type or Int64Type or NullType))) return null;
                for (int c = 0; c < counts.Length; c++) counts[c] = counts[c] == int.MinValue ? None : counts[c];
                int target = Add(TypeOf(lists), e, Under([lists, .. counts.Where(static count => count != None)]));
                Steps.Add(f.func.IsListSlice ? new ListSliceStep(target, lists, counts[0], counts[1], false) : new ListSliceStep(target, lists, None, counts[0], f.func.IsListTail));
                return target;
            }
            case ScalarExpr.Function { func.IsListReverse: true, args: [var whole] }:
            {
                int lists = Bind(whole, node);
                if (lists == None) return None;
                if (ItemOf(TypeOf(lists)) is null) return null;
                int target = Add(TypeOf(lists), e, Under(lists));
                Steps.Add(new ListReverseStep(target, lists));
                return target;
            }
            case ScalarExpr.Function { func: { IsListSort: true } or { IsListUnique: true }, args: var sorted } f
                when f.func.IsListUnique ? sorted.Length == 1 : sorted.Length == 2 && sorted[1] is ScalarExpr.Literal { value: LiteralValue.Bool }:
            {
                int lists = Bind(sorted[0], node);
                if (lists == None) return None;
                // Items that are lists or structs are not put in order here yet.
                if (ItemOf(TypeOf(lists)) is not { } item || !ListBlocks.HasOrder(Storage(item))) return null;
                int target = Add(TypeOf(lists), e, Under(lists));
                Steps.Add(new ListSortStep(target, lists, f.func.IsListSort && sorted[1] is ScalarExpr.Literal { value: LiteralValue.Bool { Item: true } }, f.func.IsListUnique));
                return target;
            }
            case ScalarExpr.Function { func: { IsListIntersection: true } or { IsListUnion: true } or { IsListDifference: true }, args: [var one, var other] } f:
            {
                int first = Bind(one, node), second = Bind(other, node);
                if (first == None || second == None) return None;
                if (ItemOf(TypeOf(first)) is not { } item || ItemOf(TypeOf(second)) is not { } items || !ListBlocks.HasOrder(Storage(item)) || !SameKind(ValueTypes.ValueType(item), ValueTypes.ValueType(items))) return null;
                int target = Add(TypeOf(first), e, Under(first, second));
                Steps.Add(new ListSetStep(target, first, second, f.func.IsListIntersection ? ListBlocks.SetKind.Both : f.func.IsListUnion ? ListBlocks.SetKind.Either : ListBlocks.SetKind.FirstAlone));
                return target;
            }
            case ScalarExpr.Function { func.IsListConcat: true, args: [var one, var other] }:
            {
                int first = Bind(one, node), second = Bind(other, node);
                if (first == None || second == None) return None;
                // (Items that are lists, maps or structs are not gathered from two blocks.)
                if (ItemOf(TypeOf(first)) is not { } item || ItemOf(TypeOf(second)) is not { } items || StorageTypes.TryOf(item) is null || !SameKind(ValueTypes.ValueType(item), ValueTypes.ValueType(items))) return null;
                int target = Add(TypeOf(first), e, Under(first, second));
                Steps.Add(new ListConcatStep(target, first, second));
                return target;
            }
            // A list of the row's values, which are of one type.
            case ScalarExpr.Function { func.IsListOf: true, args: var items } when items.Length > 0:
            {
                int[] parts = [.. items.Select(item => Bind(item, node))];
                if (parts.Contains(None)) return None;
                IArrowType? item = parts.Select(TypeOf).FirstOrDefault(static t => t is not NullType);
                if (item is null || StorageTypes.TryOf(item) is null || parts.Any(part => !SameKind(item, TypeOf(part)))) return null;
                int target = Add(new ListType(new Field("item", Held(item), true)), e, Under(parts));
                Steps.Add(new ListOfStep(target, parts));
                return target;
            }
            // The registers of the fields are the struct's as they lie; the fields are named by their aliases (InRegisters).
            case ScalarExpr.Function { func.IsAsStruct: true, args: var named } when named.Length > 0 && named.All(static field => field is ScalarExpr.Alias):
            {
                int[] fields = [.. named.Select(field => Bind(((ScalarExpr.Alias)field).expr, node))];
                if (fields.Contains(None)) return None;
                string[] names = [.. named.Select(static field => ((ScalarExpr.Alias)field).alias)];
                if (names.Distinct().Count() < names.Length) return null;
                var type = new StructType([.. fields.Select((field, f) => new Field(names[f], Held(TypeOf(field)), true))]);
                if (StorageTypes.Carried(type) is null) return null;
                int target = Add(type, e, Under(fields));
                Steps.Add(new StructOfStep(target, fields, [.. fields.Select(StorageOf)]));
                return target;
            }
            case ScalarExpr.Function { func: { IsStructFieldByName: true } or { IsStructFieldByIndex: true }, args: [var whole, ScalarExpr.Literal { value: var which }] } f:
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
                int target = Add(item, e, Under(structs), item is Decimal128Type decimals ? decimals.Precision : 0);
                Steps.Add(new StructFieldStep(target, structs, field));
                return target;
            }
            // [key; value; ...; guard]: off the guard's rows the map is null, and no key fails.
            case ScalarExpr.Function { func.IsMapOf: true, args: var args, returnType: LogicalType.Arrow { arrowType: MapType map } } when args.Length % 2 == 1 && args.Length > 1
                && StorageTypes.TryOf(map.KeyField.DataType) is not null && StorageTypes.TryOf(map.ValueField.DataType) is not null:
            {
                ScalarExpr reached = args[args.Length - 1];
                bool always = reached is ScalarExpr.Literal { value: LiteralValue.Bool { Item: true } };
                int guard = always ? None : Bind(reached, node);
                if (!always && guard == None) return None;
                if (!always && TypeOf(guard) is not (BooleanType or NullType)) return null;
                int[] parts = [.. args.Take(args.Length - 1).Select(a => Bind(a, node))];
                if (parts.Contains(None)) return None;
                for (int p = 0; p < parts.Length; p++)
                {
                    if (!SameKind(p % 2 == 0 ? map.KeyField.DataType : map.ValueField.DataType, TypeOf(parts[p]))) return null;
                }
                ScalarExpr[] keys = [.. ScalarExprOps.mapKeys(args)];
                // A key that may be null may fail: on the rows of the branch being bound alone.
                bool fails = !ScalarExprOps.mapKeysNeverNull(args);
                ActiveRows active = fails ? Active(node) : ActiveRows.All;
                int target = Add(map, e, fails ? _guard : guard == None ? Under(parts) : Under([.. parts, guard]));
                Steps.Add(new MapOfStep(target, parts, guard, Distinct(keys), active, _registers[target].Shown));
                return target;
            }
            case ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: MapType to } } cast:
            {
                int maps = Bind(cast.expr, node);
                if (maps == None) return None;
                if (TypeOf(maps) is not MapType from) return null;
                if (ValueTypes.Same(from, to)) return maps;
                if (!Kept(from.KeyField.DataType, to.KeyField.DataType, out ValueProgram? keys) || !Kept(from.ValueField.DataType, to.ValueField.DataType, out ValueProgram? values)) return null;
                int target = Add(to, e, Under(maps));
                Steps.Add(new MapCastStep(target, maps, keys, values, Storage(to.KeyField.DataType), Storage(to.ValueField.DataType)));
                return target;
            }
            case ScalarExpr.Binary { op: { IsEq: true } or { IsNotEq: true } } b when LooksNested(b.left) || LooksNested(b.right):
            {
                int left = Bind(b.left, node), right = Bind(b.right, node);
                if (left == None || right == None) return None;
                if (!StorageTypes.IsNested(_registers[left].Storage) || !ValueTypes.Same(TypeOf(left), TypeOf(right))) return null;
                int target = Add(BooleanType.Default, e, Under(left, right));
                Steps.Add(new NestedEqualStep(target, left, right, b.op.IsNotEq));
                return target;
            }
            case ScalarExpr.Unary { op: { IsIsNull: true } or { IsIsNotNull: true } } u when LooksNested(u.expr):
            {
                int value = Bind(u.expr, node);
                if (value == None) return None;
                if (!StorageTypes.IsNested(_registers[value].Storage)) return null;
                int target = Add(BooleanType.Default, e, Under(value));
                Steps.Add(new NestedNullStep(target, value, u.op.IsIsNotNull));
                return target;
            }
            default:
                return null;
        }

        // The type of the items of a list type that is one of whole numbers of 64 bits or of decimals; null for another type.
        static IArrowType? WideItems(LogicalType type) => type switch
        {
            LogicalType.ListOf { element: LogicalType.Arrow { arrowType: Int64Type or Decimal128Type } wide } => wide.arrowType,
            LogicalType.Arrow { arrowType: var list } when ItemOf(list) is Int64Type or Decimal128Type => ItemOf(list),
            _ => null,
        };

        // The type of a list's items; null for another type.
        static IArrowType? ItemOf(IArrowType type) => type switch
        {
            ListType list => list.ValueDataType,
            LargeListType list => list.ValueDataType,
            _ => null,
        };

        // The type a struct has for a field, or a list for its items, whose values are a register's: strings and binaries are views there.
        static IArrowType Held(IArrowType type) => type switch
        {
            StringType => StringViewType.Default,
            BinaryType => BinaryViewType.Default,
            _ => type,
        };

        static StorageType Storage(IArrowType type) => ValueTypes.IsBytes(type) ? StorageType.Views : StorageTypes.Carried(type) ?? StorageTypes.Of(type);

        // Whether the values of one type are those of another as they lie in blocks: the same type, or strings and binaries of any layout.
        static bool SameKind(IArrowType type, IArrowType other) =>
            other is NullType || ValueTypes.Same(type, other)
            || (type, other) is (StringType or StringViewType, StringType or StringViewType) or (BinaryType or BinaryViewType, BinaryType or BinaryViewType);

        // Whether a cast between the types of a map's keys or values gives each value one of the new type (FilterShapes.castKeepsValues): as it is, or through a program.
        static bool Kept(IArrowType from, IArrowType to, out ValueProgram? program)
        {
            program = null;
            if (SameKind(to, from) && from is not NullType) return true;
            if (!FilterShapes.castKeepsValues(from, to) || StorageTypes.TryOf(from) is null || StorageTypes.TryOf(to) is null) return false;
            var schema = new Schema([new Field("0", from, true)], null);
            program = FilterLowering.tryValue(schema, ScalarExpr.NewCast(ScalarExpr.NewColumn("0"), LogicalType.NewArrow(to), false)).Item1;
            return program is not null;
        }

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

    // Whether an expression over registers gives lists, maps or structs, as far as it shows before it is bound.
    private bool LooksNested(ScalarExpr e) => e switch
    {
        ScalarExpr.Function { func: { IsMapOf: true } or { IsMapKeys: true } or { IsMapValues: true } or { IsAsStruct: true } or { IsListOf: true } } => true,
        ScalarExpr.Cast { targetType: LogicalType.Arrow { arrowType: MapType or ListType or LargeListType or StructType } } => true,
        ScalarExpr.Literal { value: LiteralValue.Null { DataType: LogicalType.Arrow { arrowType: MapType or ListType or LargeListType or StructType } } } => true,
        ScalarExpr.Conditional c => LooksNested(c.ifTrue) || LooksNested(c.ifFalse),
        _ => Read(e) is { } type && StorageTypes.Carried(type) is { } storage && StorageTypes.IsNested(storage),
    };

    // The type of what a column, or a read of a part of one (a field, an item, a map's value, its keys or values), gives; null for another expression.
    private IArrowType? Read(ScalarExpr e) => e switch
    {
        ScalarExpr.Column c => TypeOf(Number(c.name)),
        ScalarExpr.Function { func.IsStructFieldByName: true, args: [var whole, ScalarExpr.Literal { value: LiteralValue.String name }] } =>
            Read(whole) is StructType type && type.GetFieldIndex(name.Item, StringComparer.Ordinal) is >= 0 and var field ? type.Fields[field].DataType : null,
        ScalarExpr.Function { func.IsListGet: true, args: [var whole, _] } => Read(whole) switch
        {
            ListType list => list.ValueDataType,
            LargeListType list => list.ValueDataType,
            _ => null,
        },
        ScalarExpr.Function { func.IsMapGet: true, args: [var whole, _] } => Read(whole) is MapType map ? map.ValueField.DataType : null,
        ScalarExpr.Function { func: { IsMapKeys: true } or { IsMapValues: true }, args: [var whole] } f =>
            Read(whole) is MapType map ? new ListType(f.func.IsMapKeys ? map.KeyField.DataType : map.ValueField.DataType) : null,
        // A list made of a list's items is of the list's type.
        ScalarExpr.Function { func: { IsListHead: true } or { IsListTail: true } or { IsListSlice: true } or { IsListReverse: true } or { IsListSort: true } or { IsListUnique: true }
            or { IsListIntersection: true } or { IsListUnion: true } or { IsListDifference: true } or { IsListConcat: true }, args: { IsEmpty: false } args } => Read(args.Head),
        _ => null,
    };
}
