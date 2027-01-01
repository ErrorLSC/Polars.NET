using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Microsoft.FSharp.Collections;

namespace Kaminari.Inazuma.Binding;

// Lists, maps and structs: their functions are in the files of Lists and Maps, what the two share is here. The types come from the registers, not from the IR's
// inference, which knows a list made by a function as its own list type and not as Arrow's.
internal sealed partial class ExpressionBinder
{
    /// <summary>The register of a function of lists, maps or structs, a comparison of two nested values or a null test of one; null for another expression, or operands it does not take.</summary>
    private int? Nested(ScalarExpr e, string node) => OfList(e, node) ?? ListMade(e, node) ?? OfMap(e, node) ?? OfStruct(e, node) ?? OfNestedValue(e, node);

    /// <summary>The register of a comparison of two nested values, or a null test of one. Null for another expression, or operands it does not take.</summary>
    private int? OfNestedValue(ScalarExpr e, string node)
    {
        switch (e)
        {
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
            default:
                return null;
        }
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
            or { IsListHead: true } or { IsListTail: true } or { IsListSlice: true } or { IsListReverse: true } or { IsListSort: true } or { IsListUnique: true } or { IsListUniqueBy: true } or { IsListGroupBy: true } or { IsListSelect: true }
            or { IsListIntersection: true } or { IsListUnion: true } or { IsListDifference: true } or { IsListConcat: true } or { IsListZip: true } or { IsListNumbers: true } or { IsListIndices: true } or { IsEquiWidthBins: true } or { IsListFlatten: true } or { IsMapOfEntries: true } or { IsJsonEntries: true } } => true,
        // (A list made of one that is bound in a list of its own, to be read more than once.)
        ScalarExpr.Function { func.IsListGet: true, args: [ScalarExpr.Function { func.IsListEval: true, args: [_, ScalarExpr.Aggregation { kind: AggKind.Counts { measure.IsEntropy: false } }] }, _] } => true, // a map, or a list, made of the counts of the items
        ScalarExpr.Function { func.IsListGet: true, args: [ScalarExpr.Function { func.IsListEval: true, args: [_, ScalarExpr.Function { func.IsListHead: true }] }, _] } => true,
        ScalarExpr.Cast { targetType: var to } when Written(to) is NestedType => true,
        ScalarExpr.Function { func.IsCheckedCast: true, returnType: LogicalType.Arrow { arrowType: NestedType } } => true,
        ScalarExpr.Udf { returnType: var given } when Written(given) is NestedType => true,
        ScalarExpr.Function { func.IsListFold: true, returnType: var led } when Written(led) is NestedType => true,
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
        ScalarExpr.Function { func: { IsListHead: true } or { IsListTail: true } or { IsListSlice: true } or { IsListReverse: true } or { IsListSort: true } or { IsListUnique: true } or { IsListUniqueBy: true } or { IsListSelect: true }
            or { IsListIntersection: true } or { IsListUnion: true } or { IsListDifference: true } or { IsListConcat: true }, args: { IsEmpty: false } args } => Read(args.Head),
        _ => null,
    };
}
