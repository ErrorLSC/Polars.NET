using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Microsoft.FSharp.Collections;

namespace Kaminari.Inazuma.Binding;

// Maps and structs, looked into and made: a step each (NestedSteps).
internal sealed partial class ExpressionBinder
{
    /// <summary>The register of a function of maps, or of a map made. Null for another expression, or operands it does not take.</summary>
    private int? OfMap(ScalarExpr e, string node)
    {
        switch (e)
        {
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
            default:
                return null;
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

    /// <summary>The register of a struct made, or of a field of one. Null for another expression, or operands it does not take.</summary>
    private int? OfStruct(ScalarExpr e, string node)
    {
        switch (e)
        {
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
            default:
                return null;
        }
    }
}
