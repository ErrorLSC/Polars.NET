using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Text;
using Microsoft.FSharp.Collections;

namespace Kaminari.Inazuma.Binding;

// Functions and conversions that no program of the readers has: a step each.
internal sealed partial class ExpressionBinder
{
    /// <summary>The register of such a function; null for another expression, or operands it does not take.</summary>
    private int? Function(ScalarExpr e, string node) => OfTime(e, node) ?? OfText(e, node) ?? OfPattern(e, node) ?? OfNumber(e, node) ?? OfJson(e, node) ?? OfGuard(e, node);

    /// <summary>The register of a function that fails the query on some values, or gives others for them, under the guard that says where it is reached. Null for another expression.</summary>
    private int? OfGuard(ScalarExpr e, string node)
    {
        switch (e)
        {
            case ScalarExpr.Function { func: ScalarFunction.RequirePresent { message: var message }, args: var all } when IsTrue(all.Last()):
            {
                int value = Bind(all.Head, node);
                int[] shown = [.. all.Skip(1).SkipLast(1).Select(s => Bind(s, node))];
                if (value == None || shown.Contains(None)) return None;
                // On a row of another branch the value stands for nothing.
                int target = Add(_registers[value].Type, e, _guard ?? Under([value]), _registers[value].Digits);
                Steps.Add(new PresentStep(target, value, shown, message, Active(node)));
                return target;
            }
            // The members of an enum: values that must be some of a list, and what stands for each of them.
            case ScalarExpr.Function { func: ScalarFunction.RequireListed { values: var listed, message: var message }, args: [var value, var guard] } when IsTrue(guard) && TypeOf(value) is IntegerType:
            {
                int values = Bind(value, node), test = Bind(ScalarExpr.NewInList(value, InListSource.NewLiterals(listed), false, false), node);
                if (values == None || test == None) return None;
                int target = Add(_registers[values].Type, e, _guard ?? Under(values));
                Steps.Add(new ListedStep(target, values, test, message, Active(node)));
                return target;
            }
            case ScalarExpr.Function { func: ScalarFunction.ReplaceStrict { oldValues: var old, newValues: var given }, args: { IsEmpty: false } args } f
                when TypeOf(args.Head) is { } from && Written(f.returnType) is { } to && LookupOf(old, from, given, to) is { } lookup:
            {
                // (Without a value for those not listed, one fails the query.)
                bool isStrict = args.Tail.IsEmpty;
                int values = Bind(args.Head, node), otherwise = isStrict ? None : Bind(args.Tail.Head, node);
                if (values == None || !isStrict && (otherwise == None || Common(TypeOf(otherwise), to) is null)) return None;
                IArrowType type = ValueTypes.IsBytes(to) ? StringViewType.Default : to;
                return isStrict
                    ? Failing(e, type, [values], true, true, 0, node, (target, active, shown) => new LookupStep(target, values, lookup, active!, shown))
                    : Made(e, type, [values, otherwise], target => new LookupOrStep(target, values, otherwise, lookup));
            }
            // Where a guard is not true there is null, and no failure.
            case ScalarExpr.Function { func: var f, args: [var value, var guard], returnType: var type } when (f.IsCheckedRescale || f.IsCheckedNarrow || f.IsCheckedCast || f.IsRequireListed || f.IsJsonRead || f.IsJsonReadAll || f.IsJsonEntries || f.IsParsedDecimal || f.IsCheckedFloatingToDecimal) && !IsTrue(guard):
                return Guarded(guard, type, always => ScalarExpr.NewFunction(f, Microsoft.FSharp.Collections.ListModule.OfArray([value, always]), type));
            case ScalarExpr.Function { func: { IsRequirePresent: true } required, args: var given } when !IsTrue(given.Last()) && TypeOf(given.Head) is { } present:
                return Guarded(given.Last(), LogicalType.NewArrow(present), always => ScalarExpr.NewFunction(required, ListModule.OfArray([.. given.SkipLast(1), always]), LogicalType.NewArrow(present)));
            case ScalarExpr.Function { func: { IsJsonChanged: true } change, args: var texts, returnType: var made } when !IsTrue(texts.Last()):
                return Guarded(texts.Last(), made, always => ScalarExpr.NewFunction(change, ListModule.OfArray([.. texts.SkipLast(1), always]), made));
            case ScalarExpr.Function { func: { IsVectorDistance: true } vectors, args: [var one, var other, var guard], returnType: var type } when !IsTrue(guard):
                return Guarded(guard, type, always => ScalarExpr.NewFunction(vectors, Microsoft.FSharp.Collections.ListModule.OfArray([one, other, always]), type));
            case ScalarExpr.Function { func: { IsSeriesCount: true } numbers, args: [var first, var stop, var step, var guard], returnType: var type } when !IsTrue(guard):
                return Guarded(guard, type, always => ScalarExpr.NewFunction(numbers, Microsoft.FSharp.Collections.ListModule.OfArray([first, stop, step, always]), type));
            case ScalarExpr.Function { func: { IsAssertCount: true } check, args: [var count, var value, var guard] } when !IsTrue(guard) && TypeOf(value) is { } held:
                return Guarded(guard, LogicalType.NewArrow(held), always => ScalarExpr.NewFunction(check, Microsoft.FSharp.Collections.ListModule.OfArray([count, value, always]), LogicalType.NewArrow(held)));
            default:
                return null;
        }

        int Guarded(ScalarExpr guard, LogicalType type, Func<ScalarExpr, ScalarExpr> under)
        {
            ScalarExpr none = ScalarExpr.NewLiteral(LiteralValue.NewNull(type));
            return Bind(guard is ScalarExpr.Literal ? none : ScalarExpr.NewConditional(guard, under(ScalarExpr.NewLiteral(LiteralValue.NewBool(true))), none), node);
        }
    }

    /// <summary>The register of what is read of JSON texts; null for another expression.</summary>
    private int? OfJson(ScalarExpr e, string node)
    {
        switch (e)
        {
            case ScalarExpr.Function { func: ScalarFunction.JsonRead { reading: var reading, path: var path }, args: [var text, var guard] } when IsTrue(guard) && IsText(text):
            {
                int input = Bind(text, node);
                IArrowType read = reading.IsLength ? Int64Type.Default : reading.IsExists ? BooleanType.Default : reading.IsNames ? s_texts : StringViewType.Default;
                return input == None ? None : Failing(e, read, [input], true, true, 0, node, (target, active, shown) =>
                    reading.IsNames ? new JsonListStep(target, input, JsonPath.Parse(path), names: true, default, active!, shown) : new JsonReadStep(target, input, JsonPath.Parse(path), AskedBy(reading), active!, shown));
            }
            case ScalarExpr.Function { func: ScalarFunction.JsonReadAll { reading: var reading, path: var path }, args: [var text, var guard] } when IsTrue(guard) && IsText(text):
            {
                int input = Bind(text, node);
                return input == None ? None : Failing(e, s_texts, [input], true, true, 0, node, (target, active, shown) => new JsonListStep(target, input, JsonPath.Parse(path), names: false, AskedBy(reading), active!, shown));
            }
            case ScalarExpr.Function { func.IsJsonValid: true, args: [var text] } when IsText(text):
                return Mapped(e, text, BooleanType.Default, node, static (in block, scratch, memo, wanted) => TextBlocks.AreJson(block, wanted, scratch, memo));
            case ScalarExpr.Function { func: ScalarFunction.JsonMade { making: var making, writings: var writings, zone: var zone }, args: var values } when values.Length == writings.Length && TimeZoneOffsets.For(zone) is { } clocks:
            {
                int[] inputs = [.. values.Select(v => Bind(v, node))];
                if (inputs.Contains(None)) return None;
                TextBlocks.JsonValueWriter?[] writers = [.. inputs.Zip(writings, (input, writing) => TextBlocks.JsonWriterOf(TypeOf(input), FormOf(writing), clocks))];
                if (writers.Contains(null)) return null;
                return Made(e, StringViewType.Default, inputs, target => new JsonMadeStep(target, inputs, writers!, making.IsArray ? JsonGathering.Array : making.IsObject ? JsonGathering.Object : JsonGathering.Value));
            }
            case ScalarExpr.Function { func: ScalarFunction.JsonChanged { change: var change }, args: var texts } when IsTrue(texts.Last()) && texts.SkipLast(1).All(text => IsText(text) || TypeOf(text) is NullType):
            {
                int[] inputs = [.. texts.SkipLast(1).Select(text => Bind(text, node))];
                if (inputs.Contains(None)) return None;
                (JsonEdit? kind, string? path) = ChangeOf(change);
                return Failing(e, kind is null ? BooleanType.Default : StringViewType.Default, inputs, true, true, 0, node, (target, active, shown) => new JsonChangeStep(target, inputs, kind, path is null ? null : JsonPath.Parse(path), active!, shown));
            }
            case ScalarExpr.Function { func: ScalarFunction.JsonEntries { path: var path, isTree: var isTree }, args: [var text, var guard] } when IsTrue(guard) && IsText(text):
            {
                int input = Bind(text, node);
                return input == None ? None : Failing(e, s_entries, [input], true, true, 0, node, (target, active, shown) => new JsonEntriesStep(target, input, path, isTree, active!, shown));
            }
            default:
                return null;
        }

        static JsonForm FormOf(JsonWriting writing) => writing switch
        {
            JsonWriting.Items items => new(JsonFormKind.ByType, [FormOf(items.Item)]),
            JsonWriting.Fields fields => new(JsonFormKind.ByType, [.. fields.Item.Select(FormOf)]),
            JsonWriting.Entries entries => new(JsonFormKind.Entries, [FormOf(entries.Item)]),
            { IsJson: true } => new(JsonFormKind.Json, []),
            _ => JsonForm.ByType,
        };

        // (No change: whether the one is in the other.)
        static (JsonEdit? Change, string? Path) ChangeOf(JsonChange change) => change switch
        {
            JsonChange.Put put => (put.inserts && put.replaces ? JsonEdit.Set : put.inserts ? JsonEdit.Insert : JsonEdit.Replace, put.path),
            JsonChange.Remove remove => (JsonEdit.Remove, remove.path),
            { IsContains: true } => (null, null),
            { IsPretty: true } => (JsonEdit.Pretty, null),
            { IsSorted: true } => (JsonEdit.Sorted, null),
            { IsWithoutNulls: true } => (JsonEdit.WithoutNulls, null),
            { IsStructure: true } => (JsonEdit.Structure, null),
            { IsMergePatch: true } => (JsonEdit.MergePatch, null),
            { IsDeepMerge: true } => (JsonEdit.DeepMerge, null),
            { IsDifference: true } => (JsonEdit.Difference, null),
            _ => (JsonEdit.Compact, null),
        };
    }

    /// <summary>What a JSON text is taken apart into.</summary>
    private static readonly ListType s_entries = new(new Apache.Arrow.Field("item",
        new StructType([.. TextBlocks.JsonEntryFields.ToArray().Select(static name => new Apache.Arrow.Field(name, name is "id" or "parent" ? UInt64Type.Default : StringViewType.Default, true))]), true));

    /// <summary>A string without the space around it.</summary>
    private static ScalarExpr WithoutSpace(ScalarExpr text) =>
        ScalarExpr.NewFunction(ScalarFunction.Strip, Microsoft.FSharp.Collections.ListModule.OfArray([text, ScalarExpr.NewLiteral(LiteralValue.NewNull(LogicalTypes.String))]), LogicalTypes.String);

    /// <summary>Strings read as values of <paramref name="type"/>: one that is none fails the query on the rows of the branch being bound (<paramref name="strict"/>), or is null.</summary>
    private int Read(ScalarExpr e, ScalarExpr text, IArrowType type, bool strict, string node)
    {
        int input = Bind(text, node);
        if (input == None) return None;
        return Failing(e, type, [input], strict, true, OwnDigits(type), node, (target, active, shown) => new TextCastStep(target, input, type, active, shown));
    }

    /// <summary>Texts and integers as a table to look values up in; null for values of other types, or one its type does not hold. (A key the column's type does not hold is in no row.)</summary>
    private static Lookup? LookupOf(IEnumerable<LiteralValue> keys, IArrowType from, IEnumerable<LiteralValue> values, IArrowType to)
    {
        if (!IsLookedUp(from) || !IsLookedUp(to)) return null;
        (byte[]? Key, byte[]? Value)[] pairs = [.. keys.Zip(values, (key, value) => (Stored(key, from), Stored(value, to))).Where(static pair => pair.Item1 is not null)];
        return pairs.Any(static pair => pair.Value is null) ? null
            : new(StorageTypes.InBlocks(from), [.. pairs.Select(static pair => pair.Key!)], StorageTypes.InBlocks(to), [.. pairs.Select(static pair => pair.Value!)]);

        static bool IsLookedUp(IArrowType type) => type is IntegerType or StringType or StringViewType;
    }

    private static IArrowType UuidType => ((LogicalType.Arrow)LogicalTypes.Uuid).arrowType;

    private static JsonAsked AskedBy(JsonReading reading) =>
        reading.IsJson ? JsonAsked.Json : reading.IsText ? JsonAsked.Text : reading.IsScalar ? JsonAsked.Scalar : reading.IsType ? JsonAsked.Type : reading.IsLength ? JsonAsked.Length : JsonAsked.Exists;

    /// <summary>Lists of strings.</summary>
    private static readonly ListType s_texts = new(new Apache.Arrow.Field("item", StringViewType.Default, true));

    /// <summary>Whether an expression over registers gives strings.</summary>
    private bool IsText(ScalarExpr text) => TypeOf(text) is StringType or StringViewType;

    /// <summary>Whether an expression over registers gives binaries, of any length each.</summary>
    private bool IsBinary(ScalarExpr bytes) => TypeOf(bytes) is BinaryType or BinaryViewType;

    /// <summary>How a function takes values of a type: strings and binaries as views.</summary>
    private static StorageType StorageOf(IArrowType type) => type is NullType ? StorageType.Null : ValueTypes.IsBytes(type) ? StorageType.Views : StorageTypes.Of(type);

    /// <summary>Whether a guard is the literal true: every row is taken.</summary>
    private static bool IsTrue(ScalarExpr guard) => guard is ScalarExpr.Literal { value: LiteralValue.Bool { Item: true } };

    private static ScalarExpr Text(string value) => ScalarExpr.NewLiteral(LiteralValue.NewString(value));

    /// <summary>The text of a literal, empty for a null; null for one of another type.</summary>
    private static string? TextOf(ScalarExpr.Literal literal) => literal.value switch
    {
        LiteralValue.String s => s.Item,
        LiteralValue.Null => "",
        _ => null,
    };

    /// <summary>Strings one behind another; null where one of them is of another type.</summary>
    private int? Joined(ScalarExpr e, ScalarExpr[] pieces, string node)
    {
        if (!pieces.All(p => TypeOf(p) is StringType or StringViewType or NullType)) return null;
        // Literals that follow one another are one piece, and an empty one is none: fewer pieces to put behind each other for every row.
        List<ScalarExpr> joined = [];
        string known = "";
        foreach (ScalarExpr piece in pieces)
        {
            if (piece is ScalarExpr.Literal literal && TextOf(literal) is { } text)
            {
                known += text;
                continue;
            }
            if (known.Length > 0) joined.Add(Text(known));
            known = "";
            joined.Add(piece);
        }
        if (known.Length > 0 || joined.Count == 0) joined.Add(Text(known));
        int[] inputs = [.. joined.Select(p => Bind(p, node))];
        if (inputs.Contains(None)) return None;
        return Made(e, StringViewType.Default, inputs, target => new ConcatStep(target, inputs));
    }

    /// <summary>The places a number is rounded to: none said are 0; null where they are no literal, or below 0.</summary>
    private static long? Places(FSharpList<ScalarExpr> args) => args switch
    {
        [] => 0,
        [ScalarExpr.Literal digits] => Whole(digits) is >= 0 and var places ? places : null,
        _ => null,
    };

    private int? Rounded(ScalarExpr e, ScalarExpr number, long digits, MidpointRounding mode, IArrowType type, string node)
    {
        switch (type)
        {
            case IntegerType:
                return Bind(number, node);
            // As many places as .NET rounds to.
            case FloatType or DoubleType when digits <= (type is FloatType ? 6 : 15):
                return Mapped(e, number, type, node, (in block, scratch) => type is FloatType ? BlockKernels.Round<float>(block, (int)digits, mode, scratch) : BlockKernels.Round<double>(block, (int)digits, mode, scratch));
            case Decimal128Type { Scale: >= 0 } decimals when TypeOf(number) is Decimal128Type:
            {
                int input = Bind(number, node);
                if (input == None || digits >= decimals.Scale) return input;
                // Rounded up, 9.99 is 10.0.
                int most = _registers[input].Digits + (mode == MidpointRounding.ToZero ? 0 : 1);
                return Failing(e, type, [input], true, most > DecimalMath.MaxDigits, most, node,
                    (target, active, shown) => new DecimalRoundStep(target, new(input, decimals.Scale), decimals.Scale - (int)digits, mode, active!, shown));
            }
            default:
                return null;
        }
    }

    /// <summary>The register of what a function makes of the values of one operand, each by itself.</summary>
    private int Mapped(ScalarExpr e, ScalarExpr operand, IArrowType type, string node, Mapping function) =>
        Mapped(e, operand, type, node, (target, input) => new MappedStep(target, input, function));

    private int Mapped(ScalarExpr e, ScalarExpr operand, IArrowType type, string node, MemoMapping function, bool asksEntries = true) =>
        Mapped(e, operand, type, node, (target, input) => new MemoMappedStep(target, input, function, asksEntries));

    private int Mapped(ScalarExpr e, ScalarExpr operand, IArrowType type, string node, WantedMapping function, int digits = 0) =>
        Mapped(e, operand, type, node, (target, input) => new WantedMappedStep(target, input, function), digits);

    /// <summary>The same by a step of its own.</summary>
    private int Mapped(ScalarExpr e, ScalarExpr operand, IArrowType type, string node, Func<int, int, Step> step, int digits = 0)
    {
        int input = Bind(operand, node);
        if (input == None) return None;
        return Made(e, type, [input], target => step(target, input), digits);
    }

    /// <summary>A new register of <paramref name="type"/> for <paramref name="e"/>, made of <paramref name="inputs"/> by the step that <paramref name="step"/> gives for it.</summary>
    private int Made(ScalarExpr e, IArrowType type, ReadOnlySpan<int> inputs, Func<int, Step> step, int digits = 0)
    {
        int target = Add(type, e, Under(inputs), digits);
        Steps.Add(step(target));
        return target;
    }

    private static long? Whole(ScalarExpr.Literal literal) => literal.value switch
    {
        LiteralValue.Int32 i => i.Item,
        LiteralValue.Int64 i => i.Item,
        LiteralValue.UInt32 i => i.Item,
        _ => null,
    };
}
