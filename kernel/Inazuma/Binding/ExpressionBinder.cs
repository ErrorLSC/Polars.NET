using System.Numerics;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Execution;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Binding;

/// <summary>
/// Binds the IR's expressions to registers. The IR's own lowering (<see cref="FilterLowering"/>, the one the file
/// readers filter with) turns the largest parts it can into predicate and value programs; what it does not know (a
/// conditional, a coalesced value, a projected comparison, a literal on its own) is computed into a register of its
/// own first, which the part around it then reads as a column.
/// </summary>
/// <param name="unsupported">Where what the engine does not run is noted, by name.</param>
internal sealed partial class ExpressionBinder(List<string> unsupported)
{
    /// <summary>What binding gives for an expression that is not supported (noted already).</summary>
    public const int None = -1;

    /// <param name="Type">The type of the values (never a dictionary).</param>
    /// <param name="Meaning">What it holds, in the plan's own columns (for messages).</param>
    /// <param name="Under">The branch outside of whose rows it holds no value to be read (null: it holds one for every row).</param>
    /// <param name="Digits">Of decimals: the most digits an unscaled value has, at most its type's.</param>
    private sealed record Register(IArrowType Type, Meaning Meaning, Guard? Under, int Digits)
    {
        public ScalarExpr Shown => Meaning.Shown;

        /// <summary>How its blocks store the values.</summary>
        public StorageType Storage => StorageTypes.InBlocks(Type);
    }

    /// <summary>
    /// What a register holds: <paramref name="holds"/>, over the first <paramref name="count"/> of <paramref name="registers"/>. It is put in the plan's own columns where a message asks for it: written out
    /// for each part of an expression whose parts lie in one another, it would be as long as all of them together.
    /// </summary>
    private sealed class Meaning(ScalarExpr holds, List<Register> registers, int count)
    {
        private ScalarExpr? _shown;

        /// <summary>One in the plan's own columns already. (Not looked through for registers: what is made of the values of a stage before is made of as many parts as there are ways to its columns.)</summary>
        public static Meaning Of(ScalarExpr shown) => new(shown, [], 0) { _shown = shown };

        public ScalarExpr Shown
        {
            get
            {
                if (_shown is { } known) return known;
                // Those it is over first, the earliest first: none then goes down into another.
                for (int r = 0; r < count; r++) registers[r].Meaning.Made();
                return Made();
            }
        }

        private ScalarExpr Made() => _shown ??= Over(holds, registers, count);
    }

    // An expression over registers in the plan's own columns.
    private static ScalarExpr Over(ScalarExpr e, List<Register> registers, int count) => ScalarExprOps.substitute(
        FuncConvert.FromFunc<string, FSharpOption<ScalarExpr>>(name => int.TryParse(name, out int r) && r < count ? registers[r].Shown : FSharpOption<ScalarExpr>.None), e);

    private readonly List<Register> _registers = [];
    private readonly Dictionary<ScalarExpr, List<int>> _known = new(new ExactExpressions()); // over registers: an expression computed twice is computed once (again for rows of other branches)
    private int _predicates;

    public List<Step> Steps { get; } = [];

    public List<Literal> Literals { get; } = [];

    public int Registers => _registers.Count;

    public int Predicates => _predicates;

    public IArrowType TypeOf(int register) => _registers[register].Type;

    /// <summary>Whether a register holds a value to be read for every row, not for those of a branch alone.</summary>
    public bool HoldsEveryRow(int register) => _registers[register].Under is null;

    /// <summary>Another binder of the same registers that has the first <paramref name="steps"/> steps, which this one then has no more.</summary>
    public ExpressionBinder TakeFirst(int steps)
    {
        ExpressionBinder first = new(unsupported) { _predicates = _predicates };
        first._registers.AddRange(_registers);
        first.Literals.AddRange(Literals);
        first.Steps.AddRange(Steps[..steps]);
        foreach (var (named, held) in _held) (first._held[named], first._named[held]) = (held, named);
        Steps.RemoveRange(0, steps);
        return first;
    }

    /// <summary>How a register's blocks store its values.</summary>
    public StorageType StorageOf(int register) => _registers[register].Storage;

    /// <summary>A new register for a column of the source.</summary>
    public int Column(string name, IArrowType type) => AddColumn(type, new Meaning(ScalarExpr.NewColumn(name), _registers, _registers.Count), OwnDigits(type));

    /// <summary>The register of <paramref name="expression"/>, whose columns are those of <paramref name="scope"/>; <see cref="None"/> when it is not supported.</summary>
    public int Bind(ScalarExpr expression, Scope scope, string node) => InRegisters(expression, scope, node) is { } e ? Bind(e, node) : None;

    /// <summary>
    /// The same for the rows <paramref name="where"/> holds for: what may fail in it fails on those alone. What the register has on any other row is no value of the expression's (whatever number
    /// was there, a null or none): only who reads none of those takes it.
    /// </summary>
    public int BindWhere(ScalarExpr expression, ScalarExpr where, Scope scope, string node) =>
        InRegisters(expression, scope, node) is { } e && InRegisters(where, scope, node) is { } test ? InBranch(test, true, () => Bind(e, node)) : None;

    /// <summary>As <see cref="Bind(ScalarExpr, Scope, string)"/>, for a key (of a sort, a grouping, a join, a window).</summary>
    public int BindKey(ScalarExpr expression, Scope scope, string node) => Bind(expression, scope, node) is var register and not None && CanBeKey(register, node) ? register : None;

    /// <summary>
    /// Whether rows are ordered, grouped or matched by a register's values: by lists, maps and structs too, as the rule of
    /// such values says (SEMANTICS.md), where their type is one a key is made of.
    /// </summary>
    public bool CanBeKey(int register, string node)
    {
        if (!StorageTypes.IsNested(_registers[register].Storage) || Kaminari.Sazanami.Grouping.NestedKeys.Are(TypeOf(register))) return true;
        Note($"{node}: a key of {LogicalType.NewArrow(TypeOf(register)).Display} values: {ExactExpressions.Text(Shown(Name(register)))}");
        return false;
    }

    /// <summary>A predicate whose true rows are asked for; null when it is not supported.</summary>
    public PredicateProgram? BindPredicate(ScalarExpr expression, Scope scope, string node) => InRegisters(expression, scope, node) is { } e ? Predicate(e, node) : null;

    /// <summary>The greatest whole number that a register may hold in a row where <paramref name="predicate"/> is true, for each register one of its parts bounds by a literal.</summary>
    public IEnumerable<(int Register, long Most)> Bounds(ScalarExpr predicate, Scope scope, string node)
    {
        foreach (ScalarExpr part in FilterShapes.conjuncts(predicate))
        {
            if (InRegisters(part, scope, node) is not ScalarExpr.Binary b) continue;
            var (e, literal, op) = (b.left, b.right) switch
            {
                (var l, ScalarExpr.Literal r) => (l, r, b.op),
                (ScalarExpr.Literal l, var r) => (r, l, b.op.IsGt ? BinaryOp.Lt : b.op.IsGtEq ? BinaryOp.LtEq : b.op.IsEq ? BinaryOp.Eq : BinaryOp.Gt),
                _ => (b.left, null, b.op),
            };
            if (literal is null || !(op.IsLt || op.IsLtEq || op.IsEq) || Whole(literal) is not { } value || Source(e) is not { } register) continue;
            yield return (register, op.IsLt ? value - (value == long.MinValue ? 0 : 1) : value);
        }
    }

    /// <summary>The register whose values <paramref name="e"/> has, as they are or cast to a type that holds them all.</summary>
    private int? Source(ScalarExpr e)
    {
        switch (e)
        {
            case ScalarExpr.Column c:
                int register = Number(c.name);
                return _known.FirstOrDefault(k => k.Key is ScalarExpr.Cast { expr: var from } && !from.Equals(c) && k.Value.Contains(register)).Key is { } made && Source(made) is { } source ? source : register;
            case ScalarExpr.Cast cast when Source(cast.expr) is { } from && FilterShapes.castKeepsValuesOf(LogicalType.NewArrow(TypeOf(from)), cast.targetType):
                return from;
            default:
                return null;
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Expressions over registers: their columns are named "0", "1", ...

    private static ScalarExpr Name(int register) => ScalarExpr.NewColumn(register.ToString(System.Globalization.CultureInfo.InvariantCulture));

    private static int Number(string name) => int.Parse(name, System.Globalization.CultureInfo.InvariantCulture);

    private ScalarExpr? InRegisters(ScalarExpr expression, Scope scope, string node)
    {
        bool known = true;
        ScalarExpr bound = Map(FilterShapes.canonical(expression), 0);
        return known ? bound : null;

        // (`within`: in how many bodies of functions of a list's items. The items of those stay as they are named there: Items. One of a list around is a column of this scope.)
        ScalarExpr Map(ScalarExpr e, int within)
        {
            switch (e)
            {
                case ScalarExpr.Alias a:
                    return Map(a.expr, within);
                case ScalarExpr.Function { func.IsFillNull: true } f:
                    return Map(ScalarExpr.NewCoalesce(f.args), within);
                // The fields of a struct are named by their aliases (a column's: its name), which stay.
                case ScalarExpr.Function { func: { IsAsStruct: true } or { IsListZip: true } } f:
                    return ScalarExpr.NewFunction(f.func, ListModule.OfSeq(f.args.Select(field => field switch
                    {
                        ScalarExpr.Alias named => ScalarExpr.NewAlias(Map(named.expr, within), named.alias),
                        ScalarExpr.Column column => ScalarExpr.NewAlias(Map(field, within), column.name),
                        _ => Map(field, within),
                    })), f.returnType);
                case ScalarExpr.Column c:
                    int item = ScalarExprOps.ElementOf(c.name);
                    if (item >= 0 && item < within) return e;
                    int register = scope.Find(item > 0 ? ScalarExprOps.elementName(item - within) : c.name);
                    if (register != None) return Name(register);
                    known = false;
                    // A column that could not be bound is noted where it was; one of a type no block holds, here.
                    if (scope.WhyNot(c.name) is { } why) Note($"{node}: {why}");
                    return e;
                case ScalarExpr.Function { args: [var lists, var body] } f when IsOfItems(f.func):
                    return ScalarExpr.NewFunction(f.func, ListModule.OfArray([Map(lists, within), Map(body, within + 1)]), f.returnType);
                // A comparison with a value known now is one with a literal.
                case ScalarExpr.Binary b when IsComparison(b.op):
                    return ScalarExpr.NewBinary(b.op, Folded(Map(b.left, within)), Folded(Map(b.right, within)));
                default:
                    return ScalarExprOps.mapChildren(FuncConvert.FromFunc<ScalarExpr, ScalarExpr>(part => Map(part, within)), e);
            }
        }

        static ScalarExpr Folded(ScalarExpr e) => e is ScalarExpr.Literal ? e : Constant.Of(e)?.AsLiteral() ?? e;
    }

    private int Bind(ScalarExpr e, string node)
    {
        Depth.check();
        if (e is ScalarExpr.Column c) return Number(c.name);
        foreach (int known in _known.GetValueOrDefault(e) ?? [])
        {
            if (_registers[known].Under is not { } under || under.Covers(_guard)) return known;
        }
        int before = unsupported.Count;
        int register = e switch
        {
            ScalarExpr.Literal l => Literal(l.value, e),
            // Refused whole: what is inside is over its rows, not these.
            ScalarExpr.Window => None,
            _ when Constant.Of(e) is { } constant => ConstantOf(constant, e),
            ScalarExpr.Conditional x => Conditional(x, node),
            ScalarExpr.Coalesce x when Lower(e) is not { } => Coalesce(x, node),
            _ => Called(e, node) ?? Nested(e, node) ?? Checked(e, node) ?? Function(e, node) ?? Computed(e, node),
        };
        if (register != None)
        {
            if (_known.TryGetValue(e, out List<int>? others)) others.Add(register);
            else _known.Add(e, [register]);
        }
        else if (unsupported.Count == before) Refuse(e, node); // nothing inside it said why
        return register;
    }

    private int Computed(ScalarExpr e, string node)
    {
        if (Xor(e, node) is { } xor) e = xor;
        Lowered? lowered = LowerWithin(ref e, node);
        if (lowered is null) return SameValues(e);
        return Made(e, lowered.Type, lowered.Inputs, lowered.Step, OwnDigits(lowered.Type));
    }

    private PredicateProgram? Predicate(ScalarExpr e, string node)
    {
        int before = unsupported.Count;
        if (Xor(e, node) is { } xor) e = xor;
        // A conditional is bound as one: its branches fail on their own rows alone. So is a function of a list's items: its body reads no register.
        // And a test by a pattern no program has: the pattern is the step's, no operand to compute.
        // So is a field of a struct: its name is no operand either.
        bool whole = e is ScalarExpr.Conditional or ScalarExpr.Function { func: { IsStructFieldByName: true } or { IsStructFieldByIndex: true } } || e is ScalarExpr.Function f && IsOfItems(f.func)
            || e is ScalarExpr.Function { func.IsStrContains: true, args: [_, _, ScalarExpr.Literal { value: LiteralValue.Bool { Item: false } }] } or ScalarExpr.Binary { op.IsRegexMatch: true } && Lower(e) is null;
        if (!whole && LowerWithin(ref e, node) is { Predicate: { } predicate }) return predicate;
        // A conditional or coalesced boolean: a column of its own.
        int register = unsupported.Count == before ? Bind(e, node) : None;
        if (register == None) return null;
        ScalarExpr outcome = TypeOf(register) is NullType ? ScalarExpr.NewLiteral(LiteralValue.NewNull(LogicalTypes.Boolean)) : Name(register);
        if (Lower(outcome) is { Predicate: { } column }) return column;
        Refuse(e, node);
        return null;
    }

    /// <summary>What an expression lowers to: a predicate, or a number.</summary>
    private sealed record Lowered(PredicateProgram? Predicate, ValueProgram? Value, int[] Inputs, IArrowType Type)
    {
        public Step Step(int target) => Predicate is not null ? new PredicateStep(target, Predicate) : new ValueStepOf(target, Value!, Inputs);
    }

    /// <summary>The whole of <paramref name="e"/> as one program over registers, or null.</summary>
    private Lowered? Lower(ScalarExpr e)
    {
        if (DepthOf(e) > 2 * MostNested) return null;
        // (A test reads decimals in the width they are held in: a comparison of two widths is one of the wider.)
        return LogicalTypeOf(e).Equals(LogicalTypes.Boolean) && OverHeld(e) is { } held && LowerAs(held) is { } narrow ? narrow : LowerAs(e);
    }

    private Lowered? LowerAs(ScalarExpr e)
    {
        LogicalSchema read = Schema(e);
        var schema = new Schema([.. read.Fields.Select(static f => new Field(f.Name, ((LogicalType.Arrow)f.DataType).arrowType, true))], null);
        // Only a boolean is a predicate: to the lowering of one, nulls of any type are the null outcome.
        if (LogicalTypeOf(e).Equals(LogicalTypes.Boolean))
        {
            if (FilterLowering.tryPredicate(schema, e) is not { } predicate || !Whole(predicate.Columns)) return null;
            int[] inputs = Inputs(predicate.Columns);
            return new(new PredicateProgram(predicate, inputs, _predicates++), null, inputs, BooleanType.Default);
        }
        var (value, columns) = FilterLowering.tryValue(schema, e);
        return value is null || !Whole(columns) ? null : new(null, value, Inputs(columns), value.Type);

        static int[] Inputs(IEnumerable<FilterColumn> columns) => [.. columns.Select(static c => Number(c.Path[0]))];

        // A program reads registers whole. The lowering knows a field of a struct column as a column of its own (a file's
        // leaf): here that is a register a step makes of the struct first (Nested), so such a program is none.
        static bool Whole(IEnumerable<FilterColumn> columns) => columns.All(static c => c.Path.Length == 1);
    }

    /// <summary>The registers an expression reads, as columns.</summary>
    private LogicalSchema Schema(ScalarExpr e)
    {
        HashSet<int> read = [];
        Collect(e);
        return LogicalSchema.OfFields(read.Order().Select(r => Tuple.Create(((ScalarExpr.Column)Name(r)).name, LogicalType.NewArrow(_registers[r].Type))));

        void Collect(ScalarExpr part)
        {
            if (part is ScalarExpr.Column c) read.Add(Number(c.name));
            else if (part is ScalarExpr.Function { args: [var lists, _] } f && IsOfItems(f.func)) Collect(lists);
            else foreach (ScalarExpr child in ScalarExprOps.children(part)) Collect(child);
        }
    }

    /// <summary>
    /// <paramref name="e"/> lowered, parts of it computed into registers first where that is needed (<paramref name="e"/>
    /// then reads those): the parts that do not lower by themselves; then every part but literals; then the operand
    /// that is a literal (a program wants a column on one side; patterns and lists stay literals); then every literal.
    /// </summary>
    private Lowered? LowerWithin(ref ScalarExpr e, string node)
    {
        int before = unsupported.Count;
        if (DepthOf(e) > MostNested) e = Shallow(e, node);
        if (unsupported.Count > before) return null;
        if (Lower(e) is { } whole) return whole;
        if (SameScale(e, node) is { } aligned && Lower(aligned) is { } compared)
        {
            e = aligned;
            return compared;
        }
        if (unsupported.Count > before) return null;
        for (int apart = 0; apart < 4; apart++)
        {
            int child = 0;
            e = ScalarExprOps.mapChildren(FuncConvert.FromFunc<ScalarExpr, ScalarExpr>(part =>
            {
                bool first = child++ == 0, literal = part is ScalarExpr.Literal;
                bool bind = part is not ScalarExpr.Column && apart switch
                {
                    0 => !literal && Lower(part) is null,
                    1 => !literal,
                    2 => first,
                    _ => true,
                };
                return bind && Bind(part, node) is var r and not None ? Name(r) : part;
            }), e);
            if (unsupported.Count > before) return null;
            if (Lower(e) is { } lowered) return lowered;
        }
        return null;
    }

    /// <summary>How deep the operations of one program lie in one another at most: it goes down them with the stack of whichever thread runs it, a block of values held at each.</summary>
    private const int MostNested = 100;

    private readonly Dictionary<ScalarExpr, int> _depths = new(ReferenceEqualityComparer.Instance);

    private int DepthOf(ScalarExpr e)
    {
        if (e is ScalarExpr.Column or ScalarExpr.Literal) return 1;
        if (_depths.TryGetValue(e, out int known)) return known;
        int depth = 0;
        foreach (ScalarExpr part in ScalarExprOps.children(e)) depth = Math.Max(depth, DepthOf(part));
        return _depths[e] = depth + 1;
    }

    /// <summary><paramref name="e"/> no deeper than one program may be, as far as its operators go: what lies deeper is computed into registers first, but for conditions joined by AND or OR, which are paired anew.</summary>
    private ScalarExpr Shallow(ScalarExpr e, string node)
    {
        if (e is ScalarExpr.Binary { op: var op } && (op.IsAnd || op.IsOr))
        {
            List<ScalarExpr> joined = [];
            Stack<ScalarExpr> left = new([e]);
            while (left.TryPop(out ScalarExpr? part))
            {
                if (part is ScalarExpr.Binary b && b.op.Equals(op))
                {
                    left.Push(b.right);
                    left.Push(b.left);
                }
                else joined.Add(part);
            }
            e = Paired(0, joined.Count);

            ScalarExpr Paired(int start, int count) => count == 1 ? joined[start] : ScalarExpr.NewBinary(op, Paired(start, count / 2), Paired(start + count / 2, count - count / 2));
        }
        return DepthOf(e) > MostNested ? Within(e, MostNested) : e;

        ScalarExpr Within(ScalarExpr whole, int room) => whole is not ScalarExpr.Binary ? whole : ScalarExprOps.mapChildren(FuncConvert.FromFunc<ScalarExpr, ScalarExpr>(part =>
            DepthOf(part) < room ? part
            : room > 1 && part is ScalarExpr.Binary ? Within(part, room - 1)
            : Bind(part, node) is var r and not None ? Name(r) : part), whole);
    }

    /// <summary><c>l XOR r</c> as <c>(l OR r) AND NOT (l AND r)</c> (null where either is), or null for another expression.</summary>
    private ScalarExpr? Xor(ScalarExpr e, string node)
    {
        if (e is not ScalarExpr.Binary { op.IsXor: true } b || TypeOf(b.left) is IntegerType) return null; // (the bits of integers are values)
        int left = Bind(b.left, node), right = Bind(b.right, node);
        if (left == None || right == None) return null;
        ScalarExpr l = Name(left), r = Name(right);
        return ScalarExpr.NewBinary(BinaryOp.And, ScalarExpr.NewBinary(BinaryOp.Or, l, r), ScalarExpr.NewUnary(UnaryOp.Not, ScalarExpr.NewBinary(BinaryOp.And, l, r)));
    }

    /// <summary>A cast that leaves the values as they are (a string to a string, a null to another type): its operand.</summary>
    private int SameValues(ScalarExpr e)
    {
        if (e is not ScalarExpr.Cast { expr: ScalarExpr.Column c } cast || Written(cast.targetType) is not { } target) return None;
        int operand = Number(c.name);
        IArrowType type = _registers[operand].Type;
        if (type is NullType && StorageTypes.Carried(target) is not null) return Literal(LiteralValue.NewNull(cast.targetType), e);
        if (type is Decimal128Type) return None; // a cast that looks at each value (Checked), or one to a type no block holds
        // (Lists of a fixed size are cast where they become others: Nested.)
        return Common(type, target) is { } both && Sizes(both) == Sizes(type) && Sizes(both) == Sizes(target) ? operand : None;
    }

    private int Conditional(ScalarExpr.Conditional e, string node)
    {
        PredicateProgram? test = Predicate(e.test, node);
        if (test is null)
        {
            // Refused: the branches are looked at for their own parts, without rows of theirs.
            Bind(e.ifTrue, node);
            Bind(e.ifFalse, node);
            return None;
        }
        if (Guarded(e, test, node) is { } guarded) return guarded;
        int ifTrue = InBranch(e.test, true, () => Bind(e.ifTrue, node)), ifFalse = InBranch(e.test, false, () => Bind(e.ifFalse, node));
        if (ifTrue == None || ifFalse == None) return None;
        // A null written as the first branch has the type of the other (SchemaInference), whatever its own.
        IArrowType? common = e.ifTrue is ScalarExpr.Literal { value: LiteralValue.Null } && TypeOf(ifFalse) is not NullType ? TypeOf(ifFalse) : Common(TypeOf(ifTrue), TypeOf(ifFalse));
        if (common is not { } type) return None;
        ifTrue = InBranch(e.test, true, () => Aligned(ifTrue, type, node));
        ifFalse = InBranch(e.test, false, () => Aligned(ifFalse, type, node));
        int target = Add(type, e, UnderBranches(test, ifTrue, ifFalse), Math.Max(_registers[ifTrue].Digits, _registers[ifFalse].Digits));
        Steps.Add(new ConditionalStep(target, test, ifTrue, ifFalse, _registers[target].Storage));
        return target;
    }

    /// <summary>
    /// A list, map or struct that a test makes null (<c>CASE WHEN c THEN null ELSE s END</c>, or the other way around): its
    /// validity alone is made. Null for another conditional.
    /// </summary>
    private int? Guarded(ScalarExpr.Conditional e, PredicateProgram test, string node)
    {
        bool whenTrue = IsNull(e.ifFalse);
        if (!whenTrue && !IsNull(e.ifTrue)) return null;
        ScalarExpr kept = whenTrue ? e.ifTrue : e.ifFalse;
        if (!LooksNested(kept)) return null;
        int value = InBranch(e.test, whenTrue, () => Bind(kept, node));
        if (value == None) return None;
        if (!StorageTypes.IsNested(_registers[value].Storage)) return null;
        int target = Add(TypeOf(value), e, UnderBranches(test, value));
        Steps.Add(new NestedGuardStep(target, test, value, whenTrue));
        return target;

        static bool IsNull(ScalarExpr branch) => branch is ScalarExpr.Literal { value: LiteralValue.Null } || branch is ScalarExpr.Cast { expr: var inner } && IsNull(inner);
    }

    private int Coalesce(ScalarExpr.Coalesce e, string node)
    {
        // A list, or one without items where there is none: the lists as they lie, their nulls aside.
        if (e.exprs is [var lists, ScalarExpr.Literal { value: LiteralValue.EmptyList }])
        {
            int from = Bind(lists, node);
            if (from == None) return None;
            if (ItemOf(TypeOf(from)) is not null)
            {
                return Made(e, OfAnySize(TypeOf(from)), [from], made => new ListOrEmptyStep(made, from));
            }
        }
        int[] values = [.. e.exprs.Select(x => Bind(x, node))];
        if (values.Length == 0 || values.Contains(None)) return None;
        if (BroughtTogether(values, node) is not { } type) return None;
        int target = Add(type, e, Under(values), values.Max(v => _registers[v].Digits));
        Steps.Add(new CoalesceStep(target, values, _registers[target].Storage));
        return target;
    }

    /// <summary>The type of a column whose values come from several registers, each of which is that register brought to it; null where they share none.</summary>
    public IArrowType? BroughtTogether(int[] values, string node)
    {
        IArrowType? type = TypeOf(values[0]);
        foreach (int v in values.AsSpan(1)) type = type is null ? null : Common(type, TypeOf(v));
        if (type is null) return null;
        for (int i = 0; i < values.Length; i++) values[i] = Aligned(values[i], type, node);
        return type;
    }

    /// <summary>The type of a column whose values come from columns of two types: the one they share (of decimals, one that has the places and the whole digits of both: see <see cref="Aligned"/>), or null when that takes a conversion.</summary>
    private static IArrowType? Common(IArrowType a, IArrowType b) =>
        a is NullType ? b
        : (a, b) is (Decimal128Type x, Decimal128Type y) ? (x.Scale == y.Scale || IsExact(x) && IsExact(y) ? Wider(x, y) : null)
        : Together(a, b);

    private static Decimal128Type Wider(Decimal128Type x, Decimal128Type y)
    {
        int scale = Math.Max(x.Scale, y.Scale);
        return new(Math.Min(DecimalMath.MaxDigits, Math.Max(x.Precision - x.Scale, y.Precision - y.Scale) + scale), scale);
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Literals

    private int Literal(LiteralValue value, ScalarExpr shown)
    {
        // A list without items: of whatever a list holds.
        if (value is LiteralValue.EmptyList { element: var element } && Written(element) is { } item && new ListType(ValueTypes.AsViews(item)) is var empty && StorageTypes.Carried(empty) is not null)
        {
            int made = Add(empty, shown, null);
            Steps.Add(new ListOrEmptyStep(made, None));
            return made;
        }
        // (A null of lists, maps or structs is a literal too: blocks hold such values, and a null one has none to store.)
        if (Written(value.DataType) is not { } type || StorageTypes.TryOf(type) is null && !(value is LiteralValue.Null && StorageTypes.Carried(type) is not null)) return None;
        byte[]? bytes = null;
        if (value is not LiteralValue.Null)
        {
            bytes = Stored(value, type);
            if (bytes is null) return None;
        }
        return Literal(type, bytes, shown);
    }

    private int Literal(IArrowType type, byte[]? bytes, ScalarExpr shown)
    {
        int target = Add(type, shown, null, LiteralDigits(type, bytes));
        Steps.Add(new LiteralStep(target, Literals.Count));
        Literals.Add(new(type, _registers[target].Storage, bytes));
        return target;
    }

    /// <summary>A literal as a column of its type stores it, or null when the type does not hold it exactly.</summary>
    private static byte[]? Stored(LiteralValue value, IArrowType type)
    {
        if (value is LiteralValue.Guid g) return g.Item.ToByteArray();
        if (LiteralConversion.ofArrowType(type) is not { } domain || LiteralConversion.tryConvert(domain.Value, value) is not { } stored) return null;
        return stored.Value switch
        {
            StoredLiteral.Bytes b => b.value,
            StoredLiteral.Integer { half: true } => null,
            StoredLiteral.Integer { value: var i } when type is BooleanType => [(byte)i, 0, 0, 0, 0, 0, 0, 0], // a word of bits
            StoredLiteral.Integer { value: var i } => ValueTypes.Visit<Writer, byte[]>(type, new(StoredScalar.Integer(i), type)),
            StoredLiteral.Floating f => ValueTypes.Visit<Writer, byte[]>(type, new(StoredScalar.Float(f.value), type)),
            _ => null,
        };
    }

    private readonly struct Writer(StoredScalar value, IArrowType type) : INumericVisitor<byte[]>
    {
        public byte[] Visit<T>(bool floating) where T : unmanaged, INumber<T>
        {
            T stored = ValueTypes.Exact<T>(value, floating, type);
            return [.. MemoryMarshal.AsBytes(new ReadOnlySpan<T>(in stored))];
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Messages

    private int Add(IArrowType type, ScalarExpr holds, Guard? under, int digits = 0)
    {
        return Add(type, new Meaning(holds, _registers, _registers.Count), under, digits);
    }

    private int Add(IArrowType type, Meaning meaning, Guard? under, int digits)
    {
        _registers.Add(new(type, meaning, under, OwnDigits(type) is > 0 and var most ? Math.Clamp(digits, 1, most) : 0));
        return _registers.Count - 1;
    }

    private ScalarExpr Shown(ScalarExpr e) => Over(e, _registers, _registers.Count);

    private void Refuse(ScalarExpr e, string node)
    {
        string types = string.Join(", ", (e is ScalarExpr.Function { args: [var lists, _] } f && IsOfItems(f.func) ? (IEnumerable<ScalarExpr>)[lists] : ScalarExprOps.children(e)).Select(child => child switch
        {
            ScalarExpr.Column c => LogicalType.NewArrow(TypeOf(Number(c.name))).Display,
            ScalarExpr.Literal l => l.value.DataType.Display,
            _ => null,
        }).OfType<string>());
        Note($"{node}: {ExactExpressions.Text(Shown(e))}{(types.Length > 0 ? $" (over {types})" : "")}");
    }

    private void Note(string part) => PlanBinder.Note(unsupported, part.Replace("\0", ""));
}
