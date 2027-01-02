using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Kernels;
using static Kaminari.Sazanami.Filters.ValueTests;

namespace Kaminari.Sazanami.Filters;

/// <summary>
/// A physical row predicate over Arrow columns (<see cref="FilterNode"/>s over <see cref="FilterColumn"/>s), checked
/// and compiled once by <see cref="Create"/>, then evaluated batch by batch into a row mask of the rows where it is
/// true. Immutable and safe to evaluate from several threads at once.
/// </summary>
/// <remarks>
/// Every node yields two masks, the rows where it is true and the rows where it is false (a row in neither is null),
/// so <c>NOT</c> and <c>COALESCE</c> keep three-valued logic exact. Columns may come as dictionaries of the declared
/// type: a leaf is then tested once per dictionary entry and looked up per row.
/// </remarks>
internal sealed unsafe class FilterProgram
{
    private readonly Step _root;

    private FilterProgram(FilterColumn[] columns, Step root)
    {
        Columns = columns;
        _root = root;
    }

    /// <summary>The columns the program reads, in the order <see cref="Evaluate"/> takes them.</summary>
    public IReadOnlyList<FilterColumn> Columns { get; }

    /// <summary>
    /// Whether column <paramref name="column"/> (strings, binaries, decimals, whole numbers or dates) may come as a dictionary whose values are in
    /// another layout of the same kind (plain offsets for views): only tests of its own values read it (each tested
    /// once per entry), no expression and no predicate over several columns. Of whole numbers and dates only where a list
    /// of them is looked up: a comparison with one costs a row less than its entry does.
    /// </summary>
    public bool TakesDictionaries(int column)
    {
        if ((uint)column >= (uint)Columns.Count) return false;
        IArrowType type = ValueType(Columns[column].Type);
        bool isWhole = type is Int32Type or Int64Type or Date32Type;
        if (!isWhole && type is not (Decimal64Type or Decimal128Type) && !IsBytes(type)) return false;
        return Plain(_root) && (!isWhole || LooksUp(_root));

        bool LooksUp(Step step) => step switch
        {
            Leaf leaf => leaf.Column == column && leaf.Test.LooksUp,
            All all => all.Operands.Any(LooksUp),
            OfColumn tests => LooksUp(tests.All),
            Any any => any.Operands.Any(LooksUp),
            First first => first.Operands.Any(LooksUp),
            Negate negate => LooksUp(negate.Operand),
            _ => false,
        };

        bool Plain(Step step) => step switch
        {
            Leaf leaf => leaf.Column != column || leaf.Test is not ExpressionTest,
            Computed computed => !Reads(computed.Predicate),
            All all => all.Operands.All(Plain),
            OfColumn tests => Plain(tests.All),
            Any any => any.Operands.All(Plain),
            First first => first.Operands.All(Plain),
            Negate negate => Plain(negate.Operand),
            _ => true,
        };

        bool Reads(ValuePredicate predicate)
        {
            SortedSet<int> read = [];
            predicate.CollectColumns(read);
            return read.Contains(column);
        }
    }

    /// <summary>
    /// What testing a row costs, estimated from the tests alone, in units of copying one 8-byte value: to weigh a
    /// predicate against moving columns around it. Rough: tests differ by a factor of 50, and that is what it tells.
    /// </summary>
    public double Cost
    {
        get
        {
            return Of(_root);

            static double Of(Step step) => step switch
            {
                Leaf leaf => leaf.Test.Cost,
                Computed computed => computed.Predicate.Cost,
                All all => all.Operands.Sum(Of),
                OfColumn tests => Of(tests.All),
                Any any => any.Operands.Sum(Of),
                First first => first.Operands.Sum(Of),
                Negate negate => Of(negate.Operand),
                _ => 0,
            };
        }
    }

    /// <summary>Checks a predicate against its columns and compiles it.</summary>
    /// <exception cref="ArgumentException">
    /// A leaf names no column, tests a column of a type it does not apply to, or compares with a value of another kind or one the
    /// column cannot hold exactly.
    /// </exception>
    public static FilterProgram Create(IReadOnlyList<FilterColumn> columns, FilterNode root)
    {
        ArgumentNullException.ThrowIfNull(columns);
        ArgumentNullException.ThrowIfNull(root);
        FilterColumn[] all = [.. columns];
        return new(all, Compile(root, all));
    }

    /// <summary>
    /// Evaluates the program on a batch of <paramref name="length"/> rows (one array per column, each of that
    /// length) and sets bit <c>i</c> of <paramref name="selected"/> where the predicate is true on row <c>i</c>; bits
    /// past the last row are cleared. Returns the number of rows selected.
    /// </summary>
    /// <exception cref="ArgumentException">The arrays do not match the columns.</exception>
    public int Evaluate(ReadOnlySpan<IArrowArray> columns, int length, Span<ulong> selected)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        if (columns.Length != Columns.Count) throw new ArgumentException($"The program reads {Columns.Count} columns; {columns.Length} were given.", nameof(columns));
        for (int c = 0; c < columns.Length; c++)
        {
            if (columns[c].Length != length) throw new ArgumentException($"Column '{Columns[c]}' holds {columns[c].Length} rows, not {length}.", nameof(columns));
            if (!Matches(Columns[c].Type, columns[c].Data.DataType))
                throw new ArgumentException($"Column '{Columns[c]}' is {Columns[c].Type.Name}; a {columns[c].Data.DataType.Name} array was given.", nameof(columns));
        }
        int words = Masks.Words(length);
        if (selected.Length < words) throw new ArgumentException($"The mask holds fewer than {length} bits.", nameof(selected));
        using var arrow = new ArrowBlocks();
        using var scratch = new BlockScratch();
        if (length <= RowsAtOnce)
        {
            Outcomes(arrow.OpenAll(columns, length, scratch), length, scratch, selected[..words], scratch.RentMask(length));
            return Masks.Count(selected[..words]);
        }
        arrow.Open(columns);
        using State state = new();
        Span<ColumnBlock> blocks = stackalloc ColumnBlock[columns.Length];
        for (int start = 0; start < length; start += RowsAtOnce)
        {
            int some = Math.Min(RowsAtOnce, length - start);
            scratch.Reset();
            for (int c = 0; c < blocks.Length; c++) blocks[c] = arrow.Block(c, start, some, scratch);
            Outcomes(blocks, some, scratch, selected.Slice(start >> 6, Masks.Words(some)), scratch.RentMask(some), state);
        }
        return Masks.Count(selected[..words]);
    }

    /// <summary>
    /// The rows of a batch tested at a time (whole mask words): a batch's values are more than a core's caches hold, and each test of a column would read them from memory anew.
    /// </summary>
    private const int RowsAtOnce = 8192;

    /// <summary>
    /// Evaluates the program on <paramref name="length"/> rows given as blocks (one per column, whose storage must be the
    /// column's): the rows where the predicate is true into <paramref name="t"/>, those where it is false into
    /// <paramref name="f"/> (both exactly the words of the rows; a row in neither is null). With a
    /// <paramref name="state"/>, a dictionary shared by many blocks is tested once for all of them.
    /// </summary>
    public void Outcomes(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, Span<ulong> t, Span<ulong> f, State? state = null) =>
        Eval(_root, new ValueContext(columns, length, scratch), state, t, f);

    /// <summary>
    /// What an evaluation block by block keeps from one block to the next: the outcomes of the leaves on the dictionaries
    /// they last read. For one program and one thread at a time; dispose it.
    /// </summary>
    internal sealed class State : IDisposable
    {
        private readonly Dictionary<object, Entries> _leaves = [];

        /// <summary>The outcomes on a dictionary's entries as masks and as bytes (1 true, 2 false, 0 null).</summary>
        internal sealed class Entries : IDisposable
        {
            /// <summary>The dictionary they are of (<see cref="ColumnBlock.EntriesId"/>); 0: none.</summary>
            public long Id;

            /// <summary>Whether <see cref="Bytes"/> are there too.</summary>
            public bool HasBytes;

            public readonly NativeArray<ulong> True = new(), False = new();
            public readonly NativeArray<byte> Bytes = new();

            public void Dispose()
            {
                True.Dispose();
                False.Dispose();
                Bytes.Dispose();
            }
        }

        internal Entries Of(object leaf)
        {
            if (!_leaves.TryGetValue(leaf, out Entries? entries)) _leaves.Add(leaf, entries = new Entries());
            return entries;
        }

        public void Dispose()
        {
            foreach (Entries entries in _leaves.Values) entries.Dispose();
            _leaves.Clear();
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Compilation

    private abstract class Step;

    private sealed class Leaf(int column, LeafTest test) : Step
    {
        public int Column { get; } = column;
        public LeafTest Test { get; } = test;
    }

    private sealed class Computed(ValuePredicate predicate) : Step
    {
        public ValuePredicate Predicate { get; } = predicate;
    }

    private sealed class Const(bool? value) : Step
    {
        public bool? Value { get; } = value;
    }

    private sealed class All(Step[] operands) : Step
    {
        public Step[] Operands { get; } = operands;
    }

    /// <summary>Several tests of one column that must all hold: over a dictionary they are put together on its entries, and each row looked up once.</summary>
    private sealed class OfColumn(Leaf[] tests) : Step
    {
        public Leaf[] Tests { get; } = tests;

        public All All { get; } = new(tests);
    }

    private sealed class Any(Step[] operands) : Step
    {
        public Step[] Operands { get; } = operands;
    }

    private sealed class Negate(Step operand) : Step
    {
        public Step Operand { get; } = operand;
    }

    private sealed class First(Step[] operands) : Step
    {
        public Step[] Operands { get; } = operands;
    }

    private static Step Compile(FilterNode node, FilterColumn[] columns)
    {
        return node switch
        {
            FilterNode.Constant c => new Const(c.Value),
            FilterNode.And a => Together([.. Operands(a.Operands).Select(o => Compile(o, columns))]),
            FilterNode.Or o => new Any([.. Operands(o.Operands).Select(x => Compile(x, columns))]),
            FilterNode.Not n => new Negate(Compile(n.Operand ?? throw new ArgumentException("NOT needs an operand."), columns)),
            FilterNode.Coalesce c => new First([.. Operands(c.Operands).Select(o => Compile(o, columns))]),
            FilterNode.IsNull n => new Leaf(Column(n.Column), NullTest.Instance),
            FilterNode.IsNan n => new Leaf(Column(n.Column), IsNan(columns[n.Column])),
            FilterNode.BooleanColumn b => new Leaf(Column(b.Column), Boolean(columns[b.Column], v => v)),
            FilterNode.Compare c => new Leaf(Column(c.Column), Compare(columns[c.Column], c.Op, c.Value)),
            FilterNode.InList i => new Leaf(Column(i.Column), InList(columns[i.Column], i.Values ?? throw new ArgumentException("IN needs a list."))),
            FilterNode.StartsWith s => new Leaf(Column(s.Column), StartsWith(columns[s.Column], s.Prefix ?? throw new ArgumentException("A prefix is needed."))),
            FilterNode.EndsWith s => new Leaf(Column(s.Column), EndsWith(columns[s.Column], s.Suffix ?? throw new ArgumentException("A suffix is needed."))),
            FilterNode.Contains c => new Leaf(Column(c.Column), Contains(columns[c.Column], c.Pattern ?? throw new ArgumentException("A pattern is needed."))),
            FilterNode.Pieces p => new Leaf(Column(p.Column), Pieces(columns[p.Column], p)),
            FilterNode.CompareValues c => Values(ValuePredicate.Compare(c, [.. columns.Select(x => x.Type)])),
            FilterNode.ValueInList v => Values(ValuePredicate.InList(v, [.. columns.Select(x => x.Type)])),
            FilterNode.ValueIsNull n => Values(ValuePredicate.IsNull(n, [.. columns.Select(x => x.Type)])),
            _ => throw new ArgumentException($"Unknown filter node {node}."),
        };

        // The tests of one column side by side, where the first of them is.
        static Step Together(Step[] operands)
        {
            Step[] steps = [.. operands.GroupBy(static object (o) => o is Leaf { Test.NullIsTrue: false } leaf ? leaf.Column : o)
                .Select(static g => g.Count() == 1 ? g.First() : new OfColumn([.. g.Cast<Leaf>()]))];
            return steps is [OfColumn alone] ? alone : new All(steps);
        }

        // A predicate of one column is a leaf of it (a dictionary's entries tested once each); one of several is
        // evaluated on the batch (dictionaries looked up per row). Null-safe ones decide null rows themselves.
        static Step Values(ValuePredicate predicate)
        {
            SortedSet<int> read = [];
            predicate.CollectColumns(read);
            return read.Count == 1 && !predicate.NullsEqual ? new Leaf(read.Min, new ExpressionTest(predicate)) : new Computed(predicate);
        }

        int Column(int index) => (uint)index < (uint)columns.Length
            ? index
            : throw new ArgumentException($"Column {index} is not one of the program's {columns.Length} columns.");

        static FilterNode[] Operands(FilterNode[]? operands) => operands is { Length: > 0 }
            ? operands
            : throw new ArgumentException("AND, OR and COALESCE need operands.");
    }

    private static IArrowType ValueType(IArrowType type) => ValueTypes.ValueType(type);

    private static bool IsBytes(IArrowType type) => ValueTypes.IsBytes(type);

    private static bool IsFloating(IArrowType type) => ValueTypes.IsFloating(type);

    private static LeafTest IsNan(FilterColumn column) => IsFloating(ValueType(column.Type))
        ? Numeric(column, new NaNFactory())
        : throw Unfit(column, "IS NAN");

    private static LeafTest Compare(FilterColumn column, CompareOp op, StoredScalar value)
    {
        IArrowType type = ValueType(column.Type);
        if (type is BooleanType)
        {
            int b = BooleanValue(column, value);
            return Boolean(column, v => BytesTests.Holds(op, (v ? 1 : 0).CompareTo(b)));
        }
        if (IsBytes(type))
        {
            byte[] bytes = Bytes(column, value);
            return op switch
            {
                CompareOp.Eq => new BytesTest<BytesTests.Equal>(new(bytes)),
                _ => new BytesTest<BytesTests.Order>(new(op, bytes)),
            };
        }
        return Numeric(column, new CompareFactory(column, op, value));
    }

    private static LeafTest InList(FilterColumn column, StoredScalar[] values)
    {
        IArrowType type = ValueType(column.Type);
        if (type is BooleanType)
        {
            int[] bools = [.. values.Select(v => BooleanValue(column, v))];
            return Boolean(column, v => bools.Contains(v ? 1 : 0));
        }
        if (IsBytes(type))
        {
            byte[][] sorted = [.. values.Select(v => Bytes(column, v)).Distinct(ByteArrays.Instance)];
            System.Array.Sort(sorted, static (a, b) => a.AsSpan().SequenceCompareTo(b));
            return new BytesTest<BytesTests.Member>(new(sorted));
        }
        return Numeric(column, new InListFactory(column, values));
    }

    private static BytesTest<BytesTests.Prefix> StartsWith(FilterColumn column, byte[] prefix) => IsBytes(ValueType(column.Type))
        ? new BytesTest<BytesTests.Prefix>(new(prefix))
        : throw Unfit(column, "STARTS WITH");

    private static BytesTest<BytesTests.Suffix> EndsWith(FilterColumn column, byte[] suffix) => IsBytes(ValueType(column.Type))
        ? new BytesTest<BytesTests.Suffix>(new(suffix))
        : throw Unfit(column, "ENDS WITH");

    private static BytesTest<BytesTests.Substring> Contains(FilterColumn column, byte[] pattern) => IsBytes(ValueType(column.Type))
        ? new BytesTest<BytesTests.Substring>(new(pattern))
        : throw Unfit(column, "CONTAINS");

    private static BytesTest<BytesTests.Pieces> Pieces(FilterColumn column, FilterNode.Pieces node)
    {
        if (!IsBytes(ValueType(column.Type))) throw Unfit(column, "a pattern");
        if (node.Parts is not { Length: > 0 } parts) throw new ArgumentException("A pattern needs pieces.");
        if (node.InLine && (node.AtStart || node.AtEnd || parts.Any(static p => p.Contains((byte)'\n')))) throw new ArgumentException("A pattern within a line has neither ends nor line feeds.");
        return new(new(parts, node.AtStart, node.AtEnd, node.InLine));
    }

    private static BooleanTest Boolean(FilterColumn column, Func<bool, bool> outcome) => ValueType(column.Type) is BooleanType
        ? new BooleanTest(outcome(false), outcome(true))
        : throw Unfit(column, "a boolean test");

    private static int BooleanValue(FilterColumn column, StoredScalar value) =>
        value.Kind == StoredScalarKind.Integer && (value.IntegerValue == 0 || value.IntegerValue == 1)
            ? (int)value.IntegerValue
            : throw new ArgumentException($"Boolean column '{column}' compares with 0 or 1, not {value}.");

    private static byte[] Bytes(FilterColumn column, StoredScalar value) => value.Kind == StoredScalarKind.Bytes
        ? value.BytesValue!
        : throw new ArgumentException($"Column '{column}' holds bytes; {value} is no bytes value.");

    private static ArgumentException Unfit(FilterColumn column, string what) =>
        new($"Column '{column}' ({column.Type.Name}) does not take {what}.");

    private static LeafTest Numeric<TFactory>(FilterColumn column, TFactory factory) where TFactory : INumericVisitor<LeafTest> =>
        ValueTypes.IsNumeric(column.Type) ? ValueTypes.Visit<TFactory, LeafTest>(column.Type, factory) : throw Unfit(column, "a numeric test");

    /// <summary>A value as the column's element type, exactly (else an error).</summary>
    private static T Scalar<T>(FilterColumn column, StoredScalar value, bool floating) where T : unmanaged, INumber<T> =>
        ValueTypes.Exact<T>(value, floating, column.Type, column);

    private readonly struct NaNFactory : INumericVisitor<LeafTest>
    {
        public LeafTest Visit<T>(bool floating) where T : unmanaged, INumber<T> => new NumericTest<T, IsNaN<T>>(T.Zero);
    }

    private readonly struct CompareFactory(FilterColumn column, CompareOp op, StoredScalar value) : INumericVisitor<LeafTest>
    {
        public LeafTest Visit<T>(bool floating) where T : unmanaged, INumber<T> => NumericTests.Compare(op, Scalar<T>(column, value, floating), floating);
    }

    private readonly struct InListFactory(FilterColumn column, StoredScalar[] values) : INumericVisitor<LeafTest>
    {
        public LeafTest Visit<T>(bool floating) where T : unmanaged, INumber<T>
        {
            T[] typed = new T[values.Length];
            for (int i = 0; i < typed.Length; i++) typed[i] = Scalar<T>(column, values[i], floating);
            return new NumericInListTest<T>(typed);
        }
    }

    private sealed class ByteArrays : IEqualityComparer<byte[]>
    {
        public static ByteArrays Instance { get; } = new();
        public bool Equals(byte[]? x, byte[]? y) => x.AsSpan().SequenceEqual(y);

        public int GetHashCode(byte[] obj)
        {
            var hash = new HashCode();
            hash.AddBytes(obj);
            return hash.ToHashCode();
        }
    }

    /// <summary>Whether an array of <paramref name="actual"/> type serves a column declared <paramref name="declared"/> (dictionaries by their values).</summary>
    private static bool Matches(IArrowType declared, IArrowType actual) =>
        (ValueTypes.Same(declared, actual) || actual is DictionaryType { ValueType: var values } && SameBytes(ValueType(declared), values))
        && (actual is not DictionaryType dictionary || dictionary.IndexType is IntegerType);

    /// <summary>Strings (or binaries) in two layouts: a dictionary's values as plain offsets for a column of views.</summary>
    private static bool SameBytes(IArrowType declared, IArrowType values) => (declared, values) switch
    {
        (StringType or StringViewType, StringType or StringViewType) => true,
        (BinaryType or BinaryViewType, BinaryType or BinaryViewType) => true,
        _ => false,
    };

    // ---------------------------------------------------------------------------------------------------------------
    // Evaluation

    /// <summary>Writes the rows where <paramref name="step"/> is true into <paramref name="t"/>, those where it is false into <paramref name="f"/>.</summary>
    private static void Eval(Step step, in ValueContext context, State? state, Span<ulong> t, Span<ulong> f)
    {
        int length = context.Length;
        BlockScratch scratch = context.Scratch;
        switch (step)
        {
            case Const c:
                Masks.Fill(t, length, c.Value == true);
                Masks.Fill(f, length, c.Value == false);
                return;

            case Leaf leaf:
                EvalLeaf([leaf], context.Column(leaf.Column), scratch, state, t, f);
                return;

            case OfColumn tests:
                if (context.Column(tests.Tests[0].Column) is { Encoding: BlockEncoding.Dictionary, Storage: not StorageType.Null } block) EvalLeaf(tests.Tests, block, scratch, state, t, f);
                else Eval(tests.All, context, state, t, f);
                return;

            case Computed computed:
                computed.Predicate.Evaluate(context, t, f);
                return;

            case Negate n:
                Eval(n.Operand, context, state, f, t);
                return;

            case All a:
            {
                Eval(a.Operands[0], context, state, t, f);
                if (a.Operands.Length == 1) return;
                Span<ulong> t2 = scratch.RentMask(length), f2 = scratch.RentMask(length);
                for (int i = 1; i < a.Operands.Length; i++)
                {
                    if (Masks.IsFull(f, length)) return; // false on every row: the rest cannot change that
                    Eval(a.Operands[i], context, state, t2, f2);
                    Masks.And(t, t2);
                    Masks.Or(f, f2);
                }
                return;
            }

            case Any a:
            {
                Eval(a.Operands[0], context, state, t, f);
                if (a.Operands.Length == 1) return;
                Span<ulong> t2 = scratch.RentMask(length), f2 = scratch.RentMask(length);
                for (int i = 1; i < a.Operands.Length; i++)
                {
                    if (Masks.IsFull(t, length)) return; // true on every row
                    Eval(a.Operands[i], context, state, t2, f2);
                    Masks.Or(t, t2);
                    Masks.And(f, f2);
                }
                return;
            }

            case First c:
            {
                Eval(c.Operands[0], context, state, t, f);
                if (c.Operands.Length == 1) return;
                Span<ulong> t2 = scratch.RentMask(length), f2 = scratch.RentMask(length), unknown = scratch.RentMask(length);
                for (int i = 1; i < c.Operands.Length; i++)
                {
                    // The rows still null: neither true nor false.
                    t.CopyTo(unknown);
                    Masks.Or(unknown, f);
                    Masks.Not(unknown, length);
                    if (Masks.IsZero(unknown)) return;
                    Eval(c.Operands[i], context, state, t2, f2);
                    Masks.And(t2, unknown);
                    Masks.And(f2, unknown);
                    Masks.Or(t, t2);
                    Masks.Or(f, f2);
                }
                return;
            }

            default:
                throw new InvalidOperationException($"Unknown step {step}.");
        }
    }

    /// <summary>A leaf on a column: on its values; once on a constant's; or once per dictionary entry and then per row by index. Several (that all must hold): of a dictionary alone.</summary>
    private static void EvalLeaf(ReadOnlySpan<Leaf> leaves, in ColumnBlock block, BlockScratch scratch, State? state, Span<ulong> t, Span<ulong> f)
    {
        Leaf leaf = leaves[0];
        LeafTest test = leaf.Test;
        int length = block.Length;
        if (block.Encoding == BlockEncoding.Flat || block.Storage == StorageType.Null)
        {
            EvalValues(test, block, scratch, t, f);
            return;
        }
        if (block.Encoding == BlockEncoding.Constant)
        {
            ColumnBlock one = block;
            (one.Encoding, one.Length) = (BlockEncoding.Flat, 1);
            Span<ulong> isTrue = scratch.RentMask(1), isFalse = scratch.RentMask(1);
            EvalValues(test, one, scratch, isTrue, isFalse);
            Masks.Fill(t, length, isTrue[0] != 0);
            Masks.Fill(f, length, isFalse[0] != 0);
            return;
        }
        ref readonly ColumnBlock dictionary = ref *block.Entries;
        int entries = dictionary.Length;
        var indices = new ReadOnlySpan<int>(block.Values, length);
        int words = Masks.Words(entries);
        State.Entries? kept = state?.Of(leaf);
        bool known = kept is not null && kept.Id == block.EntriesId;
        if (kept is not null && !known)
        {
            kept.Id = 0; // until the outcomes are there
            kept.HasBytes = false;
            kept.True.Reserve(words);
            kept.False.Reserve(words);
        }
        Span<ulong> dt = kept is null ? scratch.RentMask(entries) : kept.True.AsSpan(0, words);
        Span<ulong> df = kept is null ? scratch.RentMask(entries) : kept.False.AsSpan(0, words);
        if (!known)
        {
            EvalValues(test, dictionary, scratch, dt, df);
            if (leaves.Length > 1)
            {
                Span<ulong> t2 = scratch.RentMask(entries), f2 = scratch.RentMask(entries);
                foreach (Leaf more in leaves[1..])
                {
                    EvalValues(more.Test, dictionary, scratch, t2, f2);
                    Masks.And(dt, t2);
                    Masks.Or(df, f2);
                }
            }
            if (kept is not null) kept.Id = block.EntriesId;
        }
        // Rows: by their entry's outcomes; a null row as the test is on nulls.
        if (SmallDictionary(indices, dt, df, entries, block.ValidWords, test.NullIsTrue, t, f)) return;
        if (block.Valid == null)
        {
            if (FewEntries(indices, dt, df, entries, t, f)) return;
            Masks.Fill(f, length, true);
        }
        else block.ValidWords.CopyTo(f);
        if (kept is { HasBytes: false }) kept.Bytes.Reserve(entries);
        Span<byte> outcomes = kept is null ? scratch.Rent<byte>(entries) : kept.Bytes.AsSpan(0, entries);
        if (kept is not { HasBytes: true })
        {
            for (int e = 0; e < entries; e++) outcomes[e] = (byte)((dt[e >> 6] >> (e & 63) & 1) | (df[e >> 6] >> (e & 63) & 1) << 1);
            if (kept is not null) kept.HasBytes = true;
        }
        Lookup(indices, outcomes, test.NullIsTrue, scratch, t, f);

        // Rows without nulls over entries that are all true or false, a few of them true (or false): the rows of those
        // entries found by comparing indices, the others the other outcome. False when the shape is not that one (or an
        // index is past the entries: the lookup reports it).
        static bool FewEntries(ReadOnlySpan<int> indices, ReadOnlySpan<ulong> dt, ReadOnlySpan<ulong> df, int entries, Span<ulong> t, Span<ulong> f)
        {
            const int Few = 3; // the entries compared (e0, e1, e2 below)
            int words = Masks.Words(entries), trues = 0, falses = 0;
            for (int w = 0; w < words; w++)
            {
                ulong all = Masks.LastWord(w == words - 1 ? entries - (w << 6) : 64);
                if ((dt[w] | df[w]) != all) return false; // a null entry
                trues += BitOperations.PopCount(dt[w]);
                falses += BitOperations.PopCount(df[w]);
            }
            bool onTrue = trues <= falses;
            if (Math.Min(trues, falses) > Few || indices.Length < 64 || VectorKernels.MaxUnsigned(indices) >= (uint)entries) return false;
            // The entries of the rarer outcome (-1: none), in locals: no stack buffer beside the hot loop.
            int e0 = -1, e1 = -1, e2 = -1, count = 0;
            ReadOnlySpan<ulong> side = onTrue ? dt : df;
            for (int e = 0; e < entries; e++)
            {
                if ((side[e >> 6] >> (e & 63) & 1) == 0) continue;
                if (count == 0) e0 = e;
                else if (count == 1) e1 = e;
                else e2 = e;
                count++;
            }
            int length = indices.Length, full = length >> 6;
            for (int w = 0; w < full; w++)
            {
                ReadOnlySpan<int> block = indices.Slice(w << 6, 64);
                ulong hit = count == 0 ? 0 : Masks.Equal(block, e0);
                if (count > 1) hit |= Masks.Equal(block, e1);
                if (count > 2) hit |= Masks.Equal(block, e2);
                t[w] = onTrue ? hit : ~hit;
                f[w] = onTrue ? ~hit : hit;
            }
            for (int i = full << 6; i < length; i++)
            {
                int index = indices[i];
                bool listed = count > 0 && index == e0 || count > 1 && index == e1 || count > 2 && index == e2;
                ulong bit = 1UL << (i & 63);
                if (listed == onTrue) { t[i >> 6] |= bit; f[i >> 6] &= ~bit; }
                else { t[i >> 6] &= ~bit; f[i >> 6] |= bit; }
            }
            if ((length & 63) != 0)
            {
                ulong last = Masks.LastWord(length);
                t[full] &= last;
                f[full] &= last;
            }
            return true;
        }

        // Rows over few entries: the entries' bits looked up many rows at a time. False, with nothing kept, where EntryBits does not.
        static bool SmallDictionary(ReadOnlySpan<int> indices, ReadOnlySpan<ulong> dt, ReadOnlySpan<ulong> df, int entries, ReadOnlySpan<ulong> valid, bool nullIsTrue, Span<ulong> t, Span<ulong> f)
        {
            if (!EntryBits.TryLookup(indices, dt, entries, t)) return false;
            int length = indices.Length, words = Masks.Words(entries);
            bool nulls = false;
            for (int w = 0; w < words; w++) nulls |= (dt[w] | df[w]) != Masks.LastWord(w == words - 1 ? entries - (w << 6) : 64);
            if (nulls) EntryBits.TryLookup(indices, df, entries, f);
            else
            {
                t.CopyTo(f);
                Masks.Not(f, length);
            }
            if (valid.IsEmpty) return true;
            for (int w = 0; w < t.Length; w++)
            {
                ulong rows = w == t.Length - 1 ? Masks.LastWord(length) : ulong.MaxValue;
                t[w] = t[w] & valid[w] | (nullIsTrue ? ~valid[w] & rows : 0);
                f[w] &= valid[w];
            }
            return true;
        }

        // On entry: f holds the valid rows. On exit: t and f the outcomes. The entries' outcomes (1 true, 2 false,
        // 0 null; 3 for an index past them) are looked up per row 64 rows at a time, then made bits by vector compares.
        static void Lookup(ReadOnlySpan<int> indices, ReadOnlySpan<byte> outcomes, bool nullIsTrue, BlockScratch scratch, Span<ulong> t, Span<ulong> f)
        {
            int entries = outcomes.Length;
            Span<byte> rows = scratch.Rent<byte>(64);
            int length = indices.Length, words = Masks.Words(length);
            for (int w = 0; w < words; w++)
            {
                int first = w << 6, n = Math.Min(64, length - first);
                ReadOnlySpan<int> run = indices.Slice(first, n);
                for (int k = 0; k < n; k++)
                {
                    int entry = run[k];
                    rows[k] = (uint)entry < (uint)entries ? outcomes[entry] : (byte)3;
                }
                rows[n..].Clear();
                ulong valid = f[w], isTrue = Masks.Equal(rows, 1) & valid, isFalse = Masks.Equal(rows, 2) & valid;
                if ((Masks.Equal(rows, 3) & valid) != 0) throw PastEntries(run, valid, entries);
                if (nullIsTrue) isTrue |= ~valid & Masks.LastWord(n);
                t[w] = isTrue;
                f[w] = isFalse;
            }
        }

        static InvalidDataException PastEntries(ReadOnlySpan<int> run, ulong valid, int entries)
        {
            int k = 0;
            while ((valid >> k & 1) == 0 || (uint)run[k] < (uint)entries) k++;
            return ColumnBlock.PastEntries((uint)run[k], entries);
        }
    }

    /// <summary>A leaf on flat values: the test where valid, the null outcome elsewhere.</summary>
    private static void EvalValues(LeafTest test, in ColumnBlock block, BlockScratch scratch, Span<ulong> t, Span<ulong> f)
    {
        int length = block.Length;
        if (test is ExpressionTest expression)
        {
            expression.Outcomes(block, scratch, t, f);
            return;
        }
        if (block.Storage == StorageType.Null)
        {
            Masks.Fill(t, length, test.NullIsTrue);
            Masks.Fill(f, length, false);
            return;
        }
        test.Run(block, scratch, t);
        ReadOnlySpan<ulong> validWords = block.ValidWords;
        if (validWords.IsEmpty)
        {
            t.CopyTo(f);
            Masks.Not(f, length);
            return;
        }
        ulong last = Masks.LastWord(length);
        for (int w = 0; w < t.Length; w++)
        {
            ulong valid = validWords[w], holds = t[w], rows = w == t.Length - 1 ? last : ulong.MaxValue;
            t[w] = holds & valid | (test.NullIsTrue ? ~valid & rows : 0);
            f[w] = ~holds & valid;
        }
    }
}
