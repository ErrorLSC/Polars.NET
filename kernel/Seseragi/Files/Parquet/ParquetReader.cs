using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Network;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet.Codecs;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Reading;
using Kaminari.Seseragi.Files.Parquet.Schema;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;
using Microsoft.FSharp.Core;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.Pruning;

namespace Kaminari.Seseragi.Files.Parquet;

/// <summary>
/// Reads the row groups of a <see cref="ParquetFile"/> as Arrow record batches in native memory, row group by row
/// group (a batch never spans two). The unit of work is a column of a row group (a nested column's leaves
/// together), decoded page by page from start to end and cut into batches; the row group's batches are put together
/// once all its columns are done. Column chunks are read as the source suits: sliced when it lives in memory, page by
/// page when it is a local file, and otherwise (a store) fetched with few ranged reads before decoding.
/// </summary>
public sealed class ParquetReader : IDisposable, IAsyncDisposable
{
    private readonly ParquetFile _file;
    private readonly ParquetReadOptions _options;
    private readonly ColumnMapping[] _columns;
    private readonly ReadNode[] _leaves;  // every leaf read, in column order: one column chunk each
    private readonly ColumnSet _read;                // the columns delivered, then the key columns read only to check orders
    private readonly int _hidden;                    // how many of those key columns (left out of the batches)
    private readonly HashSet<int> _kept; // the leaves whose chunks may stay dictionaries
    private int _keptDictionaries;
    private readonly Dictionary<int, RowGroupOrder>? _orders; // with VerifySortingColumns: the keys checked per row group declaring an order
    private readonly LateFilter? _late;              // with FilterRows: the filter's program, the tests of rows, and the columns they read
    private readonly int[] _candidates;              // the row groups to read, in order, after pruning by their statistics
    private readonly PruneNode? _pruning;    // the compiled filter, when it can rule something out
    private readonly LeafDomain[] _predicates; // the leaves the filter tests
    private readonly int[] _equalities;              // the leaves it tests for equality (Bloom filters answer those)
    private readonly Pruning.FooterBounds _bounds;   // which footer statistics each leaf's bounds may be read from
    private ReadUnit[]? _planned;                    // the units, once planned (on the first read)
    private readonly bool _oldParquetMr;

    /// <summary>The pool of the chunk, window and scratch buffers (tests).</summary>
    internal NativeBufferPool Buffers { get; }
    private readonly ReadOnlyMemory<byte>? _memory;           // the source's bytes, when it lives in memory
    private readonly bool _fetch;                             // whether chunks are fetched before decoding (not a local source)
    private readonly ConcurrentExclusiveSchedulerPair _schedulers;
    private readonly WorkBudget _work; // the threads busy: column decodes running, helpers reading pages ahead
    private readonly WorkGroup _decodes; // blocking: the column decodes of the row groups in flight (the dataset's files' too), oldest first, within _work
    private readonly ReadBudget? _shared;                     // the dataset's threads and buffers, when this reader is one of its files'

    /// <summary>
    /// The order of this reader's requests among those of the dataset's other readers (its file's position): requests
    /// beyond <see cref="ReadBudget.Requests"/> wait, the lowest order let in first.
    /// </summary>
    internal long RequestOrder { get; init; }

    /// <summary>
    /// A reader of the file; with <paramref name="shared"/>, one of several readers a dataset drives unit by unit
    /// (<see cref="PlanUnitsAsync"/>, <see cref="DecodeUnitAsync"/>) on its threads and buffers, which it owns.
    /// </summary>
    /// <param name="file">The file read.</param>
    /// <param name="options">The options.</param>
    /// <param name="shared">The dataset's threads and buffers, when one reads the file.</param>
    /// <param name="selection">
    /// What the options select from the file's columns, made before by another reader with the same column lists, row
    /// index column and type options of a file of the same shape (a dataset's readers of one schema); else selected here.
    /// </param>
    internal ParquetReader(ParquetFile file, ParquetReadOptions options, ReadBudget? shared = null, Selection? selection = null)
    {
        options.Validate();
        // The filter in the shapes pruning and lowering read (the LINQ translator gives some in others).
        if (options.Filter is { } given) options = options with { Filter = FilterShapes.normalize(given) };
        _file = file;
        _options = options;
        var (_, all) = file.Mapping(options);
        selection ??= Selection.Of(all, options);
        ColumnSelection = selection;
        if (options.Reading is ChunkReading.Auto or ChunkReading.Slice && file.Source is ILocalSource local && local.TryGetMemory(out ReadOnlyMemory<byte> memory))
            _memory = memory;
        _fetch = options.Reading switch
        {
            ChunkReading.Fetch => true,
            ChunkReading.Stream => false,
            _ => _memory is null && file.Source is not ILocalSource { SmallReadsAreCheap: true },
        };
        _shared = shared;
        _schedulers = shared?.Schedulers ?? new ConcurrentExclusiveSchedulerPair(TaskScheduler.Default, Math.Max(1, options.MaxDegreeOfParallelism));
        _work = shared?.Work ?? new WorkBudget(Math.Max(1, options.MaxDegreeOfParallelism));
        _decodes = shared?.Decodes ?? new WorkGroup(_work);
        AheadBytes = shared?.AheadBytes ?? new ByteBudget((long)PageReader.AheadBytesPerThread * Math.Max(1, options.MaxDegreeOfParallelism));
        int[] rowGroups = options.RowGroups is { } groups ? [.. groups] : [.. Enumerable.Range(0, file.Thrift.RowGroups.Length)];
        foreach (int g in rowGroups)
        {
            if ((uint)g >= (uint)file.Thrift.RowGroups.Length)
                throw new ArgumentOutOfRangeException(nameof(options), g, $"The file has {file.Thrift.RowGroups.Length} row groups.");
        }
        _predicates = [];
        _equalities = [];
        _bounds = Pruning.FooterBounds.Of(file.Thrift, file.Tree);
        if (options.Filter is { } filter)
        {
            var compiler = new FilterCompiler(new Pruning.ParquetPruneColumns(file.Tree, options));
            _pruning = compiler.Compile(filter);
            _predicates = [.. compiler.Leaves];
            _equalities = [.. compiler.EqualityLeaves];
        }
        if (_pruning is { } pruning)
            rowGroups = [.. rowGroups.Where(g => (pruning.Evaluate(new Pruning.RowGroupStatistics(file.Thrift.RowGroups[g], _bounds)) & Outcomes.True) != 0)];
        // The columns read: the selection's, then the key columns of declared orders it lacks (per reader, not in the
        // selection a dataset shares: declarations differ from file to file).
        ColumnMapping[] hidden = [];
        if (options.VerifySortingColumns) (_orders, hidden) = SortingChecks.Plan(file.Thrift, all, selection.Projected.Columns, rowGroups, options.SortingKeysVerified ?? int.MaxValue);
        _hidden = hidden.Length;
        _read = hidden.Length == 0 ? selection.Projected : new ColumnSet([.. selection.Projected.Columns, .. hidden]);
        _columns = _read.Columns;
        _leaves = _read.Leaves;
        _kept = Kept(options, _columns);
        FiltersExactly = options.FilterRows;
        // The tests of rows that this file's columns can answer: flat ones, read as the types the tests are of. One that no longer asks
        // as the file is opened has no columns read for it.
        IRowTest[] tests = options.FilterRows ? [.. options.RowTests.Where(t => t.Asks && t.Columns.Zip(t.Types).All(c =>
            all.Where(a => a.Field.Name == c.First).ToArray() is [{ IsFlat: true } column] && ArrowTypes.SameType(column.Field.DataType, c.Second)))] : [];
        FilterProgram? program = null;
        if (options.FilterRows && options.Filter is { } rowFilter)
        {
            // Lowered over every column as it is read (types as mapped), whether selected or not.
            LoweredFilter lowered = FilterLowering.lower(new Apache.Arrow.Schema([.. all.Select(c => c.Field)], null), rowFilter);
            FiltersExactly = lowered.Exact;
            if (OptionModule.IsSome(lowered.Program))
            {
                program = lowered.Program.Value;
                if (program.Columns.Count == 0)
                {
                    if (!Constant(program)) rowGroups = []; // false or null on every row
                    program = null;
                }
            }
        }
        // A test saves what is read after it, and else only does here the search that whoever handed it in does for the rows he gets.
        // Where every selected column is read for the filter or for a test, nothing is read after the tests of columns of their own:
        // none of those is asked. The tests of the filter's columns alone are asked with it then, where a column is left to read after.
        // (But one that leaves out nearly all of them, by which most of the filter's columns need not be read either.)
        IRowTest? ahead = tests.FirstOrDefault(static t => t.ComesFirst);
        if (tests.Length > 0 && ahead is null && _columns.All(c => c.IsFlat && (Filtered(c.Field.Name) || tests.Any(t => t.Columns.Contains(c.Field.Name)))))
            tests = _columns.All(c => Filtered(c.Field.Name)) ? [] : [.. tests.Where(t => t.Columns.All(Filtered))];
        // What costs more behind the filter's other parts, for the rows those keep: all but the column that leaves few rows, or the comparisons of decimals (checked as
        // they are decoded, in 128 bits twice as wide as other numbers). Not where chunks are fetched: a pass of reads more is a round trip more.
        if (program is not null && !_fetch && Split(options.Filter!, all, HasEntries, ValuesOf) is (var first, var behind)) (program, tests) = (first, [behind, .. tests]);
        // The filter behind a test of another column that leaves out nearly every row (which row groups are read is the filter's statistics' to say all the same).
        if (program is not null && !_fetch && ahead is not null && !ahead.Columns.Any(Filtered) && program.Columns.All(p => p.Path.Length == 1 && all.Any(a => a.IsFlat && a.Field.Name == p.Path[0])))
            (program, tests) = (Everything(ahead), [ahead, new ProgramTest(program), .. tests.Where(t => t != ahead)]);
        // The same of the other tests, where there is no filter.
        else if (program is null && !_fetch && rowGroups.Length > 0 && ahead is not null && tests.Any(t => !t.Columns.All(ahead.Columns.Contains)))
            (program, tests) = (Everything(ahead), [ahead, .. tests.Where(t => t != ahead)]);
        if (program is not null || tests.Length > 0 && rowGroups.Length > 0) _late = new LateFilter(program, tests, all, _columns);
        _candidates = options.FromEnd ? [.. rowGroups.AsEnumerable().Reverse()] : rowGroups;
        long total = file.Thrift.RowGroups.Sum(g => Math.Max(0, g.NumRows));
        if (options.Rows is { } rows && rows.End > total)
            throw new ArgumentOutOfRangeException(nameof(options), $"The rows selected reach row {rows.End - 1}; the file has {total} rows.");
        Schema = selection.Schema;
        _oldParquetMr = IsOldParquetMr(file.Thrift.CreatedBy);
        // Per row group in flight: its fetched chunks (a few), and per leaf a decompression scratch and a read window.
        int inFlight = options.MaxDegreeOfParallelism > 1 ? Math.Min(options.MaxDegreeOfParallelism, _candidates.Length) + 1 : 1;
        Buffers = shared?.Buffers ?? new NativeBufferPool((2 * (_leaves.Length + (_late?.Predicates.Leaves.Length ?? 0) + (_late?.Tested.Leaves.Length ?? 0)) + 4) * inFlight);

        // Whether the decimals of a column are few in every row group read: tested once an entry, they cost the filter's first pass little.
        bool HasEntries(ColumnMapping column) => column.Read.Leaf is { } leaf && rowGroups.All(g => file.Thrift.RowGroups[g].Columns[leaf.LeafIndex].MetaData is { } meta && HasSmallDictionary(leaf, meta));

        // The least and the greatest value of a column of whole numbers or dates in the row groups read, where each of them says so.
        (long From, long To)? ValuesOf(ColumnMapping column)
        {
            if (column.Read.Leaf is not { } leaf || column.Field.DataType is not (Int8Type or Int16Type or Int32Type or Int64Type or Date32Type) || leaf.Element.Type is not (ParquetType.Int32 or ParquetType.Int64)) return null;
            Pruning.BoundOrder order = new(leaf.Element.Type == ParquetType.Int32 ? StoredBounds.Int32 : StoredBounds.Int64);
            (long From, long To)? values = null;
            foreach (int g in rowGroups)
            {
                if (_bounds.Pick(file.Thrift.RowGroups[g].Columns[leaf.LeafIndex].MetaData?.Statistics, leaf.LeafIndex, order) is not ({ } least, { } greatest)
                    || Whole(least) is not { } from || Whole(greatest) is not { } to) return null;
                values = values is var (low, high) ? (Math.Min(low, from), Math.Max(high, to)) : (from, to);
            }
            return values;

            static long? Whole(byte[] bound) => bound.Length switch
            {
                sizeof(int) => BinaryPrimitives.ReadInt32LittleEndian(bound),
                sizeof(long) => BinaryPrimitives.ReadInt64LittleEndian(bound),
                _ => null,
            };
        }

        // Whether the filter reads the column, whole.
        bool Filtered(string name) => program is not null && program.Columns.Any(p => p.Path.Length == 1 && p.Path[0] == name);

        // A program that reads a test's columns and keeps every row.
        static FilterProgram Everything(IRowTest test) =>
            FilterProgram.Create([.. test.Columns.Zip(test.Types, static (n, t) => new FilterColumn([n], t))], new FilterNode.Or([.. test.Columns.SelectMany(static (_, c) => (FilterNode[])[new FilterNode.IsNull(c), new FilterNode.Not(new FilterNode.IsNull(c))])]));

        // A program reading no column is true, false or null on every row.
        static bool Constant(FilterProgram program)
        {
            Span<ulong> mask = stackalloc ulong[1];
            return program.Evaluate([], 1, mask) == 1;
        }
    }

    /// <summary>
    /// A filter in two, the second for the rows the first keeps. Where a column of whole numbers or dates leaves few rows (<see cref="FewFrom"/>), by what
    /// <paramref name="valuesOf"/> says it has: the parts of that column alone, and the others of flat columns. Else the parts that read no decimal, and those
    /// that do, of flat columns alone, but for decimals that <paramref name="hasEntries"/> says are few. Null where either is none (a part that is not
    /// lowered is in neither, as it is not in the whole).
    /// </summary>
    private static (FilterProgram First, ProgramTest Behind)? Split(ScalarExpr filter, ColumnMapping[] all, Func<ColumnMapping, bool> hasEntries, Func<ColumnMapping, (long From, long To)?> valuesOf)
    {
        (ScalarExpr Part, ColumnMapping[] Read)[] conjuncts = [.. FilterShapes.conjuncts(filter).Select(part =>
            (part, (ColumnMapping[])[.. ScalarExprOps.collectColumns(part).Select(name => System.Array.Find(all, a => a.Field.Name == name)).OfType<ColumnMapping>()]))];
        ColumnMapping? few = null;
        double least = FewFrom;
        foreach (var parts in conjuncts.Where(static c => c.Read is [{ IsFlat: true }]).GroupBy(static c => c.Read[0]))
        {
            if (parts.Count() == conjuncts.Length || valuesOf(parts.Key) is not { } values) continue;
            double share = Pruning.FilterShare.Of(parts.Select(static c => c.Part), parts.Key.Field.DataType, values);
            if (share <= least) (few, least) = (parts.Key, share);
        }
        ILookup<bool, ScalarExpr> split = conjuncts.ToLookup(c => c.Read.All(static r => r.IsFlat)
            && (few is not null ? c.Read is not [var only] || only != few : c.Read.Any(r => r.Field.DataType is Decimal64Type or Decimal128Type && !hasEntries(r))), static c => c.Part);
        // (Those behind first: most filters have none, and the rest may list many values, not to be lowered again for nothing.)
        return Lowered(split[true]) is { } behind && Lowered(split[false]) is { } first ? (first, new ProgramTest(behind)) : null;

        FilterProgram? Lowered(IEnumerable<ScalarExpr> parts) =>
            parts.Any() && FilterLowering.lower(new Apache.Arrow.Schema([.. all.Select(c => c.Field)], null),
                parts.Aggregate(static (a, b) => ScalarExpr.NewBinary(BinaryOp.And, a, b))).Program?.Value is { Columns.Count: > 0 } program ? program : null;
    }

    /// <summary>A part of the filter asked as a test of rows is, behind the rest of it; unlike a test it must be asked, of every row the rest keeps.</summary>
    private sealed class ProgramTest(FilterProgram program) : IRowTest
    {
        public IReadOnlyList<string> Columns { get; } = [.. program.Columns.Select(static c => c.Path[0])];
        public IReadOnlyList<IArrowType> Types { get; } = [.. program.Columns.Select(static c => c.Type)];
        public bool Asks => true;

        public void Keep(ReadOnlySpan<IArrowArray> columns, int length, Span<ulong> keep)
        {
            using var words = new NativeArray<ulong>(Math.Max(1, Masks.Words(length)));
            Span<ulong> holds = words.AsSpan(0, Masks.Words(length));
            program.Evaluate(columns, length, holds);
            Masks.And(keep[..holds.Length], holds);
        }
    }

    /// <summary>
    /// Whether the batches hold exactly the rows <see cref="ParquetReadOptions.Filter"/> keeps: with
    /// <see cref="ParquetReadOptions.FilterRows"/>, when there is no filter or every conjunct of it is evaluated here
    /// (the caller may then drop its own filter). False without <see cref="ParquetReadOptions.FilterRows"/> (rows are not
    /// filtered) and when some conjunct is not evaluated (the rows delivered are then a superset). It speaks of the filter
    /// alone: of the rows it keeps, tests of rows (<see cref="ParquetReadOptions.RowTests"/>) leave out those no one needs.
    /// </summary>
    public bool FiltersExactly { get; }

    /// <summary>
    /// From what share of the bytes of the other columns' pages read the pages holding a kept row make the other
    /// columns be read masked (<see cref="LateMaterialization.Auto"/>), below by ranges. Masked reading decodes every
    /// page of the rows read; reading by ranges skips the pages without a kept row, and pays per run and less per value
    /// skipped. Measured (10M rows, one thread and all cores): rows clustered in 5–30 % of a row group's pages, ranges
    /// 2–3 times faster; scattered rows leaving about 5 % of the bytes in pages without one, ranges 3–10 % faster; from
    /// rows in every page on, masked as fast or faster (by 10–30 % from a few percent of the rows kept).
    /// </summary>
    internal const double MaskedPagesFrom = 0.99;

    /// <summary>
    /// Without offset indexes (the pages are not known): from how many runs of kept rows per row read the other
    /// columns are read masked (where reading densely and filtering beat ranges, measured; masked beats dense).
    /// Contiguous selections (a range of a sorted column) are one run however many rows they keep. Measured with the
    /// filter's columns reused either way (TPC-H and TPC-DS over files of row groups of 122,880 rows, 1 and 16 threads),
    /// against a fortieth: at a twentieth up to 1.8 times slower; at an eightieth up to 1.25 times faster and none
    /// slower, the same on row groups of a million rows; at a hundred-and-sixtieth a few more faster, and a filter that
    /// keeps nearly every row (its runs long) 1.25 times slower on 16 threads.
    /// </summary>
    internal const double MaskedRunsFrom = 1.0 / 80;

    /// <summary>
    /// Rows selected (<see cref="ParquetReadOptions.Rows"/>, a dataset file's), and those a filter kept of the columns read
    /// by ranges after it, are read as runs and masks (<see cref="Scattered"/>) from as many runs per row selected: measured
    /// on a deletion vector's rows (4M rows, every K-th deleted), masks beat steps from K = 30 on 16 threads (by 15 %,
    /// 2.7 times at K = 10) and from K = 10 on one (1.3 times; 1.15 times slower at K = 1000).
    /// </summary>
    internal const double ScatteredRunsFrom = 1.0 / 40;

    /// <summary>
    /// Rows read as runs and masks (<see cref="Scattered"/>): the gaps between runs shorter than this are read with
    /// them (their rows decoded and dropped), longer ones skipped (pages wholly within one not read). A skip costs a
    /// step per leaf and run (about 60 ns, measured), a row decoded and dropped about 2 ns per leaf.
    /// </summary>
    internal const int ReadGapRows = 32;

    /// <summary>
    /// Beside a filter, where a row group's columns decode side by side: the share of the rows read that the filter keeps from which
    /// the tests of other columns are asked. Their columns are read in a pass of their own between the filter's and the others', by
    /// as few threads as they are: it is won back by the rows the tests spare the columns after them, which are at most the filter's.
    /// Measured on 16 threads, row groups of a million rows: filters keeping 3-7 % with tests 4-12 % slower than without (TPC-H Q19,
    /// TPC-DS Q76, Q17, Q29), from 20 % on up to 30 % faster (TPC-DS Q7, Q27, Q64); the same at a sixteenth. One thread does all the
    /// work itself, and less of it with the tests at any share.
    /// </summary>
    internal const double LateTestsFrom = 1.0 / 8;

    /// <summary>
    /// The share of a column's values that a filter asks for at most for its other parts to be asked behind it, of the rows left. Measured over the 99 queries of TPC-DS
    /// (SF10, 16 threads): the same from a tenth to a half, two of them 11 % faster (Q49, Q66), none slower.
    /// </summary>
    internal const double FewFrom = 0.25;

    private int _denseUnits, _sparseUnits, _maskedUnits, _scatteredUnits, _testedUnits;
    private long _rowsKept;

    /// <summary>Row groups whose other columns were read densely, sparsely, or masked, after their filter (tests).</summary>
    internal int DenseUnits => Volatile.Read(ref _denseUnits);

    /// <inheritdoc cref="DenseUnits"/>
    internal int SparseUnits => Volatile.Read(ref _sparseUnits);

    /// <inheritdoc cref="DenseUnits"/>
    internal int MaskedUnits => Volatile.Read(ref _maskedUnits);

    /// <summary>Row groups whose rows were read as runs and masks (<see cref="Scattered"/>), each time they were (tests).</summary>
    internal int ScatteredUnits => Volatile.Read(ref _scatteredUnits);

    /// <summary>Row groups whose tests of rows had columns read for them after the filter, for the rows it kept (tests).</summary>
    internal int TestedUnits => Volatile.Read(ref _testedUnits);

    /// <summary>Rows the filter and the tests of rows kept, over the row groups read through them (tests).</summary>
    internal long RowsKept => Interlocked.Read(ref _rowsKept);

    /// <summary>What this reader selected (another reader of a file of the same shape and options may take it).</summary>
    internal Selection ColumnSelection { get; }

    /// <summary>The columns a reader selects, and the schema of its batches (the row index column first).</summary>
    internal sealed record Selection(ColumnSet Projected, Apache.Arrow.Schema Schema)
    {
        /// <exception cref="ArgumentException">The options name a column the file lacks, or a row index column of a column's name.</exception>
        public static Selection Of(ColumnMapping[] all, ParquetReadOptions options)
        {
            ColumnMapping[] columns = Select(all, options.Columns, options.ColumnPaths);
            if (options.VariantFields is { Count: > 0 } extracts) columns = [.. columns, .. VariantReads.Extractions(all, columns, extracts, options.ViewTypes)];
            Field[] fields = [.. columns.Select(c => c.Field)];
            if (options.RowIndexColumn is { } rowIndex)
            {
                if (fields.Any(f => f.Name == rowIndex))
                    throw new ArgumentException($"The row index column '{rowIndex}' has the name of a column read.", nameof(options));
                fields = [new Field(rowIndex, Int64Type.Default, nullable: false), .. fields];
            }
            return new Selection(new ColumnSet(columns), new Apache.Arrow.Schema(fields, null));
        }
    }

    /// <summary>Columns of a row group read together: their mappings, their leaves in column order, each column's leaves.</summary>
    internal sealed class ColumnSet
    {
        public ColumnSet(ColumnMapping[] columns)
        {
            Columns = columns;
            Leaves = [.. columns.SelectMany(c => c.Read.Leaves())];
            ColumnLeaves = new (int, int)[columns.Length];
            for (int c = 0, first = 0; c < columns.Length; c++)
            {
                int count = columns[c].Read.Leaves().Count();
                ColumnLeaves[c] = (first, count);
                first += count;
            }
        }

        public ColumnMapping[] Columns { get; }
        public ReadNode[] Leaves { get; }
        public (int First, int Count)[] ColumnLeaves { get; }
    }

    /// <summary>
    /// A filter for <see cref="ParquetReadOptions.FilterRows"/>: its program (none: tests of rows alone), the tests of rows
    /// beside it, the columns they read (top-level columns, a program's pruned to the struct fields it tests; beside a
    /// program, the tests' other columns apart, read after it), where each argument of the program and of the tests lies
    /// in them, and how the selected columns relate to them.
    /// </summary>
    private sealed class LateFilter
    {
        public LateFilter(FilterProgram? program, IRowTest[] tests, ColumnMapping[] all, ColumnMapping[] projected)
        {
            Program = program;
            Tests = tests;
            IReadOnlyList<FilterColumn> programColumns = program?.Columns ?? [];
            // Beside a program, the tests' columns that it does not read are read after it, for the rows it keeps (a test's columns are
            // flat: one the program reads, it reads whole).
            bool Early(IRowTest test) => program is null || test.Columns.All(n => programColumns.Any(c => c.Path[0] == n));
            Late = [.. Enumerable.Range(0, tests.Length).Where(t => !Early(tests[t]))];
            First = [.. Enumerable.Range(0, tests.Length).Except(Late)];
            Tested = new ColumnSet([.. all.Where(a => Late.Any(t => tests[t].Columns.Contains(a.Field.Name)) && !programColumns.Any(c => c.Path[0] == a.Field.Name))]);
            if (Late.Any(t => tests[t] is not ProgramTest)) Plain = new LateFilter(program, [.. tests.Where((test, t) => test is ProgramTest || First.Contains(t))], all, projected);
            // The columns read: whole when the program reads a top-level column, else pruned to its fields; file order.
            List<ColumnMapping> read = [];
            foreach (ColumnMapping column in all)
            {
                string name = column.Field.Name;
                string[][] below = [.. programColumns.Where(c => c.Path[0] == name).Select(c => c.Path[1..])];
                if (program is null && tests.Any(t => t.Columns.Contains(name))) below = [.. below, []];
                if (below.Length == 0) continue;
                if (below.Any(b => b.Length == 0)) read.Add(column);
                else
                {
                    ReadNode pruned = ArrowMapping.Prune(column.Read, below, name);
                    read.Add(column with { Field = pruned.Field, Read = pruned });
                }
            }
            Predicates = new ColumnSet([.. read]);
            Arguments = [.. programColumns.Select(c => (read.FindIndex(r => r.Field.Name == c.Path[0]), c.Path[1..]))];
            TestArguments = [.. tests.Select(t => t.Columns.Select(n => read.FindIndex(r => r.Field.Name == n) is >= 0 and var first
                ? first : ~System.Array.FindIndex(Tested.Columns, r => r.Field.Name == n)).ToArray())];
            // A selected flat column the program reads whole, or a test, is not decoded twice.
            Reuse = [.. projected.Select(p => p.IsFlat ? read.FindIndex(r => r.IsFlat && r.Field.Name == p.Field.Name) : -1)];
            ReuseTested = [.. projected.Select(p => p.IsFlat ? System.Array.FindIndex(Tested.Columns, r => r.Field.Name == p.Field.Name) : -1)];
            Remaining = new ColumnSet([.. projected.Where((_, c) => Reuse[c] < 0 && ReuseTested[c] < 0)]);
            RemainingIndex = new int[projected.Length];
            for (int c = 0, r = 0; c < projected.Length; c++) RemainingIndex[c] = Reuse[c] < 0 && ReuseTested[c] < 0 ? r++ : -1;
            Nested = projected.Any(p => !p.IsFlat);
            Reuses = Reuse.Any(static r => r >= 0) || ReuseTested.Any(static r => r >= 0);
            // A flat column the program only tests (no struct field below it, no expression) of strings, binaries, decimals, or whole numbers looked up: its
            // dictionary-encoded chunks are decoded as dictionaries, the program testing each entry once.
            DictionaryLeaves = new bool[Predicates.Leaves.Length];
            for (int r = 0; r < read.Count; r++)
            {
                if (!read[r].IsFlat || Predicates.Leaves[Predicates.ColumnLeaves[r].First].LeafType is not { Dictionary: false } type
                    || !(type.Kind is ValueKind.Utf8 or ValueKind.Binary && type.ArrowType is StringType or BinaryType or StringViewType or BinaryViewType || HasFixedEntries(type))) continue;
                int column = r;
                int[] uses = [.. Enumerable.Range(0, Arguments.Length).Where(a => Arguments[a].Column == column)];
                DictionaryLeaves[Predicates.ColumnLeaves[r].First] = uses.Length > 0 && !TestArguments.Any(t => t.Contains(column))
                    && uses.All(a => Arguments[a].Fields.Length == 0 && program!.TakesDictionaries(a));
            }
        }

        /// <summary>Per leaf of <see cref="Predicates"/>: whether its dictionary-encoded chunks are decoded as dictionaries.</summary>
        public bool[] DictionaryLeaves { get; }

        public FilterProgram? Program { get; }

        /// <summary>The tests of rows beside the program (<see cref="ParquetReadOptions.RowTests"/>).</summary>
        public IRowTest[] Tests { get; }

        /// <summary>Whether a row may be left out at all: by the program, or by a test that still asks.</summary>
        public bool Asks => Program is not null || Tests.Any(static t => t.Asks);

        /// <summary>Per test: its columns in <see cref="Predicates"/>, or, complemented (~), in <see cref="Tested"/>.</summary>
        public int[][] TestArguments { get; }

        /// <summary>The tests asked with the program, of the columns read first (all of them where there is no program).</summary>
        public int[] First { get; }

        /// <summary>The tests asked after the program, of the rows it keeps: those that read a column the program does not.</summary>
        public int[] Late { get; }

        /// <summary>Whether a test asked after the program still asks, one that may be left out (<see cref="Plain"/>).</summary>
        public bool LateAsks
        {
            get
            {
                foreach (int t in Late)
                {
                    if (Tests[t] is not ProgramTest && Tests[t].Asks) return true;
                }
                return false;
            }
        }

        /// <summary>
        /// This filter without its <see cref="Late"/> tests but for a <see cref="ProgramTest"/> (no other: null): how a row group is read once they no longer ask, and how one
        /// goes on after the program where they are not asked of it. Its <see cref="Predicates"/>, <see cref="Arguments"/> and
        /// <see cref="Reuse"/> are this one's: what was decoded for the one is read by the other (a column read here as values and
        /// there as a dictionary is delivered as either is).
        /// </summary>
        public LateFilter? Plain { get; }

        /// <summary>The columns read first: the program's, or without one the tests'.</summary>
        public ColumnSet Predicates { get; }

        /// <summary>The columns of the <see cref="Late"/> tests that the program does not read, read after it for the rows it keeps.</summary>
        public ColumnSet Tested { get; }

        /// <summary>Per selected column: its column in <see cref="Tested"/> when it is decoded there already, else -1.</summary>
        public int[] ReuseTested { get; }

        /// <summary>Per argument of the program: its column in <see cref="Predicates"/> and the struct fields below it.</summary>
        public (int Column, string[] Fields)[] Arguments { get; }

        /// <summary>Per selected column: its column in <see cref="Predicates"/> when it is decoded there already, else -1.</summary>
        public int[] Reuse { get; }

        /// <summary>Whether a selected column is decoded in <see cref="Predicates"/> or <see cref="Tested"/> already.</summary>
        public bool Reuses { get; }

        /// <summary>The selected columns in neither <see cref="Predicates"/> nor <see cref="Tested"/>, and per selected column its index there (or -1).</summary>
        public ColumnSet Remaining { get; }

        /// <inheritdoc cref="Remaining"/>
        public int[] RemainingIndex { get; }

        /// <summary>Whether a selected column is nested (it cannot be filtered after decoding: those row groups are read sparsely).</summary>
        public bool Nested { get; }
    }

    /// <summary>The Arrow schema of the batches (the selected columns, in file order).</summary>
    public Apache.Arrow.Schema Schema { get; }

    /// <summary>How column chunks are read: fetched, sliced from memory, or page by page.</summary>
    internal ChunkReading EffectiveReading => _fetch ? ChunkReading.Fetch : _memory is not null ? ChunkReading.Slice : ChunkReading.Stream;

    private int _mappedChunks;

    /// <summary>How many column chunks were decoded from the file's mapping (for tests).</summary>
    internal int MappedChunks => Volatile.Read(ref _mappedChunks);

    /// <summary>The row groups read, in order (after <see cref="ParquetReadOptions.Filter"/> pruned some; for tests).</summary>
    internal IReadOnlyList<int> RowGroupsRead => [.. Units().Select(u => u.Group)];

    /// <summary>The rows read of each row group read (null: all of them), in its own numbering (for tests).</summary>
    internal IReadOnlyList<RowRanges?> RowsRead => [.. Units().Select(u => u.Rows)];

    private int _pagesSkipped, _pagesRead, _pagesReadAhead, _chunksReadingAhead, _decodesStarted, _decodesPastCaches, _decodesFromEnd, _slicesDecoded, _slicesReadingAhead, _pagesCounted;
    private int _dictionariesLoaded, _slicesTakingDictionary, _fixedDictionaries;

    /// <summary>The chunks of strings that stayed dictionaries (<see cref="ParquetReadOptions.KeepDictionaries"/>; for tests).</summary>
    internal int KeptDictionaries => Volatile.Read(ref _keptDictionaries);

    /// <summary>The chunks of decimals, whole numbers and dates decoded as dictionaries for the filter to test each entry once (for tests).</summary>
    internal int FixedDictionaries => Volatile.Read(ref _fixedDictionaries);

    /// <summary>The dictionary pages loaded into entries: one per chunk, its slices' shared (for tests and measurements).</summary>
    internal int DictionariesLoaded => Volatile.Read(ref _dictionariesLoaded);

    /// <summary>The column slices that took their chunk's dictionary: the first, and those with pages encoded by it (for tests).</summary>
    internal int SlicesTakingDictionary => Volatile.Read(ref _slicesTakingDictionary);

    /// <summary>The leaves of slices still reading ahead when their slice ended (skipping to its first row leaves that on; for tests).</summary>
    internal int SlicesReadingAhead => Volatile.Read(ref _slicesReadingAhead);

    /// <summary>The column slices decoded (see DecodeSlicedAsync; for tests and measurements).</summary>
    internal int SlicesDecoded => Volatile.Read(ref _slicesDecoded);

    /// <summary>The data pages whose records were counted from their repetition levels (see CountRecordsAsync; for tests).</summary>
    internal int PagesCounted => Volatile.Read(ref _pagesCounted);

    /// <summary>The column decodes started, and those whose string builders were set to write past the caches (for tests).</summary>
    internal (int Started, int PastCaches) Decodes => (Volatile.Read(ref _decodesStarted), Volatile.Read(ref _decodesPastCaches));

    /// <summary>The column decodes that wrote their rows last to first (<see cref="ParquetReadOptions.FromEnd"/>; for tests).</summary>
    internal int DecodesFromEnd => Volatile.Read(ref _decodesFromEnd);

    /// <summary>The column chunks set to read their pages ahead (for tests).</summary>
    internal int ChunksReadingAhead => Volatile.Read(ref _chunksReadingAhead);

    /// <summary>The bytes the read's pages ahead may hold, and hold, across the read (the dataset's files' too; for tests).</summary>
    internal ByteBudget AheadBytes { get; }

    /// <summary>Pages read ahead of their decode, by helpers or by the decode itself (for tests and measurements).</summary>
    internal int PagesReadAhead => Volatile.Read(ref _pagesReadAhead);

    /// <summary>Data pages read and decompressed (for tests and measurements).</summary>
    internal int PagesRead => Volatile.Read(ref _pagesRead);

    /// <summary>Data pages passed over unread (by their headers or the offset index; for tests and measurements).</summary>
    internal int PagesSkipped => Volatile.Read(ref _pagesSkipped);

    /// <summary>A row group to read: its number, its first row's number in the file, and the rows read (null: all).</summary>
    private readonly record struct ReadUnit(int Group, long FirstRow, GroupRows? Selected)
    {
        /// <summary>The rows of the row group read, numbered in it (null: all of them).</summary>
        public RowRanges? Rows => Selected?.Rows;
    }

    /// <summary>
    /// The rows of a row group selected: the selection's share of the file's rows, copied (numbered in the row group)
    /// when first asked for, by the thread decoding the row group rather than the one planning the read (a deletion
    /// vector of 1.3 million ranges cost that one 6 ms a read on 16 threads); their count known from the start.
    /// </summary>
    private sealed class GroupRows
    {
        private readonly RowRanges? _file;
        private readonly long _first, _count;
        private RowRanges? _rows;

        /// <summary>Rows known already.</summary>
        public GroupRows(RowRanges rows)
        {
            _rows = rows;
            RowCount = rows.RowCount;
        }

        /// <summary>The <paramref name="rowCount"/> rows of <paramref name="file"/> within <c>[first, + count)</c>.</summary>
        public GroupRows(RowRanges file, long first, long count, long rowCount)
        {
            _file = file;
            _first = first;
            _count = count;
            RowCount = rowCount;
        }

        public long RowCount { get; }

        public RowRanges Rows => _rows ?? Interlocked.CompareExchange(ref _rows, _file!.Slice(_first, _count), null) ?? _rows;
    }

    /// <summary>The units, planned on first use (planning may read page indexes); every caller gets the same.</summary>
    private ReadUnit[] Units() => _planned ?? Publish(DualMode.Sync(PlanAsync(useAsync: false, default)));

    private async ValueTask<ReadUnit[]> UnitsAsync(CancellationToken cancellationToken) =>
        _planned ?? Publish(await PlanAsync(useAsync: true, cancellationToken).ConfigureAwait(false));

    private ReadUnit[] Publish(ReadUnit[] units)
    {
        Interlocked.CompareExchange(ref _planned, units, null);
        return _planned;
    }

    /// <summary>
    /// The row groups to read in order, each with its rows: those <see cref="ParquetReadOptions.Rows"/> selects, less
    /// the pages whose column index shows that no row passes the filter, up to <see cref="ParquetReadOptions.MaxRows"/>;
    /// row groups left without rows are not read. Page indexes are read only when rows are selected or the filter tests
    /// a leaf: a full scan reads none.
    /// </summary>
    private async ValueTask<ReadUnit[]> PlanAsync(bool useAsync, CancellationToken cancellationToken)
    {
        RowGroup[] groups = _file.Thrift.RowGroups;
        var first = new long[groups.Length];
        long total = 0;
        for (int g = 0; g < groups.Length; g++)
        {
            first[g] = total;
            total += Math.Max(0, groups[g].NumRows);
        }
        List<(int Group, GroupRows? Rows)> selected = [];
        foreach (int g in _candidates)
        {
            long n = Math.Max(0, groups[g].NumRows);
            long count = _options.Rows?.CountWithin(first[g], n) ?? n;
            if (count > 0) selected.Add((g, count == n ? null : new GroupRows(_options.Rows!, first[g], n, count)));
        }

        // Bloom filters of the leaves tested for equality, in the row groups statistics kept (loaded for this plan alone).
        if (_pruning is { } bloomed && _options.BloomFilters && _equalities.Length > 0)
        {
            using var blooms = new BloomFilters(_file);
            (int, int)[] withBlooms = [.. selected.SelectMany(u => _equalities.Where(l => blooms.Has(u.Group, l)).Select(l => (u.Group, l)))];
            if (withBlooms.Length > 0)
            {
                await blooms.LoadAsync(withBlooms, useAsync, cancellationToken).ConfigureAwait(false);
                selected.RemoveAll(u => (bloomed.Evaluate(new Pruning.RowGroupStatistics(groups[u.Group], _bounds, l => blooms.Get(u.Group, l))) & Outcomes.True) == 0);
            }
        }

        // Pages: the column indexes of the leaves the filter tests.
        if (_pruning is { } pruning && _predicates.Length > 0)
        {
            (int, int)[] tested = [.. selected.SelectMany(u => _predicates.Select(d => (u.Group, d.Leaf)))];
            await _file.PageIndexes.LoadAsync(tested, tested, useAsync, cancellationToken).ConfigureAwait(false);
            for (int i = selected.Count - 1; i >= 0; i--)
            {
                var (g, rows) = selected[i];
                if (Pruning.PagePruning.Keep(pruning, _predicates, groups[g], g, _file.PageIndexes, _bounds) is not { } kept) continue;
                RowRanges pruned = rows is null ? kept : rows.Rows.Intersect(kept);
                if (pruned.IsEmpty) selected.RemoveAt(i);
                else selected[i] = (g, new GroupRows(pruned));
            }
        }

        // With rows filtered here, MaxRows counts rows delivered (see Limit), not rows read.
        long budget = _late is null ? _options.MaxRows ?? long.MaxValue : long.MaxValue;
        List<ReadUnit> units = [];
        foreach (var (g, rows) in selected)
        {
            if (budget == 0) break;
            long n = Math.Max(0, groups[g].NumRows);
            GroupRows? read = rows;
            long count = read?.RowCount ?? n;
            if (count > budget)
            {
                RowRanges some = read?.Rows ?? RowRanges.All(n);
                read = new GroupRows(_options.FromEnd ? some.TakeLast(budget) : some.Take(budget));
                count = budget;
            }
            budget -= count;
            if (read?.RowCount == n) read = null; // the whole row group
            units.Add(new ReadUnit(g, first[g], read));
        }

        // The offset indexes of the chunks read where rows are skipped: pages wholly skipped are then not read at all.
        // With rows filtered here every unit may be read by ranges: the rows kept are known only when it is decoded.
        ReadNode[] indexed = _late is null ? _leaves : [.. _leaves, .. _late.Predicates.Leaves, .. _late.Tested.Leaves];
        (int, int)[] chunks = [.. units.Where(u => u.Selected is not null || _late is not null).SelectMany(u => indexed.Select(l => (u.Group, l.Leaf!.LeafIndex)))];
        if (chunks.Length > 0) await _file.PageIndexes.LoadAsync(chunks, [], useAsync, cancellationToken).ConfigureAwait(false);
        return [.. units];
    }

    /// <summary>The number of column chunks read per row group (the leaves of the selection).</summary>
    internal int LeafCount => _leaves.Length;

    /// <summary>
    /// The columns to read, in file order: whole ones named in <paramref name="names"/>, and ones pruned to the struct
    /// fields on <paramref name="paths"/> (a column named whole is read whole). All of them when both are null.
    /// </summary>
    private static ColumnMapping[] Select(ColumnMapping[] all, IReadOnlyList<string>? names, IReadOnlyList<string[]>? paths)
    {
        if (names is null && paths is null) return all;
        HashSet<string> whole = new(names ?? [], StringComparer.Ordinal);
        foreach (string name in whole)
        {
            if (!all.Any(c => c.Field.Name == name)) throw new ArgumentException($"The file has no top-level column '{name}'.", nameof(names));
        }
        Dictionary<string, List<string[]>> partial = new(StringComparer.Ordinal);
        foreach (string[] path in paths ?? [])
        {
            if (path is null || path.Length == 0) throw new ArgumentException("A column path is empty.", nameof(paths));
            if (!all.Any(c => c.Field.Name == path[0])) throw new ArgumentException($"The file has no top-level column '{path[0]}'.", nameof(paths));
            (partial.TryGetValue(path[0], out var list) ? list : partial[path[0]] = []).Add(path[1..]);
        }
        List<ColumnMapping> selected = [];
        foreach (ColumnMapping column in all)
        {
            string name = column.Field.Name;
            if (whole.Contains(name)) selected.Add(column);
            else if (partial.TryGetValue(name, out var below))
            {
                ReadNode pruned = ArrowMapping.Prune(column.Read, below, name);
                selected.Add(column with { Field = pruned.Field, Read = pruned });
            }
        }
        return [.. selected];
    }

    /// <summary>Reads the batches.</summary>
    /// <exception cref="ParquetFormatException">A page is damaged, or uses an encoding or codec this library does not read.</exception>
    /// <exception cref="ObjectDisposedException">The reader was disposed (also when it is disposed while its batches are read).</exception>
    public IEnumerable<RecordBatch> ReadBatches()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ReadUnit[] units = Units(); // planned when the enumeration starts
        long left = RowsToDeliver;
        if (left == 0) yield break;
        foreach (RecordBatch batch in InParallel(units) ? ReadParallel(units) : ReadSequential(units))
        {
            yield return Limit(Delivered(batch), ref left);
            if (left == 0) yield break;
        }
    }

    /// <summary>The rows to deliver: with rows filtered here, <see cref="ParquetReadOptions.MaxRows"/> counts the rows delivered (the plan counts rows read otherwise).</summary>
    private long RowsToDeliver => _late is not null && _options.MaxRows is long most ? most : long.MaxValue;

    /// <summary>A batch cut to the rows left to deliver (counted down), over its memory.</summary>
    private static RecordBatch Limit(RecordBatch batch, ref long left)
    {
        RecordBatch cut = ArrowBatches.Head(batch, (int)Math.Min(left, batch.Length));
        left -= cut.Length;
        return cut;
    }

    /// <summary>A batch about to be handed out; disposed, and the read ended, when the reader was disposed meanwhile.</summary>
    private RecordBatch Delivered(RecordBatch batch)
    {
        if (!_disposed) return batch;
        batch.Dispose();
        throw new ObjectDisposedException(nameof(ParquetReader));
    }

    /// <summary>
    /// Whether there is more than one unit to run side by side: several row groups or columns, or one row group of
    /// enough rows to decode in slices (see <see cref="SlicesAsync"/>).
    /// </summary>
    private bool InParallel(ReadUnit[] units) => _options.MaxDegreeOfParallelism > 1
        && (units.Length > 1 || _columns.Length > 1 || units.Length == 1 && units[0].Selected is null && _file.Thrift.RowGroups[units[0].Group].NumRows >= 2 * SliceRows);

    private IEnumerable<RecordBatch> ReadSequential(ReadUnit[] units)
    {
        foreach (ReadUnit unit in units)
        {
            foreach (RecordBatch batch in Hand(DecodeRowGroup(unit, default))) yield return batch;
        }
    }

    /// <summary>Hands the batches out one by one; those not taken when the consumer stops are disposed.</summary>
    private static IEnumerable<RecordBatch> Hand(RecordBatch[] batches)
    {
        int i = 0;
        try
        {
            for (; i < batches.Length; i++)
            {
                RecordBatch batch = batches[i];
                batches[i] = null!;
                yield return batch;
            }
        }
        finally
        {
            for (; i < batches.Length; i++) batches[i]?.Dispose();
        }
    }

    /// <summary>
    /// The batches as an Arrow stream that owns them, for handing to another library (a dataframe's Arrow
    /// stream import, a C stream export): each batch is disposed when the next one is read or the stream is disposed. A consumer
    /// that exports a batch keeps its memory alive through the export; one that keeps a batch beyond the next read
    /// must use <see cref="ReadBatches"/> instead.
    /// </summary>
    public Apache.Arrow.Ipc.IArrowArrayStream ReadArrowStream() => new OwningBatchStream(Schema, ReadBatches());

    /// <inheritdoc cref="ReadBatches"/>
    public async IAsyncEnumerable<RecordBatch> ReadBatchesAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ReadUnit[] units = await UnitsAsync(cancellationToken).ConfigureAwait(false);
        long left = RowsToDeliver;
        if (left == 0) yield break;
        await foreach (RecordBatch batch in (InParallel(units) ? ReadParallelAsync(units, cancellationToken) : ReadSequentialAsync(units, cancellationToken))
                           .ConfigureAwait(false))
        {
            yield return Limit(Delivered(batch), ref left);
            if (left == 0) yield break;
        }
    }

    private async IAsyncEnumerable<RecordBatch> ReadSequentialAsync(ReadUnit[] units, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        foreach (ReadUnit unit in units)
        {
            RecordBatch[] batches = await DecodeRowGroupAsync(unit, useAsync: true, parallel: false, cancellationToken).ConfigureAwait(false);
            foreach (RecordBatch batch in Hand(batches))
            {
                cancellationToken.ThrowIfCancellationRequested();
                yield return batch;
            }
        }
    }

    /// <summary>
    /// Row groups decoded side by side, their columns as units on a scheduler running at most
    /// <see cref="ParquetReadOptions.MaxDegreeOfParallelism"/> of them; up to that many row groups ahead of the
    /// consumer (fewer when their sizes pass <see cref="ParquetReadOptions.InFlightBytes"/>), delivered in order. A consumer that stops
    /// early cancels the rest and frees what they decoded.
    /// </summary>
    private IEnumerable<RecordBatch> ReadParallel(ReadUnit[] units)
    {
        // Blocking: each row group decoded (blocking) by a helper of the pool, or by this thread when it needs the row
        // group and no helper has started it; one budget for the row groups and their columns (each thread counted once).
        using var window = new OrderedWindow<DecodedGroup>(units.Length,
            async (i, token) => new DecodedGroup(await DecodeRowGroupAsync(units[i], useAsync: false, parallel: true, token).ConfigureAwait(false)),
            _options.MaxDegreeOfParallelism, i => GroupBytes(units[i]), _options.InFlightBytes, async: false, opened: true, helpers: _work);
        for (int i = 0; i < units.Length; i++)
        {
            using DecodedGroup group = window.Take(i);
            foreach (RecordBatch batch in group.Hand()) yield return batch;
        }
    }

    /// <summary>A row group's batches, decoded ahead; those not handed out are freed with it.</summary>
    private sealed class DecodedGroup(RecordBatch[] batches) : IDisposable
    {
        public IEnumerable<RecordBatch> Hand() => ParquetReader.Hand(batches);

        public void Dispose()
        {
            foreach (RecordBatch? batch in batches) batch?.Dispose();
        }
    }

    /// <summary>
    /// As <see cref="ReadParallel"/>, each row group decoded by a task of the pool; the row groups started ahead and not
    /// taken are cancelled and awaited (not waited for blocking) when the consumer stops.
    /// </summary>
    private async IAsyncEnumerable<RecordBatch> ReadParallelAsync(ReadUnit[] units, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var window = new OrderedWindow<DecodedGroup>(units.Length,
            async (i, token) => new DecodedGroup(await DecodeRowGroupAsync(units[i], useAsync: true, parallel: true, token).ConfigureAwait(false)),
            _options.MaxDegreeOfParallelism, i => GroupBytes(units[i]), _options.InFlightBytes, async: true, cancellationToken, opened: true);
        await using var windowDisposal = window.ConfigureAwait(false);
        for (int i = 0; i < units.Length; i++)
        {
            using DecodedGroup group = await window.TakeAsync(i).ConfigureAwait(false);
            foreach (RecordBatch batch in group.Hand())
            {
                cancellationToken.ThrowIfCancellationRequested();
                yield return batch;
            }
        }
    }

    /// <summary>The uncompressed bytes of a unit's row group (what it holds in memory, about).</summary>
    private long GroupBytes(ReadUnit unit) => Math.Max(0, _file.Thrift.RowGroups[unit.Group].TotalByteSize);

    /// <summary>Reads and decodes a whole row group, its columns one after the other.</summary>
    private RecordBatch[] DecodeRowGroup(ReadUnit unit, CancellationToken cancellationToken) =>
        DualMode.Sync(new ValueTask<RecordBatch[]>(DecodeRowGroupAsync(unit, useAsync: false, parallel: false, cancellationToken)));

    /// <summary>
    /// Reads and decodes a whole row group (the unit parallel reading schedules), its columns side by side when asked;
    /// <see cref="ParquetReadOptions.FromEnd"/>: its last batch first, each batch's rows last to first.
    /// </summary>
    private async Task<RecordBatch[]> DecodeRowGroupAsync(ReadUnit unit, bool useAsync, bool parallel, CancellationToken cancellationToken)
    {
        using RowGroupOrderCheck? check = _orders?.GetValueOrDefault(unit.Group) is { } order ? new RowGroupOrderCheck(order, unit.Group, _options.FromEnd, _options.SortingBreakAdvice) : null;
        // Tests that no longer ask leave a filter without a program nothing to do: the row group is read as one without a filter is.
        // Asked once for the row group: how its columns are read goes by it.
        LateFilter? late = _late switch
        {
            { Asks: true, LateAsks: true } => _late,
            { Asks: true } => _late.Plain ?? _late,
            _ => null,
        };
        return late is not null
            ? await DecodeFilteredAsync(late, unit, check, useAsync, parallel, cancellationToken).ConfigureAwait(false)
            : await DecodeRowsAsync(unit, unit.Rows, check, useAsync, parallel, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The selected columns of a unit's row group over <paramref name="rows"/> (null: all), read by steps or, rows
    /// scattered, as runs and masks.
    /// </summary>
    private async Task<RecordBatch[]> DecodeRowsAsync(ReadUnit unit, RowRanges? rows, RowGroupOrderCheck? check, bool useAsync, bool parallel,
        CancellationToken cancellationToken)
    {
        if (Scattered(rows) is { } scattered)
        {
            using Decoded masked = await DecodeSetAsync(_read, unit.Group, scattered.Read, useAsync, parallel, cancellationToken, scattered.Keeping,
                plan: scattered.Plan, nestedRows: rows, turned: _options.FromEnd).ConfigureAwait(false);
            return Assemble(masked, unit.FirstRow, check, scattered.Keeping);
        }
        using Decoded decoded = await DecodeSetAsync(_read, unit.Group, rows, useAsync, parallel, cancellationToken, turned: _options.FromEnd).ConfigureAwait(false);
        return Assemble(decoded, unit.FirstRow, check);
    }

    /// <inheritdoc cref="DecodeRowGroupAsync(ReadUnit, bool, bool, CancellationToken)"/>
    internal Task<RecordBatch[]> DecodeRowGroupAsync(int g, bool useAsync, bool parallel, CancellationToken cancellationToken) =>
        DecodeRowGroupAsync(new ReadUnit(g, 0, null), useAsync, parallel, cancellationToken);

    /// <summary>
    /// Fetches (when the source needs it) and decodes the columns of a set over a row group's <paramref name="ranges"/>
    /// (null: all rows), appending only the rows <paramref name="keeping"/> keeps where a column can; with a
    /// <paramref name="plan"/>, the ranges are the rows it reads, and the columns with lists are read over
    /// <paramref name="nestedRows"/> or by <paramref name="nestedPlan"/> when given (then they hold only those rows:
    /// <paramref name="keeping"/> is their masks over the rows the plan reads; both plans end the same batches). With
    /// <paramref name="turned"/> each batch's rows lie last to first in the columns that hold no others (<see cref="Decoded.Turned"/>).
    /// </summary>
    private async Task<Decoded> DecodeSetAsync(ColumnSet set, int g, IReadOnlyList<(long Start, long Count)>? ranges, bool useAsync, bool parallel,
        CancellationToken cancellationToken, Keeping? keeping = null, bool[]? dictionaries = null, List<Step>? plan = null,
        IReadOnlyList<(long Start, long Count)>? nestedRows = null, List<Step>? nestedPlan = null, bool turned = false)
    {
        using RowGroupChunks? chunks = _fetch && set.Leaves.Length > 0 ? await Fetch(set, g, ranges, useAsync, cancellationToken).ConfigureAwait(false) : null;
        // A fetch that waited resumes on the thread pool: decode back on the scheduler, within the threads the options
        // allow (else the units fetched ahead from a store would decode side by side, whatever the threads).
        if (chunks is not null && useAsync && TaskScheduler.Current != _schedulers.ConcurrentScheduler)
        {
            return await Task.Factory.StartNew(() => DecodeColumnsAsync(set, g, chunks, ranges, parallel, cancellationToken, keeping, dictionaries,
                steps: plan, nestedRows: nestedRows, nestedSteps: nestedPlan, turned: turned), cancellationToken,
                TaskCreationOptions.DenyChildAttach, _schedulers.ConcurrentScheduler).Unwrap().ConfigureAwait(false);
        }
        return await DecodeColumnsAsync(set, g, chunks, ranges, parallel, cancellationToken, keeping, dictionaries, blocking: !useAsync,
            steps: plan, nestedRows: nestedRows, nestedSteps: nestedPlan, turned: turned).ConfigureAwait(false);
    }

    /// <summary>The rows a filter kept, batch by batch: a mask over each batch's rows, and how many it keeps.</summary>
    private sealed record Keeping(ulong[][] Masks, int[] Kept);

    /// <summary>
    /// Rows of a row group selected in many runs, read as the runs they make with the short gaps between them
    /// (<see cref="Read"/>, by <see cref="Plan"/>), each batch's rows selected a mask over the batch's rows read
    /// (<see cref="Keeping"/>). A batch ends where the batch size of rows selected is reached, as reading by steps ends
    /// it: both give the same batches.
    /// </summary>
    private sealed record ScatteredRows(List<Step> Plan, RowRanges Read, Keeping Keeping);

    /// <summary>
    /// <paramref name="rows"/> as runs and masks when they make many runs for their number (<see cref="ScatteredRunsFrom"/>:
    /// a deletion vector's rows): then the flat leaves that can append only the rows a mask keeps (LeafReader.Keep)
    /// decode no step per run, the other flat columns and structs of such are filtered after, and those with lists read by steps. Null when
    /// the runs are few (read and skipped by steps).
    /// </summary>
    private ScatteredRows? Scattered(RowRanges? rows)
    {
        if (rows is null || rows.Count < 2 || rows.Count < rows.RowCount * ScatteredRunsFrom) return null;
        int batchSize = _options.BatchSize;
        // The gaps skipped: a step for each, and one for the rows read behind it.
        int skipped = 0;
        for (int i = 1; i < rows.Count; i++) skipped += rows[i].Start - rows.EndOf(i - 1) >= ReadGapRows ? 1 : 0;
        List<Step> steps = new(2 * (skipped + (int)Math.Min(rows.RowCount / batchSize, 1024) + 2));
        List<ulong[]> masks = [];
        List<int> kept = [];
        List<(long Start, long Count)> read = new(skipped + 1);
        ulong[] mask = new ulong[Masks.Words((int)Math.Min(batchSize, rows.End))]; // grown as gaps are read
        // The rows read into the batch, those selected among them, the rows of the read step gathered, the batch's first
        // read step; the row after the last one passed, the first row of the run read.
        int inBatch = 0, selected = 0, pending = 0, first = -1;
        long at = 0, runStart = -1;
        foreach (var (start, count) in rows)
        {
            long gap = start - at;
            // A gap read stays within the batch's row numbers (an int) with the rows selected it may still take.
            if (gap > 0 && gap < ReadGapRows && inBatch > 0 && (long)inBatch + gap + batchSize - selected <= int.MaxValue)
            {
                Room(inBatch + (int)gap);
                inBatch += (int)gap;
                pending += (int)gap;
            }
            else if (gap > 0)
            {
                // A gap past int.MaxValue rows (a footer's claim, the data may not hold) is left to steps planned as
                // they are taken (Plan): planned here, its skips would all be made before decoding finds that out.
                if (gap > int.MaxValue) return null;
                EndStep(export: false);
                if (runStart >= 0) read.Add((runStart, at - runStart));
                runStart = -1;
                steps.Add(new(false, (int)gap, false, 0));
            }
            if (runStart < 0) runStart = start;
            for (long left = count; left > 0;)
            {
                int take = (int)Math.Min(left, batchSize - selected);
                Room(inBatch + take);
                Masks.SetRange(mask, inBatch, take);
                inBatch += take;
                pending += take;
                selected += take;
                left -= take;
                if (selected == batchSize) EndStep(export: true);
            }
            at = start + count;
        }
        if (inBatch > 0) EndStep(export: true);
        if (runStart >= 0) read.Add((runStart, at - runStart));
        Interlocked.Increment(ref _scatteredUnits);
        return new(steps, RowRanges.Of(System.Runtime.InteropServices.CollectionsMarshal.AsSpan(read)), new Keeping([.. masks], [.. kept]));

        void Room(int bits)
        {
            int words = Masks.Words(bits);
            if (words > mask.Length) System.Array.Resize(ref mask, Math.Max(words, 2 * mask.Length));
        }

        // Ends the read step gathered (if any), and the batch when exporting: its first read step reserves its rows.
        void EndStep(bool export)
        {
            if (pending > 0)
            {
                if (first < 0) first = steps.Count;
                steps.Add(new(true, pending, export, 0));
                pending = 0;
            }
            else if (export) steps.Add(new(false, 0, true, 0));
            if (!export) return;
            steps[first] = steps[first] with { Reserve = inBatch };
            int words = Masks.Words(inBatch);
            masks.Add(mask.AsSpan(0, words).ToArray());
            kept.Add(selected);
            mask.AsSpan(0, words).Clear();
            inBatch = selected = 0;
            first = -1;
        }
    }

    /// <summary>
    /// A row group's columns decoded batch by batch: an array per column and batch, each batch's length, and the rows
    /// of each batch (runs of consecutive rows, numbered in the row group); the columns that hold only the rows a
    /// <see cref="Keeping"/> kept, and those whose arrays have their rows last to first (the batches are in the file's order). Disposing
    /// it disposes the arrays still held.
    /// </summary>
    private sealed class Decoded(IArrowArray[]?[] columns, int[] lengths, Func<(long Start, int Count)[][]> rows, bool[] filtered, bool[] turned) : IDisposable
    {
        public IArrowArray?[][] Columns { get; } = [.. columns.Select(c => (IArrowArray?[])c!)];
        public int[] Lengths { get; } = lengths;

        // (Made where they are asked for: of rows picked here and there they are as many as those.)
        private (long Start, int Count)[][]? _rows;
        public (long Start, int Count)[][] Rows => _rows ??= rows();
        public bool[] Filtered { get; } = filtered;
        public bool[] Turned { get; } = turned;
        public int Batches => Lengths.Length;

        /// <summary>Takes the array of column <paramref name="c"/> in batch <paramref name="b"/> out (the caller disposes it).</summary>
        public IArrowArray Take(int c, int b)
        {
            IArrowArray array = Columns[c][b]!;
            Columns[c][b] = null;
            return array;
        }

        public void Dispose()
        {
            foreach (IArrowArray?[] column in Columns)
            {
                for (int b = 0; b < column.Length; b++)
                {
                    column[b]?.Dispose();
                    column[b] = null;
                }
            }
        }
    }

    /// <summary>
    /// The decoded batches of the selected columns as record batches (with the row index column when asked), their
    /// rows checked by <paramref name="check"/> first when there is one (the key columns read only for it then dropped);
    /// with <paramref name="keeping"/>, of the rows it keeps (the columns not <see cref="Decoded.Filtered"/> filtered). From the end:
    /// the last batch first, the columns not <see cref="Decoded.Turned"/> turned.
    /// </summary>
    private RecordBatch[] Assemble(Decoded decoded, long firstRow, RowGroupOrderCheck? check = null, Keeping? keeping = null)
    {
        var batches = new RecordBatch[decoded.Batches];
        int made = 0;
        try
        {
            for (; made < batches.Length; made++)
            {
                int b = _options.FromEnd ? batches.Length - 1 - made : made;
                int length = keeping?.Kept[b] ?? decoded.Lengths[b];
                ulong[]? mask = length == decoded.Lengths[b] ? null : keeping!.Masks[b];
                IArrowArray[] columns = new IArrowArray[decoded.Columns.Length];
                try
                {
                    for (int c = 0; c < columns.Length; c++)
                    {
                        IArrowArray column = decoded.Take(c, b);
                        if (mask is null || decoded.Filtered[c]) columns[c] = column;
                        else
                        {
                            using (column) columns[c] = ArrowFilter.Filter(column, mask);
                        }
                        if (_options.FromEnd && !decoded.Turned[c]) columns[c] = Turned(columns[c]);
                    }
                    check?.Check(columns, 0, length, decoded.Rows[b], mask);
                }
                catch
                {
                    foreach (IArrowArray? column in columns) column?.Dispose();
                    throw;
                }
                if (_hidden > 0)
                {
                    foreach (IArrowArray column in columns.AsSpan(columns.Length - _hidden)) column.Dispose();
                    columns = columns[..^_hidden];
                }
                if (_options.RowIndexColumn is not null) columns = [RowIndex(decoded.Rows[b], firstRow, decoded.Lengths[b], mask), .. columns];
                batches[made] = new RecordBatch(Schema, columns, length);
            }
            return batches;
        }
        catch
        {
            for (int i = 0; i < made; i++) batches[i].Dispose();
            throw;
        }
    }

    /// <summary>The rows of <paramref name="array"/>, which is no one else's, last to first.</summary>
    private static IArrowArray Turned(IArrowArray array)
    {
        using (array) return ArrowReverse.Reverse(array);
    }

    /// <summary>The row index column of a batch's rows read (<paramref name="rows"/>), of those <paramref name="mask"/> keeps when given; from the end, the last first.</summary>
    private IArrowArray RowIndex((long Start, int Count)[] rows, long firstRow, int length, ulong[]? mask)
    {
        IArrowArray index = RowNumbers.Runs(rows, firstRow + _options.RowIndexOffset, length, turned: _options.FromEnd && mask is null);
        if (mask is null) return index;
        IArrowArray kept;
        using (index) kept = ArrowFilter.Filter(index, mask);
        return _options.FromEnd ? Turned(kept) : kept;
    }

    /// <summary>
    /// A row group read through the filter (<see cref="ParquetReadOptions.FilterRows"/>): the columns it reads first,
    /// the filter evaluated batch by batch; then, where tests of rows read other columns than the program, those columns
    /// for the rows it keeps, and the tests asked of them; then the selected columns for the rows kept, densely (the same
    /// batches, filtered), masked, or sparsely (only those rows, read by ranges).
    /// </summary>
    private async Task<RecordBatch[]> DecodeFilteredAsync(LateFilter late, ReadUnit unit, RowGroupOrderCheck? check, bool useAsync, bool parallel,
        CancellationToken cancellationToken)
    {
        // Rows scattered: the filter's columns read over their runs (the rows between them too), the filter's masks then
        // keeping only rows selected; the batches are those of the runs.
        ScatteredRows? scattered = Scattered(unit.Rows);
        RowRanges? ranges = scattered?.Read ?? unit.Rows;
        using Decoded predicates = await DecodeSetAsync(late.Predicates, unit.Group, ranges, useAsync, parallel, cancellationToken,
            dictionaries: late.DictionaryLeaves, plan: scattered?.Plan).ConfigureAwait(false);
        int count = predicates.Batches;
        var masks = new ulong[count][];
        var kept = new int[count];
        long read = 0;
        var arguments = new IArrowArray[late.Arguments.Length];
        for (int b = 0; b < count; b++)
        {
            int length = predicates.Lengths[b];
            read += length;
            // A field of a null struct is null in the arrays read here (a leaf's slot is null wherever a level above it is,
            // required or not), as the IR reads a field of a null struct: the field's own array is the argument.
            for (int a = 0; a < arguments.Length; a++)
                arguments[a] = ArrowProjection.Below(predicates.Columns[late.Arguments[a].Column][b]!, late.Arguments[a].Fields);
            masks[b] = new ulong[Masks.Words(length)];
            if (late.Program is { } program) kept[b] = program.Evaluate(arguments, length, masks[b]);
            else
            {
                Masks.Fill(masks[b], length, true);
                kept[b] = length;
            }
            if (scattered is not null && kept[b] > 0)
            {
                Masks.And(masks[b], scattered.Keeping.Masks[b]);
                kept[b] = Masks.Count(masks[b]);
            }
        }
        // The tests of the columns read first, each asked of the rows the program and those before it kept.
        if (late.First.Any(t => late.Tests[t].Asks))
        {
            await AskAsync(b =>
            {
                foreach (int t in late.First)
                {
                    if (kept[b] == 0) break;
                    if (!late.Tests[t].Asks) continue;
                    int[] at = late.TestArguments[t];
                    var columns = new IArrowArray[at.Length];
                    for (int k = 0; k < at.Length; k++) columns[k] = predicates.Columns[at[k]][b]!;
                    late.Tests[t].Keep(columns, predicates.Lengths[b], masks[b]);
                    kept[b] = Masks.Count(masks[b]);
                }
            }).ConfigureAwait(false);
        }
        long first = 0;
        foreach (int k in kept) first += k;
        if (first == 0) return [];
        // Where the filter keeps few of the rows it read, the tests are not asked (LateTestsFrom).
        if (parallel && _work.Max > 1 && late.Plain is { } plain && first < read * LateTestsFrom) late = plain;

        // The tests of other columns: those columns read for the rows kept so far, and each test asked of them as they lie there, the
        // rows kept alone (a column that holds others, or one read first, is filtered for it); what a test leaves out there is then
        // left out of the row group's rows.
        using Later? tested = late.Tested.Columns.Length == 0 ? null
            : await ReadLaterAsync(late.Tested, Way(late.Tested, _options.LateMaterialization, false), [.. masks.Select(static m => (ulong[])m.Clone())], [.. kept]).ConfigureAwait(false);
        ulong[][]? among = null; // per batch: of the rows kept before these tests, those they keep
        if (tested is not null)
        {
            Interlocked.Increment(ref _testedUnits);
            among = new ulong[count][];
            await AskAsync(b =>
            {
                int before = tested.Kept[b];
                among[b] = new ulong[Masks.Words(before)];
                Masks.Fill(among[b], before, true);
                List<IArrowArray> filtered = [];
                try
                {
                    foreach (int t in late.Late)
                    {
                        if (kept[b] == 0) break;
                        if (!late.Tests[t].Asks) continue;
                        int[] at = late.TestArguments[t];
                        var columns = new IArrowArray[at.Length];
                        for (int k = 0; k < at.Length; k++)
                        {
                            if (at[k] < 0 ? tested.HoldsKept(~at[k], b) : before == predicates.Lengths[b]) columns[k] = at[k] < 0 ? tested.Peek(~at[k], b) : predicates.Columns[at[k]][b]!;
                            else
                            {
                                filtered.Add(at[k] < 0 ? tested.Filter(~at[k], b) : ArrowFilter.Filter(predicates.Columns[at[k]][b]!, tested.Masks[b]));
                                columns[k] = filtered[^1];
                            }
                        }
                        late.Tests[t].Keep(columns, before, among[b]);
                        kept[b] = Masks.Count(among[b]);
                    }
                }
                finally
                {
                    foreach (IArrowArray array in filtered) array.Dispose();
                }
                // Laid back over the rows kept before: a row those tests left out is left out of the batch's.
                if (kept[b] < before)
                    MaskExpand.Bits(MemoryMarshal.AsBytes(among[b].AsSpan()), 0, masks[b], SlotMask.FromBits(MemoryMarshal.AsBytes(tested.Masks[b].AsSpan()), 0, predicates.Lengths[b]));
            }).ConfigureAwait(false);
        }
        long total = 0;
        foreach (int k in kept) total += k;
        Interlocked.Add(ref _rowsKept, total);
        if (total == 0) return [];

        LateMaterialization mode = late.Nested ? LateMaterialization.Sparse
            : Way(late.Remaining, _options.LateMaterialization, late.Tests.Any(static t => t is not ProgramTest && t.Asks));
        if (mode == LateMaterialization.Sparse)
        {
            Interlocked.Increment(ref _sparseUnits);
            // Where no selected column is read already: the selected columns over the rows kept, in batches of their own (full ones).
            if (!late.Reuses)
                return await DecodeRowsAsync(unit, Selected(predicates.Rows, masks), check, useAsync, parallel, cancellationToken).ConfigureAwait(false);
        }
        else Interlocked.Increment(ref mode == LateMaterialization.Masked ? ref _maskedUnits : ref _denseUnits);
        using Later others = await ReadLaterAsync(late.Remaining, mode, masks, kept, turned: _options.FromEnd).ConfigureAwait(false);
        List<RecordBatch> batches = [];
        try
        {
            for (int i = 0; i < count; i++)
            {
                int b = _options.FromEnd ? count - 1 - i : i;
                if (kept[b] == 0) continue;
                bool all = kept[b] == predicates.Lengths[b];
                var columns = new List<IArrowArray>(_columns.Length + 1);
                try
                {
                    // The row index first (as the schema has it).
                    if (_options.RowIndexColumn is not null) columns.Add(RowIndex(predicates.Rows[b], unit.FirstRow, predicates.Lengths[b], all ? null : masks[b]));
                    for (int c = 0; c < _columns.Length; c++)
                    {
                        // The selected columns read for the filter or a test come from their batches, the others from theirs.
                        if (late.Reuse[c] >= 0)
                        {
                            IArrowArray column = all ? predicates.Take(late.Reuse[c], b) : ArrowFilter.Filter(predicates.Columns[late.Reuse[c]][b]!, masks[b]);
                            columns.Add(_columns[c].Read.Leaf is { } own && _kept.Contains(own.LeafIndex) ? column : Undictionary(column, _columns[c].Field.DataType));
                        }
                        else if (late.ReuseTested[c] >= 0)
                        {
                            // The rows kept before the tests, of which those they kept.
                            IArrowArray column = tested!.Take(late.ReuseTested[c], b);
                            if (kept[b] == tested.Kept[b]) columns.Add(column);
                            else
                            {
                                using (column) columns.Add(ArrowFilter.Filter(column, among![b]));
                            }
                        }
                        else columns.Add(others.Take(late.RemainingIndex[c], b));
                        if (_options.FromEnd && (late.RemainingIndex[c] < 0 || !others.Turned(late.RemainingIndex[c]))) columns[^1] = Turned(columns[^1]);
                    }
                    // The rows kept, as delivered (whichever way the others were read).
                    check?.Check(columns, _options.RowIndexColumn is null ? 0 : 1, kept[b], predicates.Rows[b], all ? null : masks[b]);
                    if (_hidden > 0)
                    {
                        for (int c = columns.Count - _hidden; c < columns.Count; c++) columns[c].Dispose();
                        columns.RemoveRange(columns.Count - _hidden, _hidden);
                    }
                }
                catch
                {
                    foreach (IArrowArray column in columns) column.Dispose();
                    throw;
                }
                batches.Add(new RecordBatch(Schema, columns, kept[b]));
                // Filtered copies (and the memory they share) are independent of the batch they came from; what was taken is not there.
                for (int c = 0; c < predicates.Columns.Length; c++)
                {
                    predicates.Columns[c][b]?.Dispose();
                    predicates.Columns[c][b] = null;
                }
                tested?.Free(b);
                others.Free(b);
            }
            return [.. batches];
        }
        catch
        {
            foreach (RecordBatch batch in batches) batch.Dispose();
            throw;
        }

        // Runs an asking of every batch, the batches side by side where the row group's columns are decoded so: a test's search of
        // a row group of many rows is work for more than one thread, as it is for whoever handed it in.
        async Task AskAsync(Action<int> ask)
        {
            if (parallel && kept.Count(static k => k > 0) > 1)
            {
                await SideBySideAsync(count, null, b =>
                {
                    ask(b);
                    return [];
                }, blocking: !useAsync, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                for (int b = 0; b < count; b++) ask(b);
            }
        }

        // How a set of columns is read for the rows the masks keep now: as asked, or as chosen for them.
        LateMaterialization Way(ColumnSet set, LateMaterialization asked, bool tests) => asked != LateMaterialization.Auto ? asked
            : ReadMasked(set, tests, unit.Group, predicates.Rows, masks, read) ? LateMaterialization.Masked : LateMaterialization.Sparse;

        // The columns of a set for the rows the masks keep of the filter's batches: all rows read (densely), all read and those
        // kept appended where a column can (masked), or the rows kept read by their runs (sparsely); turned: last to first in the
        // columns that hold the rows kept alone.
        async Task<Later> ReadLaterAsync(ColumnSet set, LateMaterialization mode, ulong[][] masks, int[] kept, bool turned = false)
        {
            if (mode != LateMaterialization.Sparse)
            {
                return new(await DecodeSetAsync(set, unit.Group, ranges, useAsync, parallel, cancellationToken,
                    mode == LateMaterialization.Masked ? new Keeping(masks, kept) : null, plan: scattered?.Plan, turned: turned && mode == LateMaterialization.Masked).ConfigureAwait(false), null, masks, kept, predicates.Lengths);
            }
            long rows = 0;
            foreach (int k in kept) rows += k;
            long enough = Math.Max(2, (long)Math.Ceiling(rows * ScatteredRunsFrom));
            KeptRows sparse = Kept(predicates.Rows, masks, kept, gaps: Runs(predicates.Rows, masks, enough) >= enough);
            if (sparse.Keeping is not null) Interlocked.Increment(ref _scatteredUnits);
            // Columns with lists hold what their own steps read: beside masks, the rows kept alone, by a plan of the same batches.
            return new(await DecodeSetAsync(set, unit.Group, sparse.Read, useAsync, parallel, cancellationToken, sparse.Keeping, plan: sparse.Plan,
                nestedPlan: sparse.Keeping is not null && set.Columns.Any(static c => !c.HasEntryPerRow) ? Kept(predicates.Rows, masks, kept, gaps: false).Plan : null, turned: turned).ConfigureAwait(false),
                sparse, masks, kept, predicates.Lengths);
        }
    }

    /// <summary>
    /// Columns decoded after a filter for the rows it kept (<paramref name="masks"/> over the filter's batches of
    /// <paramref name="lengths"/> rows, <paramref name="kept"/> of each), in its batches or in those of
    /// <paramref name="sparse"/>: an array holds the rows kept alone, or the rows read, of which a mask keeps them.
    /// </summary>
    private sealed class Later(Decoded decoded, KeptRows? sparse, ulong[][] masks, int[] kept, int[] lengths) : IDisposable
    {
        /// <summary>The masks the columns were read for, over the filter's batches, and the rows each keeps.</summary>
        public ulong[][] Masks { get; } = masks;

        /// <inheritdoc cref="Masks"/>
        public int[] Kept { get; } = kept;

        private int At(int b) => sparse?.Batch[b] ?? b;

        // The mask of the rows kept over those the batch's arrays hold; null where they hold no others.
        private ulong[]? Mask(int b) => sparse is null ? Kept[b] == lengths[b] ? null : Masks[b] : decoded.Lengths[At(b)] == Kept[b] ? null : sparse.Keeping!.Masks[At(b)];

        /// <summary>Whether column <paramref name="c"/> holds in batch <paramref name="b"/> the rows kept alone.</summary>
        public bool HoldsKept(int c, int b) => decoded.Filtered[c] || Mask(b) is null;

        /// <summary>Whether column <paramref name="c"/> has the rows of its arrays last to first: then it holds the rows kept alone.</summary>
        public bool Turned(int c) => decoded.Turned[c];

        /// <summary>The array as it was decoded (its owner stays this).</summary>
        public IArrowArray Peek(int c, int b) => decoded.Columns[c][At(b)]!;

        /// <summary>The rows kept of an array that holds others too, as a new array.</summary>
        public IArrowArray Filter(int c, int b) => ArrowFilter.Filter(decoded.Columns[c][At(b)]!, Mask(b)!);

        /// <summary>The rows kept of column <paramref name="c"/> in batch <paramref name="b"/> (the caller disposes the array).</summary>
        public IArrowArray Take(int c, int b) => HoldsKept(c, b) ? decoded.Take(c, At(b)) : Filter(c, b);

        /// <summary>Frees what is left of batch <paramref name="b"/>.</summary>
        public void Free(int b)
        {
            foreach (IArrowArray?[] column in decoded.Columns)
            {
                column[At(b)]?.Dispose();
                column[At(b)] = null;
            }
        }

        public void Dispose() => decoded.Dispose();
    }

    /// <summary>Whether a chunk has dictionary-encoded pages (its other pages, if any, are read value by value).</summary>
    private static bool DictionaryEncoded(ColumnMetaData meta) =>
        meta.DictionaryPageOffset is > 0 || meta.Encodings.Any(static e => e is ParquetEncoding.PlainDictionary or ParquetEncoding.RleDictionary);

    /// <summary>Whether a chunk's pages are decompressed: into memory of ours.</summary>
    private static bool Compressed(ColumnMetaData meta) => meta.Codec != CompressionCodec.Uncompressed;

    /// <summary>
    /// The leaves of the flat columns of strings and binaries whose chunks may stay dictionaries (<see cref="ParquetReadOptions.KeepDictionaries"/>), by the names the columns
    /// are read under. None where rows are read from the end or their order is checked: those take the columns as the schema says.
    /// </summary>
    private static HashSet<int> Kept(ParquetReadOptions options, ColumnMapping[] columns) => options is { KeepDictionaries: { } kept, FromEnd: false, VerifySortingColumns: false }
        ? [.. columns.Where(c => c.Leaf is { Dictionary: false, Kind: ValueKind.Utf8 or ValueKind.Binary, ArrowType: StringViewType or BinaryViewType } && kept.Contains(c.Field.Name)).Select(static c => c.Read.Leaf!.LeafIndex)]
        : [];

    /// <summary>Whether a chunk is one of those, and has no data pages but those encoded by its dictionary, as far as the footer tells.</summary>
    private bool KeepsDictionary(int leaf, ColumnMetaData meta) => _kept.Contains(leaf) && DictionaryEncoded(meta)
        && (meta.EncodingStats is not { } pages || pages.All(static p => p.PageType == PageType.DictionaryPage || p.Encoding is ParquetEncoding.PlainDictionary or ParquetEncoding.RleDictionary));

    /// <summary>Whether a leaf's values are decimals of 64 or 128 bits.</summary>
    private static bool IsDecimal(LeafType type) => type.Kind is ValueKind.DecimalFromInt32 or ValueKind.DecimalFromInt64 or ValueKind.DecimalFromBytes && type.ArrowType is Decimal64Type or Decimal128Type;

    /// <summary>Whether a leaf's values are decimals of 64 or 128 bits, whole numbers of 32 or 64 or dates: a filter tests each entry of a small dictionary of them once.</summary>
    private static bool HasFixedEntries(LeafType type) => IsDecimal(type) || type.Kind is ValueKind.Int32 or ValueKind.Int64 && type.ArrowType is Int32Type or Int64Type or Date32Type;

    /// <summary>
    /// Whether a chunk of decimals, whole numbers or dates has a dictionary page of few entries, as its bytes in the file tell: every batch takes them all. (Values of
    /// variable length are left as they are.)
    /// </summary>
    private static bool HasSmallDictionary(SchemaNode leaf, ColumnMetaData meta) => leaf.Element.Type != ParquetType.ByteArray
        && meta.DictionaryPageOffset is > 0 and var at && meta.DataPageOffset - at is > 0 and <= SmallDictionaryBytes;

    private const int SmallDictionaryBytes = 32 << 10;

    /// <summary>A leaf decoded as a dictionary: Int32 indices over its values, strings and binaries in plain offsets.</summary>
    private static LeafType AsDictionary(LeafType type) => type with
    {
        ArrowType = new DictionaryType(Int32Type.Default, HasFixedEntries(type) ? type.ArrowType : type.Kind == ValueKind.Utf8 ? StringType.Default : BinaryType.Default, false),
        Dictionary = true,
    };

    /// <summary>
    /// A filter's column decoded as a dictionary (<see cref="LateFilter.DictionaryLeaves"/>) as the batches hold it
    /// (the values of its rows, in <paramref name="type"/>'s layout); other arrays as they are. Takes the array.
    /// </summary>
    private static IArrowArray Undictionary(IArrowArray array, IArrowType type)
    {
        if (array.Data.DataType is not DictionaryType || type is DictionaryType) return array;
        using (array)
        {
            // The entries in the batches' layout once (views over their bytes), then each row's entry taken: a 16-byte
            // view per row for views, the long values' bytes shared.
            // (A wrapper over the array's own dictionary, never disposed here: the array owns its buffers.)
            IArrowArray dictionary = ArrowArrayFactory.BuildArray(array.Data.Dictionary);
            using IArrowArray? converted = type is StringType or BinaryType or Decimal64Type or Decimal128Type or Int32Type or Int64Type or Date32Type ? null : new RelayoutConversion(type).Convert(dictionary);
            IArrowArray entries = converted ?? dictionary;
            using var rows = new NativeArray<int>(Math.Max(1, array.Length));
            ReadOnlySpan<int> indices = array.Data.Buffers[1].Span.CastTo<int>().Slice(array.Data.Offset, array.Length);
            Span<int> taken = rows.AsSpan(0, array.Length);
            indices.CopyTo(taken);
            if (array.NullCount > 0)
            {
                for (int i = 0; i < taken.Length; i++)
                {
                    if (array.IsNull(i)) taken[i] = ArrowTake.NullRow;
                }
            }
            return ArrowTake.Take(entries, taken);
        }
    }

    /// <summary>
    /// The rows a filter kept as a plan for the columns read after it, in the filter's batches: a batch ends where one of the
    /// filter's does (<see cref="Batch"/>: per batch of the filter its batch here, none (-1) where it kept no row), so the arrays
    /// decoded by it lie beside the filter's. <see cref="Read"/> are the rows the plan reads; <see cref="Keeping"/> the rows kept
    /// among them, batch by batch, where it reads others too (null: the rows kept alone).
    /// </summary>
    private sealed record KeptRows(List<Step> Plan, RowRanges Read, Keeping? Keeping, int[] Batch);

    /// <summary>
    /// The plan of the rows the masks keep of the filter's batches (<paramref name="rows"/>, as <see cref="Decoded.Rows"/>;
    /// <paramref name="kept"/> rows of each): the runs of kept rows read, the rows between them skipped, or, with
    /// <paramref name="gaps"/> (many runs for their rows, as <see cref="Scattered"/> reads them), the short gaps within a batch
    /// (<see cref="ReadGapRows"/>) read with them and masked.
    /// </summary>
    private static KeptRows Kept((long Start, int Count)[][] rows, ulong[][] masks, int[] kept, bool gaps)
    {
        // (A step for each run and one for the gap before it; of gaps read with the runs around them far fewer.)
        long runs = Runs(rows, masks, long.MaxValue);
        List<Step> steps = new((int)Math.Min(gaps ? runs / 2 : 2 * (runs + rows.Length), int.MaxValue / 4));
        List<ulong[]> read = [];
        List<int> counts = [];
        List<(long Start, long Count)> ranges = [];
        var batch = new int[rows.Length];
        long passed = 0, runStart = -1; // the row after the last one read or skipped; the first row of the range being read
        for (int b = 0; b < rows.Length; b++)
        {
            batch[b] = -1;
            if (kept[b] == 0) continue;
            batch[b] = counts.Count;
            // The rows read into the batch, those of the read step gathered, the batch's first read step.
            int inBatch = 0, pending = 0, first = -1, at = 0;
            ulong[]? mask = gaps ? new ulong[Masks.Words(kept[b])] : null; // grown as gaps are read
            foreach (var (start, count) in rows[b])
            {
                for (int i = 0; i < count;)
                {
                    int from = Masks.NextSet(masks[b], at + i, at + count);
                    if (from >= at + count) break;
                    int end = Masks.NextClear(masks[b], from, at + count);
                    long row = start + from - at, gap = row - passed;
                    // A gap read stays within the batch's row numbers (an int) with the rows it may still take.
                    if (gaps && gap > 0 && gap < ReadGapRows && inBatch > 0 && (long)inBatch + gap + kept[b] <= int.MaxValue)
                    {
                        inBatch += (int)gap;
                        pending += (int)gap;
                    }
                    else if (gap > 0)
                    {
                        EndStep();
                        if (runStart >= 0) ranges.Add((runStart, passed - runStart));
                        runStart = -1;
                        for (long skip = gap; skip > 0; skip -= int.MaxValue) steps.Add(new(false, (int)Math.Min(skip, int.MaxValue), false, 0));
                    }
                    if (runStart < 0) runStart = row;
                    if (mask is not null)
                    {
                        int words = Masks.Words(inBatch + end - from);
                        if (words > mask.Length) System.Array.Resize(ref mask, Math.Max(words, 2 * mask.Length));
                        Masks.SetRange(mask, inBatch, end - from);
                    }
                    inBatch += end - from;
                    pending += end - from;
                    passed = row + end - from;
                    i = end - at;
                }
                at += count;
            }
            // The batch ends with its last kept row, read by the step gathered; its first read step reserves its rows.
            EndStep();
            steps[^1] = steps[^1] with { Export = true };
            steps[first] = steps[first] with { Reserve = inBatch };
            if (mask is not null) read.Add(mask.Length == Masks.Words(inBatch) ? mask : mask[..Masks.Words(inBatch)]);
            counts.Add(kept[b]);

            void EndStep()
            {
                if (pending == 0) return;
                if (first < 0) first = steps.Count;
                steps.Add(new(true, pending, false, 0));
                pending = 0;
            }
        }
        if (runStart >= 0) ranges.Add((runStart, passed - runStart));
        return new(steps, RowRanges.Of(System.Runtime.InteropServices.CollectionsMarshal.AsSpan(ranges)), gaps ? new Keeping([.. read], [.. counts]) : null, batch);
    }

    /// <summary>
    /// The rows the filter kept, numbered in the row group: each batch's mask over its rows (<paramref name="rows"/>,
    /// the runs of rows of each batch, as <see cref="Decoded.Rows"/>).
    /// </summary>
    internal static RowRanges Selected((long Start, int Count)[][] rows, ulong[][] masks)
    {
        // (As many as there are: a run that goes on in the next batch is two here.)
        List<(long Start, long Count)> kept = new((int)Math.Min(Runs(rows, masks, long.MaxValue) + rows.Length, int.MaxValue / 2));
        for (int b = 0; b < rows.Length; b++)
        {
            int at = 0; // the batch's slot of the run's first row
            foreach (var (start, count) in rows[b])
            {
                for (int i = 0; i < count;)
                {
                    int first = Masks.NextSet(masks[b], at + i, at + count);
                    if (first >= at + count) break;
                    int end = Masks.NextClear(masks[b], first, at + count);
                    kept.Add((start + first - at, end - first));
                    i = end - at;
                }
                at += count;
            }
        }
        return RowRanges.Of(System.Runtime.InteropServices.CollectionsMarshal.AsSpan(kept));
    }

    /// <summary>
    /// Whether columns of a row group read after the filter are read masked rather than by ranges (<see cref="LateMaterialization.Auto"/>):
    /// by the bytes of their pages holding a kept row (<see cref="MaskedPagesFrom"/>) when every one has an offset
    /// index, else by the runs of kept rows (<see cref="MaskedRunsFrom"/>), or masked at once where a test of rows chose
    /// the rows (<paramref name="tests"/>). No column: masked (the filter's columns are reused).
    /// </summary>
    private bool ReadMasked(ColumnSet set, bool tests, int g, (long Start, int Count)[][] rows, ulong[][] masks, long read)
    {
        long keptBytes = 0, readBytes = 0;
        foreach (ReadNode leaf in set.Leaves)
        {
            if (_file.PageIndexes.Get(g, leaf.Leaf!.LeafIndex, withColumns: false) is not { } index)
            {
                // What a test of rows leaves (the keys a join has a match for) lies all over the row group, in runs of any length: no
                // page is without such a row, and ranges would read every page.
                if (tests) return true;
                long enough = (long)Math.Ceiling(read * MaskedRunsFrom);
                return Runs(rows, masks, enough) >= enough;
            }
            var (kept, all) = PageBytes(index.FirstRows, index.Sizes, rows, masks);
            keptBytes += kept;
            readBytes += all;
        }
        return keptBytes >= readBytes * MaskedPagesFrom;
    }

    /// <summary>
    /// The bytes of a chunk's pages (their first rows, ascending from 0, and sizes) holding a row kept (by the masks
    /// over the batches' <paramref name="rows"/>, as <see cref="Selected"/> reads them), and of its pages holding a row
    /// read; one pass over the pages and the masks.
    /// </summary>
    internal static (long Kept, long Read) PageBytes(long[] firstRows, int[] sizes, (long Start, int Count)[][] rows, ulong[][] masks)
    {
        long kept = 0, read = 0;
        int page = 0, lastKept = -1, lastRead = -1, pages = firstRows.Length;
        for (int b = 0; b < rows.Length; b++)
        {
            int at = 0; // the batch's slot of the run's first row
            foreach (var (start, count) in rows[b])
            {
                if (count == 0) continue;
                long end = start + count;
                while (page + 1 < pages && firstRows[page + 1] <= start) page++;
                for (int p = Math.Max(page, lastRead + 1); p < pages && firstRows[p] < end; p++)
                {
                    read += sizes[p];
                    lastRead = p;
                }
                // Each kept row found marks its page; the search goes on from the next page's first row.
                for (int slot = at; ;)
                {
                    int first = Masks.NextSet(masks[b], slot, at + count);
                    if (first >= at + count) break;
                    long row = start + first - at;
                    while (page + 1 < pages && firstRows[page + 1] <= row) page++;
                    if (page > lastKept)
                    {
                        kept += sizes[page];
                        lastKept = page;
                    }
                    if (page + 1 >= pages || firstRows[page + 1] >= end) break;
                    slot = at + (int)(firstRows[page + 1] - start);
                }
                at += count;
            }
        }
        return (kept, read);
    }

    /// <summary>
    /// The number of ranges <see cref="Selected"/> makes of the same masks (runs of kept rows, those touching across
    /// batches merged), counted up to <paramref name="enough"/> at least: a run starts at each kept row whose row before
    /// it was not kept, found a word of the mask at a time.
    /// </summary>
    internal static long Runs((long Start, int Count)[][] rows, ulong[][] masks, long enough)
    {
        long runs = 0, end = -1; // the row after the last kept row, when it ends a batch's run of rows
        for (int b = 0; b < rows.Length && runs < enough; b++)
        {
            ulong[] mask = masks[b];
            int at = 0; // the batch's slot of the run's first row
            foreach (var (start, count) in rows[b])
            {
                // The bit of the slot before, for the first slot of the run of rows: whether the row before it was kept.
                ulong before = end == start ? 1UL : 0;
                for (int from = at, stop = at + count; from < stop;)
                {
                    int bit = from & 63, take = Math.Min(64 - bit, stop - from);
                    ulong word = mask[from >> 6] >> bit;
                    if (take < 64) word &= (1UL << take) - 1;
                    runs += System.Numerics.BitOperations.PopCount(word & ~(word << 1 | before));
                    before = word >> (take - 1) & 1;
                    from += take;
                }
                if (before != 0) end = start + count;
                at += count;
            }
        }
        return runs;
    }

    /// <summary>
    /// Runs items 0 .. <paramref name="count"/>-1 side by side and returns their results by item. Blocking: as work of
    /// the reader's group, forked and joined in <paramref name="order"/> (null: by item), run by helpers of the pool
    /// while the reader's threads allow and by this thread, which does the oldest items (the oldest row groups' first,
    /// as a scheduler ran its tasks) until its own are done, its own among them, so nothing waits for a worker of the
    /// pool to be free; this thread works for the read meanwhile (a slot held already when it runs the row group for
    /// the read's window: the items it runs are not counted again). Asynchronously: as tasks on the reader's scheduler,
    /// each holding a thread of the read. Of several failing items the first one's failure is thrown, what the others
    /// made freed.
    /// </summary>
    private async Task<IArrowArray[][]> SideBySideAsync(int count, int[]? order, Func<int, IArrowArray[]> run, bool blocking, CancellationToken cancellationToken)
    {
        var results = new IArrowArray[]?[count];
        if (blocking)
        {
            using WorkBudget.Holding holding = _work.Hold();
            var work = new Work<IArrowArray[]>[count];
            for (int k = 0; k < count; k++)
            {
                int item = order?[k] ?? k;
                work[item] = _decodes.Fork(() => run(item));
            }
            for (int k = 0; k < count; k++) _decodes.Drain(work[order?[k] ?? k]);
            for (int i = 0; i < count; i++) results[i] = work[i].Failure is null ? work[i].Result : null;
            if (System.Array.Find(work, w => w.Failure is not null) is { } failed)
            {
                Free(results);
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failed.Failure!);
            }
            return results!;
        }
        var tasks = new Task<IArrowArray[]>[count];
        for (int k = 0; k < count; k++)
        {
            int item = order?[k] ?? k;
            tasks[item] = Task.Factory.StartNew(() =>
            {
                using WorkBudget.Holding holding = _work.Hold();
                return run(item);
            }, cancellationToken, TaskCreationOptions.DenyChildAttach, _schedulers.ConcurrentScheduler);
        }
        try
        {
            await Task.WhenAll(tasks).ConfigureAwait(false);
        }
        catch
        {
            for (int i = 0; i < count; i++) results[i] = tasks[i].IsCompletedSuccessfully ? tasks[i].Result : null;
            Free(results);
            Task first = System.Array.Find(tasks, t => !t.IsCompletedSuccessfully)!;
            if (first.Exception?.InnerException is { } error) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(error);
            throw new OperationCanceledException(cancellationToken);
        }
        for (int i = 0; i < count; i++) results[i] = tasks[i].Result;
        return results!;

        static void Free(IArrowArray[]?[] results)
        {
            foreach (IArrowArray[]? arrays in results)
            {
                foreach (IArrowArray array in arrays ?? []) array.Dispose();
            }
        }
    }

    /// <summary>A leaf reader done with: its pages counted (for tests and measurements), then disposed.</summary>
    private void Release(LeafReader? r)
    {
        if (r is null) return;
        Interlocked.Add(ref _pagesSkipped, r.SkippedPages);
        Interlocked.Add(ref _pagesRead, r.DataPagesRead);
        Interlocked.Add(ref _pagesReadAhead, r.PagesReadAhead);
        Interlocked.Add(ref _dictionariesLoaded, r.DictionariesLoaded);
        if (r.TookSharedDictionary) Interlocked.Increment(ref _slicesTakingDictionary);
        r.Dispose();
    }

    /// <summary>
    /// Whether the strings of the read are written past the caches (<see cref="NativeBinaryViewBuilder.WritesPastCaches"/>):
    /// when row groups decode side by side, several of this file's or the dataset's files', on more than one thread.
    /// Staged writes copy every byte twice and win only where memory bandwidth is the limit, which takes streams of
    /// strings from several row groups at once (measured on 8 and 16 threads against never: 8 row groups of long text,
    /// one column 0.75-0.82, three 0.85-0.88; one row group always slower: long text 1.30, 5 columns 1.21 with all 4
    /// threads at work, 11 columns 1.05-1.07; many row groups of short strings, and datasets, the same either way).
    /// Neither busy threads nor decodes waiting for one show it: a decode forked or queued and not yet taken looks
    /// waiting while threads are free.
    /// </summary>
    private bool PastCachesRule => _work.Max > 1 && (_shared is not null || _candidates.Length > 1);

    /// <summary>Writes the column's strings past the caches or not (<see cref="PastCachesRule"/>), as its decode starts.</summary>
    private void PastCaches(ColumnSet set, LeafReader[] readers, int column)
    {
        bool past = PastCachesRule, any = false;
        var (first, count) = set.ColumnLeaves[column];
        for (int l = first; l < first + count; l++)
        {
            if (readers[l].Builder is NativeBinaryViewBuilder views)
            {
                views.WritesPastCaches = past;
                any |= views.WritesPastCaches;
            }
        }
        Interlocked.Increment(ref _decodesStarted);
        if (any) Interlocked.Increment(ref _decodesPastCaches);
    }

    /// <summary>
    /// Decodes the columns of <paramref name="set"/> of a row group, each from its first page to its last (side by side
    /// when <paramref name="parallel"/>), batch by batch. Of several failing columns the first one's error is reported,
    /// whatever the order they ran in.
    /// </summary>
    private async Task<Decoded> DecodeColumnsAsync(ColumnSet set, int g, RowGroupChunks? chunks, IReadOnlyList<(long Start, long Count)>? ranges,
        bool parallel, CancellationToken cancellationToken, Keeping? keeping = null, bool[]? dictionaries = null, bool blocking = false,
        List<Step>? steps = null, IReadOnlyList<(long Start, long Count)>? nestedRows = null, List<Step>? nestedSteps = null, bool turned = false)
    {
        RowGroup group = _file.Thrift.RowGroups[g];
        long rows = group.NumRows;
        if (rows < 0) throw new ParquetFormatException($"Row group {g} has {rows} rows.");
        // Every column chunk holds a value (or a null) per row at least: a row count beyond them all is damage, refused
        // before anything is planned by it.
        if (group.Columns.Length > 0)
        {
            long most = group.Columns.Max(c => c.MetaData?.NumValues ?? 0);
            if (rows > most) throw new ParquetFormatException($"Row group {g} has {rows} rows, more than any of its column chunks holds values ({most}).");
        }
        IEnumerable<Step> plan = steps ?? Plan(rows, ranges);
        // Columns with lists over rows of their own (a scattered selection's, the others reading its runs): the same batches.
        IEnumerable<Step>? nestedPlan = !set.Columns.Any(static c => !c.HasEntryPerRow) ? null : nestedSteps ?? (nestedRows is not null ? Plan(rows, nestedRows) : null);
        (long Start, long Length)[] at = ChunkRanges(set, g);
        // A hold on the file's mapping for the decode of this row group (the reader may outlive a disposed file), taken
        // only when a chunk of it is read from the mapping: making and dropping a mapping is not free (measured on
        // compressed files read on many threads) and buys nothing for chunks read the ordinary way.
        long mapStart = 0;
        MappedFile? map = null;
        if (chunks is null && _memory is null && _options.MemoryMap != ParquetMemoryMap.Off && _file.Source is ILocalSource local
            && set.Leaves.Any(leaf => FromMapping(group.Columns[leaf.Leaf!.LeafIndex].MetaData!, leaf.Leaf)))
        {
            map = local.Map(out mapStart);
            if (map is not null && !map.TryAcquire()) map = null;
        }
        var readers = new LeafReader[set.Leaves.Length];
        var builders = new NativeColumnBuilder[set.Columns.Length];
        var arrays = new IArrowArray[]?[set.Columns.Length];
        Dictionary<ReadNode, LeafReader> byNode = [];
        long heaviest = 0; // the most uncompressed bytes of a chunk read here
        foreach (ReadNode leaf in set.Leaves) heaviest = Math.Max(heaviest, group.Columns[leaf.Leaf!.LeafIndex].MetaData?.TotalUncompressedSize ?? 0);
        try
        {
            bool keeps = _kept.Count > 0 && dictionaries is null && set.Leaves.Any(l => KeepsDictionary(l.Leaf!.LeafIndex, group.Columns[l.Leaf.LeafIndex].MetaData!));
            // A whole row group of many rows, its columns side by side on several threads: its columns decode in slices. (One that stays a dictionary is decoded in one piece.)
            if (!keeps && ranges is null && keeping is null && dictionaries is null && parallel && _work.Max > 1
                && await SlicesAsync(set, g, OpenLeaf, useAsync: !blocking, cancellationToken).ConfigureAwait(false) is { } slices)
                return await DecodeSlicedAsync(set, g, slices, OpenLeaf, heaviest, blocking, turned, cancellationToken).ConfigureAwait(false);

            for (int l = 0; l < set.Leaves.Length; l++)
            {
                ReadNode leaf = set.Leaves[l];
                ColumnMetaData meta = group.Columns[leaf.Leaf!.LeafIndex].MetaData!;
                // With rows skipped, a chunk with a usable offset index is read by it: pages wholly skipped are not read.
                ChunkPageIndex? index = ranges is null ? null : _file.PageIndexes.Get(g, leaf.Leaf.LeafIndex, withColumns: false);
                PageReader pages = OpenLeaf(l);
                if (index is not null) pages.UseIndex(index, at[l].Start, Needed(index, ranges!));
                bool encrypted = false;
                if (_file.Decryptor?.ForChunk(group.Columns[leaf.Leaf.LeafIndex], group.Ordinal ?? g, leaf.Leaf.LeafIndex, string.Join('.', leaf.Leaf.Path)) is { } crypto)
                {
                    pages.UseDecryption(crypto);
                    encrypted = true;
                }
                if (ranges is null) ReadAhead(pages, meta, heaviest, encrypted, blocking);
                if (keeps && KeepsDictionary(leaf.Leaf.LeafIndex, meta))
                {
                    readers[l] = new DictionaryOutputLeafReader(pages, leaf.Leaf, AsDictionary(leaf.LeafType!), meta.NumValues, deduplicate: false);
                    Interlocked.Increment(ref _keptDictionaries);
                }
                else readers[l] = dictionaries?[l] == true && (HasFixedEntries(leaf.LeafType!) ? HasSmallDictionary(leaf.Leaf, meta) : DictionaryEncoded(meta))
                    ? HasFixedEntries(leaf.LeafType!) ? LeafReaders.Create(pages, leaf.Leaf, AsDictionary(leaf.LeafType!), meta.NumValues) : new DictionaryOutputLeafReader(pages, leaf.Leaf, AsDictionary(leaf.LeafType!), meta.NumValues, deduplicate: false)
                    : LeafReaders.Create(pages, leaf.Leaf, leaf.LeafType!, meta.NumValues);
                if (dictionaries?[l] == true && readers[l].Builder is NativeDictionaryBuilder && HasFixedEntries(leaf.LeafType!)) Interlocked.Increment(ref _fixedDictionaries);
                readers[l].UncompressedBytes = meta.TotalUncompressedSize;
                readers[l].LevelsAsBits = _options.LevelsAsBits;
                readers[l].SharesPages = _options.SharePages && ranges is null && keeping is null && Compressed(meta);
                byNode[leaf] = readers[l];
            }
            foreach (ColumnMapping column in set.Columns) ConfigureLeaves(column.Read, byNode, keepLevels: !column.IsFlat, fixedSizeList: null);
            for (int c = 0; c < set.Columns.Length; c++) builders[c] = NestedAssembler.CreateBuilder(set.Columns[c].Read, byNode);
            // The columns whose leaves all append only the rows kept (as their readers are configured); the others are filtered after.
            var filtered = new bool[set.Columns.Length];
            for (int c = 0; c < filtered.Length; c++)
                filtered[c] = keeping is not null && (set.Columns[c].IsFlat ? CanKeep(readers.AsSpan(set.ColumnLeaves[c].First, set.ColumnLeaves[c].Count)) : !set.Columns[c].HasEntryPerRow && nestedPlan is not null);

            // Turned: the columns that hold the rows asked for alone (a mask over the others is of the file's order); written so where
            // every batch is reserved whole.
            bool[] turns = [.. filtered.Select(f => turned && (keeping is null || f))];
            Turning turning = ranges is null || plan is IReadOnlyCollection<Step> ? Turning.Written : Turning.Afterwards;

            if (parallel && set.Columns.Length > 1)
            {
                // Each column counted among the reader's threads while it decodes.
                IArrowArray[][] decoded = await SideBySideAsync(set.Columns.Length, null, column =>
                {
                    _shared?.DecodeStarts();
                    PastCaches(set, readers, column);
                    try
                    {
                        return DecodeColumn(set, column, readers, builders[column], byNode, PlanOf(column), rows, ranges is null, turns[column] ? turning : Turning.None,
                            filtered[column] && set.Columns[column].IsFlat ? keeping : null, cancellationToken);
                    }
                    finally
                    {
                        _shared?.DecodeEnds();
                    }
                }, blocking, cancellationToken).ConfigureAwait(false);
                decoded.CopyTo(arrays, 0);
            }
            else
            {
                _shared?.DecodeStarts();
                using WorkBudget.Holding holding = _work.Hold();
                try
                {
                    for (int c = 0; c < set.Columns.Length; c++)
                    {
                        PastCaches(set, readers, c);
                        arrays[c] = DecodeColumn(set, c, readers, builders[c], byNode, PlanOf(c), rows, ranges is null, turns[c] ? turning : Turning.None, filtered[c] && set.Columns[c].IsFlat ? keeping : null,
                            cancellationToken);
                    }
                }
                finally
                {
                    _shared?.DecodeEnds();
                }
            }

            List<int> lengths = [];
            int length = 0;
            foreach (var (read, n, export, _) in plan)
            {
                if (read) length += n;
                if (!export) continue;
                lengths.Add(length);
                length = 0;
            }
            return new Decoded(arrays, [.. lengths], () => RowsRead(plan), filtered, turns);
        }
        catch
        {
            foreach (IArrowArray[]? column in arrays) Dispose(column);
            throw;
        }
        finally
        {
            foreach (LeafReader? r in readers) Release(r);
            // A flat column's builder is its reader's: disposing twice is harmless.
            foreach (NativeColumnBuilder? builder in builders) builder?.Dispose();
            map?.Release();
        }

        // The runs of rows read into each batch, numbered in the row group.
        static (long Start, int Count)[][] RowsRead(IEnumerable<Step> plan)
        {
            List<(long Start, int Count)[]> runs = [];
            List<(long Start, int Count)> batch = [];
            long row = 0;
            foreach (var (read, n, export, _) in plan)
            {
                if (read) batch.Add((row, n));
                row += n;
                if (!export) continue;
                runs.Add([.. batch]);
                batch.Clear();
            }
            return [.. runs];
        }

        static void Dispose(IArrowArray[]? arrays)
        {
            foreach (IArrowArray array in arrays ?? []) array.Dispose();
        }

        // The pages of leaf l's chunk, read the way its bytes are at hand: fetched, in memory, from the mapping, or from the file.
        PageReader OpenLeaf(int l)
        {
            ReadNode leaf = set.Leaves[l];
            ColumnMetaData meta = group.Columns[leaf.Leaf!.LeafIndex].MetaData!;
            return chunks is not null
                ? chunks.IsWhole(l)
                    ? new PageReader(chunks.Chunk(l), meta.Codec, _options.VerifyChecksums, Buffers) { Helpers = _work }
                    : new PageReader(chunks.Pieces(l, at[l].Start), at[l].Length, meta.Codec, _options.VerifyChecksums, Buffers) { Helpers = _work }
                : _memory is { } memory
                    ? new PageReader(memory.Slice((int)at[l].Start, (int)at[l].Length), meta.Codec, _options.VerifyChecksums, Buffers) { Helpers = _work }
                    : map is not null && FromMapping(meta, leaf.Leaf)
                        ? Mapped(map.Range(mapStart + at[l].Start, (int)at[l].Length), meta)
                        : new PageReader(_file.Source, at[l].Start, at[l].Length, meta.Codec, _options.VerifyChecksums, Buffers) { Helpers = _work };
        }

        // A nested column read over its own rows holds the rows kept by its plan, not by masks.
        IEnumerable<Step> PlanOf(int c) => nestedPlan is not null && !set.Columns[c].HasEntryPerRow ? nestedPlan : plan;

        static bool CanKeep(ReadOnlySpan<LeafReader> leaves)
        {
            foreach (LeafReader r in leaves)
            {
                if (!r.CanKeep) return false;
            }
            return true;
        }
    }

    /// <summary>
    /// A chunk read whole (or a slice of it) whose pages take work besides decoding (decompressing, decrypting,
    /// checksums): helpers do it ahead, on threads the decodes leave (blocking: while no column of the read's row
    /// groups waits for a thread), within the bytes the read's pages ahead may hold (see PageReader.TopUp). Only the
    /// row group's heavy chunks, at least 4/5 the size of its largest: those the row group waits for; the others'
    /// pages, read ahead, only take threads and caches from them (measured on one row group of pyarrow's at 16
    /// threads, every chunk read ahead against the heavy ones: 5 columns 1.09 times as slow, nested 1.15; chunks of
    /// half the largest too: 5 columns 1.08; only the largest when two are as large: 2.2 times as slow as both).
    /// </summary>
    private void ReadAhead(PageReader pages, ColumnMetaData meta, long heaviest, bool encrypted, bool blocking)
    {
        if (5 * meta.TotalUncompressedSize < 4 * heaviest || meta.Codec == CompressionCodec.Uncompressed && !encrypted && !_options.VerifyChecksums) return;
        pages.UseReadAhead(_work, blocking ? _decodes : null, AheadBytes);
        if (pages.ReadsAhead) Interlocked.Increment(ref _chunksReadingAhead);
    }

    /// <summary>
    /// The rows of a slice of a row group: whole batches, at least <see cref="SliceTarget"/> rows (4 batches of the
    /// default size).
    /// </summary>
    private long SliceRows => Math.Max(1, (Math.Max(1, _options.SliceTarget) + (long)_options.BatchSize - 1) / _options.BatchSize) * _options.BatchSize;

    /// <summary>
    /// The rows a slice of a row group holds at least (see <see cref="DecodeSlicedAsync"/>): measured on row groups of
    /// a million rows at 16 threads (slices as units of the read, before the shared dictionary and reading ahead),
    /// of the time whole at 131,072 / 262,144 / 524,288 rows: nested 0.64-0.80 / 0.70-0.79 / 0.89-0.94, long text
    /// 0.69 / 0.59 / 0.87.
    /// </summary>
    internal const int SliceTarget = 262_144;

    /// <summary>
    /// The pages of each leaf of a row group of at least two slices whose columns all decode in slices; null when one
    /// cannot (it would decode whole beside the slices, and then, mostly the slowest one, wait for threads and caches
    /// the slices take: measured on pyarrow's files at 16 threads, a list column whole beside the others sliced 1.24-1.30
    /// times as slow as all whole). A flat leaf's pages come from its headers (see <see cref="PageReader.WalkDataPages"/>),
    /// else from its offset index (read now only from memory or a local file), else, a nested leaf's, from its pages'
    /// repetition levels (<see cref="CountRecordsAsync"/>, last: the dearest; from a store also where the index is not
    /// loaded). Not for encrypted files (a page's ordinal is in its modules' AAD).
    /// </summary>
    private async ValueTask<ChunkPages?[]?> SlicesAsync(ColumnSet set, int g, Func<int, PageReader> open, bool useAsync, CancellationToken cancellationToken)
    {
        RowGroup group = _file.Thrift.RowGroups[g];
        long rows = group.NumRows;
        if (rows < 2 * SliceRows || _file.Decryptor is not null || GuardedMemory.Enabled) return null;
        var pages = new ChunkPages?[set.Leaves.Length];
        List<int> indexed = [], counted = [];
        for (int l = 0; l < pages.Length; l++)
        {
            SchemaNode leaf = set.Leaves[l].Leaf!;
            if (leaf.MaxRepetition == 0)
            {
                using PageReader walk = open(l);
                pages[l] = walk.WalkDataPages(rows);
            }
            if (pages[l] is not null) continue;
            if (group.Columns[leaf.LeafIndex].OffsetIndexOffset is not null) indexed.Add(l);
            else if (leaf.MaxRepetition > 0) counted.Add(l);
            else return null;
        }
        if (indexed.Count > 0)
        {
            // Read here only from memory or a local file: from a store, an index read is a request of its own, which the
            // slices would not win back; then only the indexes loaded before (to plan the read) are used.
            if (_memory is not null || _file.Source is ILocalSource source && (source.SmallReadsAreCheap || source.TryGetMemory(out _)))
                await _file.PageIndexes.LoadAsync([.. indexed.Select(l => (g, set.Leaves[l].Leaf!.LeafIndex))], [], useAsync, cancellationToken).ConfigureAwait(false);
            (long Start, long Length)[] at = ChunkRanges(set, g);
            foreach (int l in indexed)
            {
                // A nested leaf's pages without its index loaded (from a store): counted as if it had none.
                if (_file.PageIndexes.Get(g, set.Leaves[l].Leaf!.LeafIndex, withColumns: false) is { } index) pages[l] = ChunkPages.FromIndex(index, at[l].Start);
                else if (set.Leaves[l].Leaf!.MaxRepetition > 0) counted.Add(l);
                else return null;
            }
        }
        return counted.Count == 0 || await CountRecordsAsync(set, counted, pages, rows, open, useAsync).ConfigureAwait(false) ? pages : null;
    }

    /// <summary>
    /// The pages of nested leaves without an offset index (<paramref name="leaves"/>) into <paramref name="pages"/>, from
    /// their headers, then the records starting in each page from its repetition levels alone (<see cref="NestedPageWalk"/>):
    /// pages counted side by side as items of the reader's decodes (within its threads). False when a leaf's cannot be
    /// (its whole read then reports what is wrong). Measured on pyarrow's nested files (a list column of 51 pages of
    /// 437 KiB) at 4 threads: counting 0.26 ms (Snappy), 0.40 ms (LZ4_RAW), 0.85 ms (gzip), 1.9 ms (Zstandard), 3-23 % of
    /// what slicing then saves (pages decompressed whole: 40 %); the row group 0.56-0.76 of its time whole at 4 threads,
    /// 0.62-0.92 at 16.
    /// </summary>
    private async ValueTask<bool> CountRecordsAsync(ColumnSet set, List<int> leaves, ChunkPages?[] pages, long rows, Func<int, PageReader> open, bool useAsync)
    {
        var readers = new List<PageReader>(leaves.Count);
        try
        {
            List<(NestedPageWalk Walk, int Page)> items = [];
            var walks = new NestedPageWalk[leaves.Count];
            for (int i = 0; i < leaves.Count; i++)
            {
                PageReader reader = open(leaves[i]);
                readers.Add(reader);
                if (reader.WalkNestedPages(set.Leaves[leaves[i]].Leaf!.MaxRepetition) is not { } walk) return false;
                walks[i] = walk;
                for (int p = 0; p < walk.PageCount; p++) items.Add((walk, p));
            }
            // The pages in turn over as many items as threads, each with scratch of its own.
            int count = Math.Min(items.Count, _work.Max);
            var work = new Work[count];
            using (WorkBudget.Holding holding = useAsync ? default : _work.Hold())
            {
                for (int k = 0; k < count; k++)
                {
                    int first = k;
                    work[k] = _decodes.Fork(() =>
                    {
                        using var scratch = new NestedPageWalk.Scratch();
                        for (int i = first; i < items.Count; i += count) items[i].Walk.Count(items[i].Page, scratch);
                    });
                }
                foreach (Work w in work)
                {
                    if (useAsync) await _decodes.JoinAsync(w).ConfigureAwait(false);
                    else _decodes.Drain(w);
                }
                if (System.Array.Find(work, w => w.Failure is not null) is { } failed) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failed.Failure!);
            }
            Interlocked.Add(ref _pagesCounted, items.Count);
            for (int i = 0; i < leaves.Count; i++)
            {
                if ((pages[leaves[i]] = walks[i].Pages(rows)) is null) return false;
            }
            return true;
        }
        finally
        {
            foreach (PageReader reader in readers) reader.Dispose();
        }
    }

    /// <summary>
    /// Decodes a row group's columns in slices (<paramref name="slices"/>: its leaves' pages), side by side, the
    /// heaviest columns' first (by their uncompressed bytes: the last slice to start sets when the row group ends):
    /// runs of whole batches (<see cref="SliceRows"/>), each read from the page holding its first row
    /// (the rows before it in that page skipped) to the page holding its last, its pages read ahead as a whole chunk's
    /// would, the chunk's dictionary loaded once for all its slices (<see cref="SharedDictionary"/>): by the first
    /// slice before its first page, as a whole chunk's is, and taken by another only at its first page encoded by it
    /// (writers fall back to PLAIN once a dictionary fills up: the slices after that need none). A row group's
    /// columns decoded whole wait for their slowest one, which one thread decodes from end to end; in slices, the
    /// threads share it (measured on one row group of a million rows against decoding it whole, 16 threads: one column
    /// of long text 0.56, three 0.73 (4 threads 0.40), nested 0.68-0.72 (4 threads 0.60), pyarrow's 5 columns 0.73, its
    /// 11 columns 0.86 (8 threads 0.89); Spark's and ours of many row groups 0.96-0.98). The
    /// batches are cut as decoding the columns whole would cut them; of several failing columns (or slices) the first
    /// one's error is reported.
    /// </summary>
    private async Task<Decoded> DecodeSlicedAsync(ColumnSet set, int g, ChunkPages?[] slices, Func<int, PageReader> open, long heaviest, bool blocking,
        bool turned, CancellationToken cancellationToken)
    {
        RowGroup group = _file.Thrift.RowGroups[g];
        long rows = group.NumRows, sliceRows = SliceRows;
        int count = (int)((rows + sliceRows - 1) / sliceRows);
        // The items in column order, each column's runs of slices in row order (one for a column without leaves);
        // started the heaviest columns' first. A slice that starts in the page its predecessor starts in (of the
        // column's heaviest leaf: a page of a slice's rows or more) is decoded with it, by one reader going on, instead
        // of decompressing that page again and passing over the rows before it (measured on a million rows at 16 threads:
        // pyarrow 21's files of 1 MiB pages, 11 columns, 0.87 of the time slices one by one take, 0.85 the CPU; DuckDB's
        // one page per chunk 0.86, at 4 threads 0.70, half the CPU).
        List<(int Column, int Slice, int End)> items = [];
        var bytes = new long[set.Columns.Length];
        for (int c = 0; c < set.Columns.Length; c++)
        {
            var (first, leaves) = set.ColumnLeaves[c];
            if (leaves == 0)
            {
                items.Add((c, -1, -1));
                continue;
            }
            int heavy = first;
            for (int l = first; l < first + leaves; l++)
            {
                ColumnMetaData? meta = group.Columns[set.Leaves[l].Leaf!.LeafIndex].MetaData;
                bytes[c] += meta?.TotalUncompressedSize ?? 0;
                if ((meta?.TotalCompressedSize ?? 0) > (group.Columns[set.Leaves[heavy].Leaf!.LeafIndex].MetaData?.TotalCompressedSize ?? 0)) heavy = l;
            }
            int run = 0;
            for (int k = 1; k <= count; k++)
            {
                if (k < count && _options.MergeCoarseSlices && slices[heavy]!.PageOf(k * sliceRows) == slices[heavy]!.PageOf((k - 1) * sliceRows)) continue;
                items.Add((c, run, k));
                run = k;
            }
        }
        int[] order = [.. Enumerable.Range(0, items.Count).OrderByDescending(i => bytes[items[i].Column]).ThenBy(i => i)];
        var dictionaries = new SharedDictionary?[set.Leaves.Length];
        for (int l = 0; l < slices.Length; l++)
        {
            if (slices[l] is not { DataStart: > 0 } pages) continue;
            int leaf = l;
            dictionaries[l] = new SharedDictionary(() =>
            {
                PageReader reader = open(leaf);
                reader.Limit(pages.DataStart);
                return reader;
            });
        }
        var results = new IArrowArray[]?[items.Count];
        try
        {
            // As the columns of a row group decode whole (see SideBySideAsync), the heaviest columns' items first.
            IArrowArray[][] made = await SideBySideAsync(items.Count, order, i =>
            {
                var (column, slice, end) = items[i];
                return Item(column, slice, end);
            }, blocking, cancellationToken).ConfigureAwait(false);
            made.CopyTo(results, 0);

            // Each column's batches, its slices' in order.
            var arrays = new IArrowArray[]?[set.Columns.Length];
            for (int c = 0; c < arrays.Length; c++)
                arrays[c] = [.. items.Select((item, i) => (item, i)).Where(x => x.item.Column == c).SelectMany(x => results[x.i]!)];
            System.Array.Clear(results);
            List<int> lengths = [];
            List<(long Start, int Count)[]> runs = [];
            for (long row = 0; row < rows; row += _options.BatchSize)
            {
                int n = (int)Math.Min(_options.BatchSize, rows - row);
                lengths.Add(n);
                runs.Add([(row, n)]);
            }
            return new Decoded(arrays, [.. lengths], () => [.. runs], new bool[set.Columns.Length], [.. set.Columns.Select(_ => turned)]);
        }
        finally
        {
            foreach (IArrowArray[]? result in results)
            {
                foreach (IArrowArray array in result ?? []) array.Dispose();
            }
            foreach (SharedDictionary? dictionary in dictionaries) dictionary?.Dispose();
        }

        // A column's run of slices [k, endSlice) (k -1: the column whole): its leaves' pages from the page holding the
        // run's first row, those rows before it skipped, its rows decoded batch by batch.
        IArrowArray[] Item(int c, int k, int endSlice)
        {
            _shared?.DecodeStarts();
            var (first, leaves) = set.ColumnLeaves[c];
            ColumnMapping column = set.Columns[c];
            long start = k < 0 ? 0 : k * sliceRows, end = k < 0 ? rows : Math.Min(rows, endSlice * sliceRows);
            var readers = new LeafReader[set.Leaves.Length];
            var pageReaders = new PageReader?[set.Leaves.Length];
            Dictionary<ReadNode, LeafReader> byNode = [];
            NativeColumnBuilder? builder = null;
            try
            {
                for (int l = first; l < first + leaves; l++)
                {
                    ReadNode leaf = set.Leaves[l];
                    ColumnMetaData meta = group.Columns[leaf.Leaf!.LeafIndex].MetaData!;
                    PageReader pages = pageReaders[l] = open(l);
                    long? values = meta.NumValues;
                    if (k >= 0)
                    {
                        ChunkPages chunk = slices[l]!;
                        int firstPage = chunk.PageOf(start), endPage = chunk.EndPage(end);
                        pages.UseSlice(chunk, firstPage, endPage);
                        // A flat leaf holds a value per row: the values of its slice's pages, the last slice's all those
                        // left in the chunk (checked when it ends); a nested leaf's are not known.
                        values = leaf.Leaf.MaxRepetition > 0 ? null
                            : end == rows ? meta.NumValues - chunk.FirstRows[firstPage]
                            : chunk.FirstRows[endPage - 1] + chunk.RowsOf(endPage - 1) - chunk.FirstRows[firstPage];
                    }
                    ReadAhead(pages, meta, heaviest, encrypted: false, blocking);
                    LeafReader reader = LeafReaders.Create(pages, leaf.Leaf, leaf.LeafType!, meta.NumValues);
                    readers[l] = reader;
                    reader.UncompressedBytes = meta.TotalUncompressedSize;
                    reader.LevelsAsBits = _options.LevelsAsBits;
                    reader.SharesPages = _options.SharePages && Compressed(meta);
                    if (k >= 0) reader.ReadsSlice(values, dictionaries[l], dictionaryFirst: k == 0);
                    byNode[leaf] = reader;
                }
                ConfigureLeaves(column.Read, byNode, keepLevels: !column.IsFlat, fixedSizeList: null);
                builder = NestedAssembler.CreateBuilder(column.Read, byNode);
                if (k >= 0)
                {
                    for (int l = first; l < first + leaves; l++)
                    {
                        // The rows before the slice's first in its first page passed over: and first, when that page
                        // goes on with a record, the end of it (another slice's).
                        ChunkPages chunk = slices[l]!;
                        int page = chunk.PageOf(start);
                        if (chunk.ContinuedAt(page)) readers[l].SkipContinued();
                        long skip = start - chunk.FirstRows[page];
                        if (skip > 0) readers[l].Skip((int)skip);
                    }
                }
                PastCaches(set, readers, c);
                if (k >= 0) Interlocked.Increment(ref _slicesDecoded);
                IArrowArray[] decoded = DecodeColumn(set, c, readers, builder, byNode, Plan(end - start, null), rows, finish: k < 0 || end == rows, turned ? Turning.Written : Turning.None, null, cancellationToken);
                foreach (PageReader? pages in pageReaders)
                {
                    if (k >= 0 && pages is { ReadsAhead: true }) Interlocked.Increment(ref _slicesReadingAhead);
                }
                return decoded;
            }
            finally
            {
                foreach (LeafReader? r in readers) Release(r);
                builder?.Dispose(); // a flat column's builder is its reader's: disposing twice is harmless
                _shared?.DecodeEnds();
            }
        }
    }

    /// <summary>The pages of a chunk decoded from the file's mapping (counted, for tests).</summary>
    private PageReader Mapped(ReadOnlyMemory<byte> chunk, ColumnMetaData meta)
    {
        Interlocked.Increment(ref _mappedChunks);
        return new PageReader(chunk, meta.Codec, _options.VerifyChecksums, Buffers) { Helpers = _work };
    }

    /// <summary>
    /// Whether a column chunk is decoded from the file's mapping: all of them when it is on; when automatic, the
    /// Snappy-compressed ones, those uncompressed and of a fixed-width physical type, and uncompressed short strings
    /// (<see cref="ShortPlainValues"/>; measured: the mapping pays there, and costs on uncompressed long strings and
    /// Zstandard chunks read on many threads).
    /// </summary>
    private bool FromMapping(ColumnMetaData meta, SchemaNode leaf) => _options.MemoryMap == ParquetMemoryMap.On
        || meta.Codec == CompressionCodec.Snappy
        || meta.Codec == CompressionCodec.Uncompressed && leaf.Element.Type is ParquetType.Boolean or ParquetType.Int32 or ParquetType.Int64
            or ParquetType.Int96 or ParquetType.Float or ParquetType.Double or ParquetType.FixedLenByteArray
        || meta.Codec == CompressionCodec.Uncompressed && leaf.Element.Type == ParquetType.ByteArray && ShortPlainValues(meta);

    /// <summary>The bytes per value up to which an uncompressed string chunk without a dictionary is read from a mapping.</summary>
    internal const int MappedValueBytes = 16;

    /// <summary>
    /// Whether an uncompressed BYTE_ARRAY chunk holds short values and no dictionary (≤ <see cref="MappedValueBytes"/>
    /// bytes per value, the footer's sizes): views hold them inline, so a copy of their pages is pure overhead, which a
    /// mapping saves; long values are copied into the batches anyway, and a mapping only adds its page faults
    /// (measured: 12 and 8 bytes a value 13–25 % faster mapped at 16 threads, 78 bytes 8–25 % slower).
    /// </summary>
    private static bool ShortPlainValues(ColumnMetaData meta) =>
        meta.DictionaryPageOffset is not > 0 && meta.NumValues > 0 && meta.TotalUncompressedSize <= MappedValueBytes * meta.NumValues;

    /// <summary>
    /// The rows to read and to skip, in order (<paramref name="ranges"/>, all rows when null), and where a batch ends:
    /// a batch gathers the rows read across skips until it holds the batch size, so a scattered selection still gives
    /// full batches.
    /// </summary>
    /// <remarks>
    /// The ranges are checked at once. When they make few steps for their number, the steps are made once, each read
    /// step of a batch after its first then reserving nothing (its first reserves room for the whole batch); else they
    /// are made as they are taken (enumerated once per column), so that a row count the data does not hold (a footer's,
    /// read or skipped) costs no memory before decoding finds that out.
    /// </remarks>
    private IEnumerable<Step> Plan(long rows, IReadOnlyList<(long Start, long Count)>? ranges)
    {
        // At most the steps the ranges make, counted while within the limit: the skips of a range are at most 2^32 + 1,
        // its whole batches are added once below the limit, so no sum overflows.
        long at = 0, steps = 1, limit = 4L * (ranges?.Count ?? 0) + 1024;
        bool few = ranges is not null;
        int batchSize = _options.BatchSize;
        foreach (var (start, count) in ranges ?? [(0, rows)])
        {
            if (start < at || count < 0 || start + count > rows) throw new ArgumentOutOfRangeException(nameof(ranges), "Row ranges must be ordered and inside the row group.");
            long skips = (start - at) / int.MaxValue + 1, reads = count / batchSize;
            few = few && reads <= limit && (steps += skips + reads + 2) <= limit;
            at = start + count;
        }
        if (!few) return Steps(rows, ranges, batchSize);

        Step[] plan = [.. Steps(rows, ranges, batchSize)];
        for (int i = 0, first = -1, batch = 0; i < plan.Length; i++)
        {
            if (plan[i].Read)
            {
                if (first < 0) first = i;
                else plan[i] = plan[i] with { Reserve = 0 };
                batch += plan[i].Count;
            }
            if (!plan[i].Export) continue;
            if (first >= 0) plan[first] = plan[first] with { Reserve = batch };
            first = -1;
            batch = 0;
        }
        return plan;

        static IEnumerable<Step> Steps(long rows, IReadOnlyList<(long Start, long Count)>? ranges, int batchSize)
        {
            long at = 0;
            int pending = 0; // rows read into the batch being gathered
            foreach (var (start, count) in ranges ?? [(0, rows)])
            {
                for (long skip = start - at; skip > 0; skip -= int.MaxValue) yield return new(false, (int)Math.Min(skip, int.MaxValue), false, 0);
                for (long left = count; left > 0;)
                {
                    int n = (int)Math.Min(left, batchSize - pending);
                    left -= n;
                    pending += n;
                    bool full = pending == batchSize;
                    yield return new(true, n, full, n);
                    if (full) pending = 0;
                }
                at = start + count;
            }
            if (pending > 0) yield return new(false, 0, true, 0);
        }
    }

    /// <summary>
    /// A step of a plan: <paramref name="Count"/> rows read or skipped, after room is reserved for
    /// <paramref name="Reserve"/> rows (none: reserved before), and whether a batch ends after it.
    /// </summary>
    private readonly record struct Step(bool Read, int Count, bool Export, int Reserve);

    /// <summary>How a column's rows come to lie last to first: not at all, turned once a batch is there, or written so where the column's kind can (every batch reserved whole).</summary>
    private enum Turning { None, Afterwards, Written }

    /// <summary>
    /// Decodes one column of a row group (its leaves side by side, record by record) through the whole
    /// <paramref name="plan"/>: an array per batch, each over memory of its own; with <paramref name="keeping"/>, of
    /// the rows it keeps only; <paramref name="turning"/>: each batch's rows last to first.
    /// </summary>
    private IArrowArray[] DecodeColumn(ColumnSet set, int c, LeafReader[] readers, NativeColumnBuilder builder, Dictionary<ReadNode, LeafReader> byNode,
        IEnumerable<Step> plan, long rows, bool finish, Turning turning, Keeping? keeping, CancellationToken cancellationToken)
    {
        ColumnMapping column = set.Columns[c];
        var (first, count) = set.ColumnLeaves[c];
        ReadOnlySpan<LeafReader> leaves = readers.AsSpan(first, count);
        List<IArrowArray> arrays = [];
        bool written = turning == Turning.Written && column.IsFlat && leaves is [var leaf] && leaf.TryFromEnd();
        if (written) Interlocked.Increment(ref _decodesFromEnd);
        try
        {
            int n = 0, batch = 0; // rows read into the batch, and its number
            foreach (var (read, steps, export, reserve) in plan)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (read)
                {
                    foreach (LeafReader r in leaves)
                    {
                        if (keeping is not null) r.Keep(keeping.Masks[batch], n);
                        if (reserve > 0) r.Reserve(keeping is null ? reserve : Math.Min(reserve, keeping.Kept[batch]), rows);
                        r.Read(steps);
                    }
                    n += steps;
                }
                else if (steps > 0)
                {
                    foreach (LeafReader r in leaves) r.Skip(steps);
                }
                if (!export) continue;
                try
                {
                    if (!column.IsFlat) NestedAssembler.Assemble(column.Read, builder, byNode, column.Field.Name);
                }
                catch (InvalidOperationException e)
                {
                    throw new ParquetFormatException($"Column '{column.Field.Name}': {e.Message}", e);
                }
                int expected = keeping is null ? n : keeping.Kept[batch];
                if (builder.Length != expected)
                    throw new ParquetFormatException($"Column '{column.Field.Name}' holds {builder.Length} rows of the {expected} read.");
                batch++;
                IArrowArray exported = builder.ExportArray();
                if (column.Read.ContainsVariant)
                {
                    try
                    {
                        exported = VariantReads.Finish(exported, column.Read, column.Field.Name);
                    }
                    catch
                    {
                        exported.Dispose();
                        throw;
                    }
                }
                if (turning != Turning.None && !written) exported = Turned(exported);
                arrays.Add(exported);
                foreach (LeafReader r in leaves) r.BatchExported();
                n = 0;
            }
            if (finish)
            {
                foreach (LeafReader r in leaves) r.Finish();
            }
            foreach (LeafReader r in leaves) r.ReleasePages();
            return [.. arrays];
        }
        catch
        {
            foreach (IArrowArray array in arrays) array.Dispose();
            throw;
        }
    }

    /// <summary>Tells each leaf reader its slot rules, whether to keep levels, and its fixed-size list parent.</summary>
    private static void ConfigureLeaves(ReadNode node, Dictionary<ReadNode, LeafReader> readers, bool keepLevels, ReadNode? fixedSizeList)
    {
        if (node.Kind == ReadKind.Leaf)
        {
            readers[node].Configure(node, keepLevels, fixedSizeList);
            return;
        }
        foreach (ReadNode child in node.Children) ConfigureLeaves(child, readers, keepLevels, node.Kind == ReadKind.FixedSizeList ? node : null);
    }

    /// <summary>Where the selected column chunks of a row group lie (checked: in this file, a codec this library reads).</summary>
    private (long Start, long Length)[] ChunkRanges(ColumnSet set, int g)
    {
        RowGroup group = _file.Thrift.RowGroups[g];
        var ranges = new (long Start, long Length)[set.Leaves.Length];
        for (int l = 0; l < set.Leaves.Length; l++)
        {
            SchemaNode leaf = set.Leaves[l].Leaf!;
            ColumnChunk chunk = group.Columns[leaf.LeafIndex];
            string name = string.Join('.', leaf.Path);
            if (chunk.FilePath is not null) throw new ParquetFormatException($"Column '{name}' of row group {g} is stored in another file ('{chunk.FilePath}').");
            ColumnMetaData meta = chunk.MetaData ?? throw new ParquetFormatException(
                $"Column '{name}' is encrypted with a key of its own: give it in ParquetDecryptionOptions.ColumnKeys (by its dot-separated path).");
            if (!PageCodecs.CanDecompress(meta.Codec)) throw new ParquetFormatException($"Column '{name}' is compressed with {PageCodecs.Name(meta.Codec)}, which is not supported.");
            ranges[l] = ChunkRange(meta, _file.DataEnd, name, _oldParquetMr);
        }
        return ranges;
    }

    /// <summary>
    /// Reads the selected column chunks of a row group, coalescing nearby ones into one read; where rows are skipped and
    /// a chunk has a usable offset index, only its dictionary page and the pages holding selected rows (pages closer
    /// than <see cref="ParquetReadOptions.FetchGap"/> come in the same read, unused).
    /// </summary>
    private async ValueTask<RowGroupChunks> Fetch(ColumnSet set, int g, IReadOnlyList<(long Start, long Count)>? rows, bool useAsync, CancellationToken ct)
    {
        (long Start, long Length)[] at = ChunkRanges(set, g);
        var pieces = new (long Start, long Length)[at.Length][];
        var whole = new bool[at.Length];
        for (int l = 0; l < at.Length; l++)
        {
            ChunkPageIndex? index = rows is null ? null : _file.PageIndexes.Get(g, set.Leaves[l].Leaf!.LeafIndex, withColumns: false);
            pieces[l] = index is null ? [at[l]] : Pieces(index, at[l], Needed(index, rows!));
            whole[l] = index is null;
        }
        var chunks = new RowGroupChunks(pieces, whole, _options.FetchGap, Buffers);
        try
        {
            // Each request holds a place of the dataset's gate while it runs (blocking too: entered once this unit runs).
            await chunks.ReadAsync(_file.Source, _shared?.Requests, RequestOrder, useAsync, ct).ConfigureAwait(false);
            return chunks;
        }
        catch
        {
            chunks.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Where a column chunk lies: from its dictionary page when it has one, else its first data page. Offsets
    /// below the file's magic are not trusted (some writers leave data_page_offset 0 after a dictionary page). A chunk
    /// must end before the footer (<paramref name="dataEnd"/>): one reaching into it belongs to a file cut short or
    /// to another file joined before this one.
    /// </summary>
    /// <exception cref="ParquetFormatException">The chunk lies outside the file's data.</exception>
    internal static (long Start, long Length) ChunkRange(ColumnMetaData meta, long dataEnd, string name, bool padDictionaryHeader) =>
        TryChunkRange(meta, dataEnd, padDictionaryHeader) ?? throw new ParquetFormatException(
            $"Column '{name}' gives a chunk of {meta.TotalCompressedSize} bytes at {Start(meta)}, outside the file's data (bytes 4 to {dataEnd}, "
            + "before the footer): the file is cut short or not a single Parquet file.");

    /// <inheritdoc cref="ChunkRange"/>
    /// <returns>Where the chunk lies; null when it lies outside the file's data.</returns>
    internal static (long Start, long Length)? TryChunkRange(ColumnMetaData meta, long dataEnd, bool padDictionaryHeader)
    {
        long start = Start(meta), length = meta.TotalCompressedSize;
        if (length == 0) return (0, 0);
        if (start < 4 || length < 0 || length > int.MaxValue || start > dataEnd - length) return null;
        // PARQUET-816: parquet-mr before 1.2.9 left the dictionary page header out of the chunk size; as the reference
        // readers do, read up to 100 more bytes (the page sizes then decide).
        if (padDictionaryHeader)
            length = Math.Min(length + 100, Math.Min(int.MaxValue, dataEnd - start));
        return (start, length);
    }

    // The chunk's first byte: its dictionary page's when that lies before its first data page (or that offset is no offset).
    private static long Start(ColumnMetaData meta) =>
        meta.DictionaryPageOffset is long d && d >= 4 && (d < meta.DataPageOffset || meta.DataPageOffset < 4) ? d : meta.DataPageOffset;

    /// <summary>Whether the writer is parquet-mr older than 1.2.9 (or of no stated version): see <see cref="ChunkRange"/>.</summary>
    internal static bool IsOldParquetMr(string? createdBy)
    {
        if (createdBy is null || !createdBy.StartsWith("parquet-mr", StringComparison.Ordinal)) return false;
        string[] words = createdBy.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        int at = System.Array.IndexOf(words, "version");
        if (at < 0 || at + 1 >= words.Length) return true;
        string[] parts = words[at + 1].Split('.', '-');
        int Part(int i) => i < parts.Length && int.TryParse(parts[i], System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out int n) ? n : 0;
        return (Part(0), Part(1), Part(2)).CompareTo((1, 2, 9)) < 0;
    }

    /// <summary>Which pages of a chunk hold a row of <paramref name="ranges"/> (the others are skipped whole).</summary>
    private static bool[] Needed(ChunkPageIndex index, IReadOnlyList<(long Start, long Count)> ranges)
    {
        var needed = new bool[index.PageCount];
        int r = 0;
        for (int k = 0; k < needed.Length; k++)
        {
            long start = index.FirstRows[k], end = start + index.RowsOf(k);
            while (r < ranges.Count && ranges[r].Start + ranges[r].Count <= start) r++;
            needed[k] = r < ranges.Count && ranges[r].Start < end;
        }
        return needed;
    }

    /// <summary>The bytes of a chunk to fetch: the dictionary page before the indexed pages, and each run of needed pages.</summary>
    private static (long Start, long Length)[] Pieces(ChunkPageIndex index, (long Start, long Length) chunk, bool[] needed)
    {
        List<(long Start, long Length)> pieces = [];
        if (index.Offsets[0] > chunk.Start) pieces.Add((chunk.Start, index.Offsets[0] - chunk.Start));
        for (int k = 0; k < needed.Length; k++)
        {
            if (!needed[k]) continue;
            long start = index.Offsets[k], end = start + index.Sizes[k];
            if (pieces.Count > 0 && pieces[^1].Start + pieces[^1].Length == start) pieces[^1] = (pieces[^1].Start, end - pieces[^1].Start);
            else pieces.Add((start, end - start));
        }
        return [.. pieces];
    }

    /// <summary>The bytes of a row group's column chunks: a few native buffers, each read with one ranged read.</summary>
    internal sealed class RowGroupChunks : IDisposable
    {
        private readonly CoalescedReads _reads;
        private readonly int[][] _pieces; // per leaf: its pieces' places among the ranges read
        private readonly (long Start, long Length)[] _ranges;
        private readonly bool[] _whole;

        /// <summary>
        /// Reads per leaf <paramref name="pieces"/> of its chunk (<paramref name="whole"/>: the whole chunk, in one piece),
        /// coalescing those closer than <paramref name="gap"/>.
        /// </summary>
        public RowGroupChunks((long Start, long Length)[][] pieces, bool[] whole, long gap, NativeBufferPool? pool = null)
        {
            _whole = whole;
            _ranges = [.. pieces.SelectMany(p => p)];
            _pieces = new int[pieces.Length][];
            for (int l = 0, at = 0; l < pieces.Length; l++)
            {
                _pieces[l] = [.. Enumerable.Range(at, pieces[l].Length)];
                at += pieces[l].Length;
            }
            _reads = new CoalescedReads(_ranges, gap, pool);
        }

        /// <summary>Makes the reads (see <see cref="CoalescedReads.ReadAsync"/>).</summary>
        public ValueTask ReadAsync(IRandomAccess source, RequestGate? gate, long order, bool useAsync, CancellationToken ct) =>
            _reads.ReadAsync(source, ParquetFile.EndedEarly, gate, order, useAsync, ct);

        /// <summary>Whether the leaf's chunk was fetched whole (one piece).</summary>
        public bool IsWhole(int leaf) => _whole[leaf];

        public ReadOnlyMemory<byte> Chunk(int leaf) => _reads.Memory(_pieces[leaf][0]);

        /// <summary>The leaf's pieces, each at its offset in the chunk starting at <paramref name="chunkStart"/>.</summary>
        public (long Start, ReadOnlyMemory<byte> Bytes)[] Pieces(int leaf, long chunkStart) =>
            [.. _pieces[leaf].Select(p => (_ranges[p].Start - chunkStart, _reads.Memory(p)))];

        public void Dispose() => _reads.Dispose();
    }

    // ---- driven by a dataset ---------------------------------------------------------------------------------------

    /// <summary>Plans the units (row groups with their rows) and tells how many there are.</summary>
    internal async ValueTask<int> PlanUnitsAsync(bool useAsync, CancellationToken cancellationToken) =>
        (useAsync ? await UnitsAsync(cancellationToken).ConfigureAwait(false) : Units()).Length;

    /// <summary>The uncompressed bytes of unit <paramref name="index"/>'s row group (what it holds in memory, about).</summary>
    internal long UnitBytes(int index) => GroupBytes(_planned![index]);

    /// <summary>The rows unit <paramref name="index"/> reads, before any row filter.</summary>
    internal long UnitRows(int index) => _planned![index].Selected?.RowCount ?? Math.Max(0, _file.Thrift.RowGroups[_planned[index].Group].NumRows);

    /// <summary>Decodes unit <paramref name="index"/> (its columns side by side on the scheduler when <paramref name="parallel"/>).</summary>
    internal Task<RecordBatch[]> DecodeUnitAsync(int index, bool parallel, bool useAsync, CancellationToken cancellationToken) =>
        DecodeRowGroupAsync(_planned![index], useAsync, parallel, cancellationToken);

    private volatile bool _disposed;

    /// <summary>
    /// Disposes the reader: a read going on ends at its next batch with <see cref="ObjectDisposedException"/> (the row
    /// groups it decoded ahead freed as it ends), and no read starts.
    /// </summary>
    public void Dispose()
    {
        _disposed = true;
        if (_shared is not null) return; // the dataset's threads and buffers
        _schedulers.Complete();
        Buffers.Dispose();
    }

    /// <inheritdoc/>
    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }
}
