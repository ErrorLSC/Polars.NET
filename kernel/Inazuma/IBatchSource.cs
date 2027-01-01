using Kaminari.Samidare.IR;

namespace Kaminari.Inazuma;

/// <summary>A table the engine reads: a source of Arrow record batches, opened once per run of a query.</summary>
internal interface IBatchSource : ILogicalTableSource
{
    /// <summary>
    /// The rows, in order, as batches of the columns <paramref name="columns"/> alone (ordinals in the source's schema,
    /// in this order; possibly none, the batches then giving only their lengths). The caller disposes the batches and
    /// the stream, a batch perhaps after others were read and the stream was closed.
    /// </summary>
    IBatchStream Open(IReadOnlyList<int> columns);

    /// <summary>
    /// The same, of the rows a filter keeps: a source that applies none gives all. A source that says the order of its rows
    /// (<see cref="ISourceOrdering"/>) checks it here where the read asks (<see cref="SourceRead.InOrder"/>).
    /// </summary>
    IBatchStream Open(SourceRead read) => Open(read.Columns);

    /// <summary>
    /// Whether <see cref="Open(SourceRead)"/> with this filter, over the source's columns, gives the rows alone for which it is true: nobody
    /// else then looks at it. Asked for each part of a filter, and again as a query runs, for what it learned of the keys it looks for.
    /// </summary>
    bool Filters(ScalarExpr filter) => false;

    /// <summary>
    /// Whether it reads of a struct column the fields alone that are asked for (<see cref="SourceRead.Fields"/>), at less cost than the whole.
    /// </summary>
    bool ReadsFields => false;

    /// <summary>
    /// Whether <see cref="Open(SourceRead)"/> gives the rows from the last to the first where a read asks for them so (<see cref="SourceRead.FromEnd"/>),
    /// at about the cost of the rows it then gives.
    /// </summary>
    bool ReadsFromEnd => false;

    /// <summary>
    /// How many of the first <paramref name="rows"/> rows a read gives, from the source's end or its start, it can pass over instead at less cost
    /// (<see cref="SourceRead.SkipRows"/>): none, all of them, or as many as it has in whole batches.
    /// </summary>
    long Skips(long rows, bool fromEnd) => 0;

    /// <summary>What it is, for a text of a plan: a format's name, <c>memory</c>.</summary>
    string Kind => "memory";

    /// <summary>The plans its rows are made by, each beneath a line that says what of them (<see cref="CompiledQuery.Explain"/>).</summary>
    IEnumerable<(string Heading, string Plan)> Plans => [];

    /// <summary>
    /// How many rows a read without a filter gives, to the row, where that is known without reading for it (an estimate is
    /// <see cref="ISourceStatistics.EstimatedRows"/>'s to give); else null.
    /// </summary>
    long? ExactRows => null;

    /// <summary>
    /// Whether the order it says is to be checked by whoever leans on it (<see cref="DeclaredOrder.Check"/>): a join that merges its rows by
    /// that order, or a grouping done as its rows come, then checks them too, as it reads them. A source that is trusted is never checked.
    /// </summary>
    bool ChecksOrder => false;

    /// <summary>
    /// Keeps the table's memory for a run of a query, from its start until what this gives is disposed, whoever lets go of the table meanwhile; null where there is nothing to keep.
    /// </summary>
    /// <exception cref="ObjectDisposedException">The table was let go of already.</exception>
    IDisposable? Hold() => null;

    /// <summary>The name its one column has for whoever reads the rows by name, where queries know it as another (<c>value</c>, of rows that are one value each); null where it has none but its own.</summary>
    string? ValueName => null;
}

/// <summary>A table that can give decimals of 128 bits in 64, where a read asks for them so (<see cref="SourceRead.NarrowDecimals"/>).</summary>
internal interface INarrowDecimals : IBatchSource
{
    /// <summary>
    /// Whether it gives the column of this ordinal, one of decimals of at most 18 digits, as Arrow's decimals of 64 bits too, with the digits and the places its schema says, at no
    /// more cost than in 128. A value with more digits than that fails the read either way.
    /// </summary>
    bool GivesNarrow(int column);
}

/// <summary>What a table makes of the order its rows are declared to come in (a file's footer, or its caller, says so).</summary>
internal enum DeclaredOrder
{
    /// <summary>
    /// The table says the order (<see cref="ISourceOrdering"/>) and nothing checks it, as readers of such declarations do: a plan that leans
    /// on it reads at no cost of a check, and where the rows do not come as declared its result is wrong without a word (rows not in the
    /// order asked for; matches that a join merging by that order misses; a group given more than once by a grouping done as the rows come). The default,
    /// and the engine leans on it wherever it can without the plan asking (<see cref="EngineOptions.Merge"/>, <see cref="EngineOptions.Group"/>): a table whose declaration may be wrong is given with <see cref="Check"/> or <see cref="Ignore"/>.
    /// </summary>
    Trust,

    /// <summary>
    /// The table says the order, and a read for a plan that leans on it checks it: rows that do not come so fail the query, naming the row.
    /// </summary>
    Check,

    /// <summary>The table says no order: its rows are sorted wherever a plan asks for one. The way to read a table whose declaration is wrong.</summary>
    Ignore,
}

/// <summary>What a run reads of a source.</summary>
/// <param name="Columns">The columns, as in <see cref="IBatchSource.Open(IReadOnlyList{int})"/>.</param>
/// <param name="Filter">Which rows are asked for: only parts <see cref="IBatchSource.Filters"/> said yes to; null for all.</param>
/// <param name="Threads">The threads the query runs on.</param>
internal sealed record SourceRead(IReadOnlyList<int> Columns, ScalarExpr? Filter = null, int Threads = 1)
{
    /// <summary>
    /// For each of <see cref="Columns"/> the fields read of the struct it holds, each a path of names from the column down: the column is then
    /// given as structs of these fields alone, in their order; null for a column read whole. Asked only of a source that says it can (<see cref="IBatchSource.ReadsFields"/>).
    /// </summary>
    public IReadOnlyList<string[][]?>? Fields { get; init; }

    /// <summary>Tests of the rows needed that a source may apply too, each over columns of its own by name.</summary>
    public IReadOnlyList<Kaminari.Sazanami.Filters.IRowTest> Tests { get; init; } = [];

    /// <summary>
    /// Whether the query leans on the order the source says its rows come in (<see cref="ISourceOrdering"/>): a Sort was left out for it, a join merges its sides by it, or groups are made as its rows come.
    /// A source that checks what it says (<see cref="DeclaredOrder.Check"/>) then does so as it reads, the rows it gives and those it reads
    /// to give them, and fails the read, naming the row, before it gives a row that another one it gives later sorts before (so the first
    /// rows are the first, where a limit stops the read); one that is trusted reads as ever. A source that says an order takes this in
    /// <see cref="IBatchSource.Open(SourceRead)"/>.
    /// </summary>
    public bool InOrder { get; init; }

    /// <summary>
    /// Rows passed over: that many of the first the read would give, before <see cref="MostRows"/> are counted. As many as the source says it
    /// can (<see cref="IBatchSource.Skips"/>), without a filter and tests, and not where it is to check the order it says: which rows are the first ones all of
    /// them then tell.
    /// </summary>
    public long SkipRows { get; init; }

    /// <summary>
    /// The most rows, of those the filter keeps, that anybody looks at: a limit takes the first of them and the read is closed. A source that
    /// knows it need not read ahead for others; one that gives more is not wrong. Null: all of them are asked for.
    /// </summary>
    public long? MostRows { get; init; }

    /// <summary>Whether the read may be closed long before its end, no one knows when: a limit counts what is left of the rows further on. Little is then best read ahead at first.</summary>
    public bool MayEnd { get; init; }

    /// <summary>
    /// For each of <see cref="Columns"/> whether its strings are best given as dictionaries where the source has them so: functions read them, which compute
    /// each entry once. Null: none.
    /// </summary>
    public bool[]? Dictionaries { get; init; }

    /// <summary>
    /// For each of <see cref="Columns"/> whether its decimals are given in 64 bits; asked only of a source that says it can (<see cref="INarrowDecimals.GivesNarrow"/>). Its
    /// filter and its tests are of the column as the schema has it all the same. Null: none.
    /// </summary>
    public bool[]? NarrowDecimals { get; init; }

    /// <summary>
    /// Whether the rows are asked for from the last to the first, of all batches and in each: <see cref="MostRows"/> are then the last ones.
    /// Asked only of a source that says it can (<see cref="IBatchSource.ReadsFromEnd"/>). An order checked (<see cref="InOrder"/>) is the
    /// one the source says, though the rows come the other way round.
    /// </summary>
    public bool FromEnd { get; init; }
}
