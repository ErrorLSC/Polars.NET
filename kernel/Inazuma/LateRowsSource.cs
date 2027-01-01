using System.Runtime.InteropServices;
using Apache.Arrow;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Rows;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma;

/// <summary>A table of many rows that finds some of them again by their numbers.</summary>
internal interface INumberedRows : IBatchSource
{
    /// <summary>How many pieces its rows are decoded in: a row picked costs up to one of them of each column. 0: it does not find them again, or that is not known.</summary>
    long Pieces { get; }

    /// <summary>The same table with a column more, of this name, behind the others: the numbers of the rows, 64 bits wide.</summary>
    IBatchSource Numbered(string name);

    /// <summary>The table of the rows of these numbers alone, in their order.</summary>
    IBatchSource Picked(RowRanges rows);
}

/// <summary>
/// The rows of <paramref name="source"/> whose numbers a query gives, in its order: it is run first, whole, and what is read of the table's columns is
/// then read of these rows alone. For a few rows: they are held.
/// </summary>
/// <param name="which">The query: one column, of the numbers, each once.</param>
/// <param name="source">The table.</param>
/// <param name="most">The most rows the query gives.</param>
internal sealed class LateRowsSource(CompiledQuery which, INumberedRows source, long most) : IBatchSource, ISourceStatistics
{
    public string Name => source.Name;

    public LogicalSchema Schema => source.Schema;

    public string Kind => source.Kind;

    public IEnumerable<(string Heading, string Plan)> Plans => [("for the rows found first by", which.Explain())];

    public FSharpOption<long>? EstimatedRows => FSharpOption<long>.Some(most);

    public bool ReadsFields => source.ReadsFields;

    public IBatchStream Open(IReadOnlyList<int> columns) => Open(new SourceRead(columns));

    public IBatchStream Open(SourceRead read) => new Picking(which, source, new SourceRead(read.Columns, Threads: read.Threads) { Fields = read.Fields });

    private sealed class Picking(CompiledQuery which, INumberedRows source, SourceRead read) : IBatchStream
    {
        private bool _done;

        // (What it says of the columns, but for a struct read by some of its fields, is what the table says of them: asked of a read of no rows.)
        public Schema Schema
        {
            get
            {
                if (field is not null) return field;
                using IBatchStream none = source.Picked(RowRanges.Empty).Open(read);
                return field = none.Schema;
            }
        }

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default) => DualMode.Sync(ReadAsync(async: false, cancellationToken));

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => ReadAsync(async: true, cancellationToken);

        private async ValueTask<RecordBatch?> ReadAsync(bool async, CancellationToken cancellationToken)
        {
            if (_done) return null;
            _done = true;
            List<long> numbers = [];
            using (IBatchStream found = which.Execute())
            {
                while (await found.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
                {
                    using (batch) numbers.AddRange(((Int64Array)batch.Column(0)).Values);
                }
            }
            if (numbers.Count == 0) return null;
            // Read as they lie in the table, then put in the order asked for: where each of that order stands among those read.
            int[] order = [.. Enumerable.Range(0, numbers.Count)];
            CollectionsMarshal.AsSpan(numbers).Sort(order.AsSpan());
            var places = new int[order.Length];
            for (int at = 0; at < order.Length; at++) places[order[at]] = at;

            using IBatchStream rows = source.Picked(RowRanges.FromIndices(CollectionsMarshal.AsSpan(numbers))).Open(read);
            // (Dictionaries are each batch's own: the rows are put together by their values.)
            using BlockAppender all = new(new Schema([.. rows.Schema.FieldsList.Select(static f => new Field(f.Name, ValueTypes.AsViews(ValueTypes.ValueType(f.DataType)), f.IsNullable, f.Metadata))], null));
            while (await rows.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
            {
                using (batch) all.Append(batch);
            }
            using RecordBatch together = all.Take();
            return ArrowTake.Take(together, places, shareViewData: false);
        }

        public void Dispose() => _done = true;
    }
}
