using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Excel;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Files;

/// <summary>
/// One sheet of a workbook as a table. Each read opens the workbook anew and goes through the sheet from its first row, taking the columns asked for; a sheet
/// tells nothing of its values beforehand, so no filter spares it anything. A row is one where any column has a value, whichever are read.
/// </summary>
/// <param name="name">The table's name.</param>
/// <param name="path">The workbook's file.</param>
/// <param name="options">How its sheet is read.</param>
/// <param name="sheet">The columns the sheet had as the table was made, in the types they are read in.</param>
/// <param name="columns">Those of them that are the table's, under its names; null for all as they are.</param>
/// <param name="rows">About how many rows there are; null where the file does not say.</param>
internal sealed class ExcelBatchSource(string name, string path, ExcelReadOptions options, Schema sheet, IReadOnlyList<TableColumn>? columns, long? rows)
    : DatasetBatchSource(name, sheet, columns, options: null), ISourceStatistics
{
    public override string Kind => "Excel";

    private readonly Schema _sheet = sheet;
    private readonly bool _ofMembers = columns is not null;

    public FSharpOption<long>? EstimatedRows => rows is { } about ? FSharpOption<long>.Some(about) : null;

    protected override IDatasetBatchReader OpenReader(DatasetRead read)
    {
        ExcelReadOptions asked = options with { RowsOfAllColumns = true };
        // (A limit closes the read after its rows: no more are made ready.)
        if (read.Read.MostRows is { } most) asked = asked with { BatchSize = (int)Math.Clamp(most, 1, options.BatchSize) };
        // Where rows are only counted, any column will do, its values not looked at.
        if (read.Columns.Count == 0 && _sheet.FieldsList is [var any, ..])
        {
            return new SheetBatches(path, asked with { Columns = [any.Name], ColumnIndices = null, Members = null, SchemaOverrides = new Dictionary<string, IArrowType> { [any.Name] = NullType.Default } },
                new([new Field(any.Name, NullType.Default, true)], null));
        }
        // (Without a choice of columns a value beside them all fails the read, as one that is lost: where every column is asked for, that is to be told.)
        if (_ofMembers || read.Columns.Count < _sheet.FieldsList.Count) asked = asked with { Columns = read.Columns, ColumnIndices = null };
        return new SheetBatches(path, asked, new([.. _sheet.FieldsList.Where(f => read.Columns.Contains(f.Name))], null));
    }

    // The workbook is opened as its first rows are asked for, by the thread that asks.
    private sealed class SheetBatches(string path, ExcelReadOptions options, Schema schema) : IDatasetBatchReader
    {
        public Schema Schema => schema;

        public bool FiltersExactly => false;

        public IEnumerable<RecordBatch> ReadBatches()
        {
            using ExcelReader reader = ExcelReader.Open(path, options);
            Check(reader);
            foreach (RecordBatch batch in reader.ReadBatches()) yield return batch;
        }

        public async IAsyncEnumerable<RecordBatch> ReadBatchesAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            using ExcelReader reader = await ExcelReader.OpenAsync(path, options, cancellationToken).ConfigureAwait(false);
            Check(reader);
            await foreach (RecordBatch batch in reader.ReadBatchesAsync(cancellationToken).ConfigureAwait(false)) yield return batch;
        }

        // (The batches are given as of the types the query was planned with.)
        private void Check(ExcelReader reader)
        {
            foreach (var (now, then) in reader.Schema.FieldsList.Zip(schema.FieldsList))
            {
                if (now.Name != then.Name || !ArrowTypes.SameType(now.DataType, then.DataType))
                    throw new InvalidOperationException($"The sheet '{reader.Sheet.Name}' of '{path}' was changed after the query was made: its column '{then.Name}' held {ArrowTypes.Describe(then.DataType)}, and there is now '{now.Name}' of {ArrowTypes.Describe(now.DataType)}. Make the query anew.");
            }
        }

        // (Who enumerates the batches closes the workbook.)
        public void Dispose() { }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
