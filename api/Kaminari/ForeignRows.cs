using System.Data.Common;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Kaminari.Inazuma;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Database;
using Kaminari.Sazanami.Data.Generated;
using Kaminari.Sql;

namespace Kaminari;

/// <summary>Rows of others as frames, and frames as what others read: the batches of Apache Arrow, the readers of databases.</summary>
internal static class ForeignRows
{
    /// <summary>The rows of a reader's current result set, from the one it stands before; without <paramref name="async"/> the task is done when it returns. The reader stays the caller's.</summary>
    public static async ValueTask<DataFrame> OfReaderAsync(DbDataReader reader, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (reader.FieldCount == 0) throw new ArgumentException("The reader has no columns: its statement gives no rows. Of a command of several statements NextResult() goes on to the next.", nameof(reader));
        DatabaseRows given = async ? await DatabaseRows.OpenAsync(reader, cancellationToken).ConfigureAwait(false) : DatabaseRows.Open(reader);
        Schema schema = Named(given.Schema);
        Dictionary<string, RowNode> guids = [];
        // (Not ArrowRowBuilder<Guid>: Native AOT would keep all that Guid has, and warn of it.)
        for (int c = 0; c < reader.FieldCount; c++)
        {
            if (reader.GetFieldType(c) == typeof(Guid)) guids.Add(schema.FieldsList[c].Name, FrameRows.Scalar<Guid>().Node);
        }
        using BatchCollector rows = new();
        await foreach (RecordBatch batch in DualMode.Enumerate(async, () => given.Batches(BatchCollector.BatchRows), () => given.BatchesAsync(BatchCollector.BatchRows, cancellationToken)).ConfigureAwait(false))
            rows.Add(new(schema, batch.Arrays, batch.Length));
        DataFrame frame = new(new HeldRows(schema, rows.Take()));
        // (They lie as .NET has them there, the UUIDs of a frame big end first.)
        if (guids.Count == 0 || Uuids.Of(frame.Rows.Table, guids) is not PlannedTable turned) return frame;
        using (frame) return await new Query(turned).CollectAsync(async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The rows of batches, which stay the caller's: shared where their memory lives as long as someone needs it, else copied.</summary>
    /// <exception cref="ArgumentException">A batch has other columns than the schema.</exception>
    /// <exception cref="NotSupportedException">A column is of a type no frame holds.</exception>
    public static DataFrame OfBatches(Schema schema, IEnumerable<RecordBatch> batches)
    {
        Schema named = Checked(schema);
        using BatchCollector rows = new();
        int place = 0;
        foreach (RecordBatch batch in batches) Add(rows, schema, named, batch, place++);
        return Framed(named, rows.Take());
    }

    /// <summary>The rows of a stream, read to its end; the stream stays the caller's.</summary>
    /// <inheritdoc cref="OfBatches"/>
    public static async Task<DataFrame> OfStreamAsync(IArrowArrayStream stream, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Schema schema = stream.Schema, named = Checked(schema);
        using BatchCollector rows = new();
        for (int place = 0; await stream.ReadNextRecordBatchAsync(cancellationToken).ConfigureAwait(false) is { } batch; place++)
        {
            using (batch) Add(rows, schema, named, batch, place);
        }
        return Framed(named, rows.Take());
    }

    /// <summary>Columns as others read them: with the UUIDs marked as Arrow marks them.</summary>
    public static Schema Marked(Schema schema) => new([.. schema.FieldsList.Select(FileColumns.Marked)], schema.Metadata);

    /// <summary>A batch of a frame as a reference of the caller's to its memory. A column that lies in another way than the schema says (texts as a dictionary) is converted, for all batches to have one type.</summary>
    public static RecordBatch Handed(Schema schema, RecordBatch batch)
    {
        IArrowArray[] columns = new IArrowArray[batch.ColumnCount];
        try
        {
            for (int c = 0; c < columns.Length; c++)
            {
                IArrowArray column = batch.Column(c);
                Field field = schema.FieldsList[c];
                columns[c] = ArrowTypes.SameType(column.Data.DataType, field.DataType) ? ArrowBatches.SliceShared(column, 0, batch.Length)
                    : ArrowWidening.TryCompile(column.Data.DataType, field.DataType, default, field.Name, out ArrowConversion? conversion, out ArrowConversionError? error) ? conversion!.Convert(column)
                    : throw new NotSupportedException($"The column '{field.Name}': {error!.Message}.");
            }
            return new(schema, columns, batch.Length);
        }
        catch
        {
            foreach (IArrowArray? column in columns) column?.Dispose();
            throw;
        }
    }

    // The columns of a frame: every name once, and none empty.
    private static Schema Checked(Schema schema)
    {
        foreach (Field field in schema.FieldsList)
        {
            if (!ArrowBatchAppender.Supports(new Schema([field], null))) throw new NotSupportedException($"The column '{field.Name}' is of the type {ArrowTypes.Describe(field.DataType)}, which no frame holds: convert it before.");
        }
        return Named(schema);
    }

    /// <summary>The columns with names a query tells apart: one given again takes <c>_1</c>, <c>_2</c>, as in SQL, and one without a name that of its place, <c>column3</c>.</summary>
    private static Schema Named(Schema schema)
    {
        HashSet<string> taken = [.. schema.FieldsList.Select(static f => f.Name)], used = [];
        return new([.. schema.FieldsList.Select((f, i) => ArrowFields.Renamed(f, Name(f.Name, i)))], schema.Metadata);

        string Name(string? given, int place)
        {
            if (!string.IsNullOrEmpty(given) && used.Add(given)) return given;
            string name = string.IsNullOrEmpty(given) ? $"column{place + 1}" : given, free = name;
            for (int n = 1; taken.Contains(free) || used.Contains(free); n++) free = $"{name}_{n}";
            used.Add(free);
            return free;
        }
    }

    private static void Add(BatchCollector rows, Schema schema, Schema named, RecordBatch batch, int place)
    {
        IReadOnlyList<Field> fields = schema.FieldsList, own = batch.Schema.FieldsList;
        if (own.Count != fields.Count) throw new ArgumentException($"Batch {place} has {own.Count} columns, and the schema {fields.Count}.", "batches");
        for (int c = 0; c < fields.Count; c++)
        {
            if (own[c].Name != fields[c].Name) throw new ArgumentException($"Column {c} of batch {place} is '{own[c].Name}', in the schema '{fields[c].Name}'.", "batches");
            if (!ArrowTypes.SameType(batch.Column(c).Data.DataType, fields[c].DataType))
                throw new ArgumentException($"The column '{fields[c].Name}' of batch {place} is of the type {ArrowTypes.Describe(batch.Column(c).Data.DataType)}, in the schema of {ArrowTypes.Describe(fields[c].DataType)}.", "batches");
        }
        if (batch.Length == 0) return;
        if (batch.Arrays.All(static a => ArrowBatches.HoldsItsMemory(a.Data))) rows.Add(ArrowBatches.SliceShared(named, [.. batch.Arrays], 0, batch.Length));
        else Copy(0, batch.Length);

        // (In parts where a column has more bytes than one array takes.)
        void Copy(int start, int count)
        {
            using ArrowBatchAppender copy = new(named);
            if (copy.TryAppend(batch, start, count)) rows.Add(copy.Take());
            else if (count == 1) throw new NotSupportedException($"Row {start} of batch {place} is too large to be copied.");
            else
            {
                Copy(start, count / 2);
                Copy(start + count / 2, count - count / 2);
            }
        }
    }

    // (A column said to have no null that has one is one that may.)
    private static DataFrame Framed(Schema schema, RecordBatch[] batches) =>
        new(new HeldRows(new([.. schema.FieldsList.Select((f, c) => f.IsNullable || batches.All(b => ArrowNulls.Count(b.Column(c)) == 0) ? f : new Field(f.Name, f.DataType, true, f.Metadata))], schema.Metadata), batches));
}

/// <summary>The batches of a frame or of a run for others, each a reference more to its memory, all with the same columns.</summary>
/// <param name="schema">The rows' columns.</param>
/// <param name="batches">The rows, disposed with this.</param>
internal sealed class HandedStream(Schema schema, IBatchStream batches) : IBatchStream
{
    public Schema Schema { get; } = ForeignRows.Marked(schema);

    public async ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => Handed(await batches.ReadNextRecordBatchAsync(cancellationToken).ConfigureAwait(false));

    public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default) => Handed(batches.ReadNextRecordBatch(cancellationToken));

    private RecordBatch? Handed(RecordBatch? batch)
    {
        using (batch) return batch is null ? null : ForeignRows.Handed(Schema, batch);
    }

    public void Dispose() => batches.Dispose();
}
