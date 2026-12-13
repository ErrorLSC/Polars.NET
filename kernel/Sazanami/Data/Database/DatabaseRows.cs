using System.Data;
using System.Data.Common;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Data.Building;

namespace Kaminari.Sazanami.Data.Database;

/// <summary>
/// The rows of an ADO.NET reader as record batches of one <see cref="Schema"/>, known before the first batch. It is the
/// provider's, except for SQLite, whose column types come from the first rows (<see cref="SqliteValues"/>): those are read
/// when this is made, and given first.
/// </summary>
internal sealed class DatabaseRows
{
    private readonly IDataReader _reader;
    private readonly List<object?[]> _ahead;
    private readonly bool[]? _settled; // SQLite's columns alone: whether something gave them a type

    private DatabaseRows(IDataReader reader, Schema schema, List<object?[]> ahead, bool[]? settled) =>
        (_reader, Schema, _ahead, _settled) = (reader, schema, ahead, settled);

    public Schema Schema { get; }

    /// <summary>The rows of <paramref name="reader"/>; <paramref name="known"/> is the schema an earlier reader of the same query gave, to be kept to.</summary>
    public static DatabaseRows Open(IDataReader reader, Schema? known = null)
    {
        Schema declared = ArrowTypeResolver.GetSchemaFromDataReader(reader);
        if (!SqliteValues.Gives(reader)) return new(reader, declared, [], null);
        if (known is not null) return Kept(reader, known);

        List<object?[]> ahead = [];
        while (ahead.Count < SqliteValues.LookAhead && reader.Read()) ahead.Add(Row(reader));
        return Settled(reader, declared, ahead);
    }

    public static async ValueTask<DatabaseRows> OpenAsync(DbDataReader reader, CancellationToken cancellationToken)
    {
        Schema declared = ArrowTypeResolver.GetSchemaFromDataReader(reader);
        if (!SqliteValues.Gives(reader)) return new(reader, declared, [], null);

        List<object?[]> ahead = [];
        while (ahead.Count < SqliteValues.LookAhead && await reader.ReadAsync(cancellationToken).ConfigureAwait(false)) ahead.Add(Row(reader));
        return Settled(reader, declared, ahead);
    }

    private static DatabaseRows Kept(IDataReader reader, Schema known)
    {
        var settled = new bool[known.FieldsList.Count];
        System.Array.Fill(settled, true);
        return new(reader, known, [], settled);
    }

    private static DatabaseRows Settled(IDataReader reader, Schema declared, List<object?[]> ahead)
    {
        var settled = new bool[declared.FieldsList.Count];
        var fields = new Field[settled.Length];
        for (int i = 0; i < fields.Length; i++)
        {
            Field field = declared.FieldsList[i];
            // Without a value or a declared type, the provider says blob.
            settled[i] = field.DataType is not Apache.Arrow.Types.BinaryViewType || ahead.Exists(row => row[i] is not null);
            fields[i] = new Field(field.Name, SqliteValues.TypeOf(field.Name, i, ahead, field.DataType), nullable: true);
        }
        return new(reader, new Schema(fields, null), ahead, settled);
    }

    private static object?[] Row(IDataReader reader)
    {
        var values = new object?[reader.FieldCount];
        for (int i = 0; i < values.Length; i++) values[i] = reader.IsDBNull(i) ? null : reader.GetValue(i);
        return values;
    }

    /// <summary>The rows, <paramref name="batchSize"/> to a batch (the last one the rest). To be enumerated once.</summary>
    public IEnumerable<RecordBatch> Batches(int batchSize)
    {
        ColumnBuilder[] builders = Builders(batchSize, _reader is DbDataReader);
        int rows = 0;
        foreach (object?[] row in _ahead)
        {
            for (int i = 0; i < builders.Length; i++) builders[i].AddObject(row[i]);
            if (++rows < batchSize) continue;
            yield return Batch(builders, rows);
            rows = 0;
        }
        _ahead.Clear();

        while (_reader.Read())
        {
            AddRow(builders, _reader);
            if (++rows < batchSize) continue;
            yield return Batch(builders, rows);
            rows = 0;
        }
        if (rows > 0) yield return Batch(builders, rows);
    }

    /// <inheritdoc cref="Batches"/>
    public async IAsyncEnumerable<RecordBatch> BatchesAsync(int batchSize, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var reader = (DbDataReader)_reader;
        ColumnBuilder[] builders = Builders(batchSize, isDbReader: true);
        int rows = 0;
        foreach (object?[] row in _ahead)
        {
            for (int i = 0; i < builders.Length; i++) builders[i].AddObject(row[i]);
            if (++rows < batchSize) continue;
            yield return Batch(builders, rows);
            rows = 0;
        }
        _ahead.Clear();

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            cancellationToken.ThrowIfCancellationRequested();
            AddRow(builders, reader);
            if (++rows < batchSize) continue;
            yield return Batch(builders, rows);
            rows = 0;
        }
        if (rows > 0) yield return Batch(builders, rows);
    }

    private ColumnBuilder[] Builders(int batchSize, bool isDbReader)
    {
        IReadOnlyList<Field> fields = Schema.FieldsList;
        if (fields.Count != _reader.FieldCount)
            throw new InvalidOperationException($"Schema mismatch! Reader has {_reader.FieldCount} fields, but Schema has {fields.Count} fields.");

        var builders = new ColumnBuilder[fields.Count];
        for (int i = 0; i < builders.Length; i++)
        {
            Field field = fields[i];
            if (_settled is null)
            {
                builders[i] = ColumnBuilderFactory.Create(field, _reader.GetFieldType(i), isDbReader, batchSize);
                continue;
            }
            Type type = ArrowTypeResolver.GetNetTypeFromArrowType(field.DataType);
            builders[i] = new SqliteColumnBuilder(ColumnBuilderFactory.Create(field, type, isDbReader, batchSize), field.Name, field.DataType, _settled[i]);
        }
        return builders;
    }

    /// <summary>The reader's row; a value the provider cannot give as its column's type fails with the column's name, which it leaves out.</summary>
    private void AddRow(ColumnBuilder[] builders, IDataReader reader)
    {
        int i = 0;
        try
        {
            for (; i < builders.Length; i++) builders[i].Add(reader, i);
        }
        catch (InvalidCastException e) { throw new InvalidCastException(Named(e), e); }
        catch (FormatException e) { throw new FormatException(Named(e), e); }

        string Named(Exception e) => $"Column '{Schema.FieldsList[i].Name}', read as {Schema.FieldsList[i].DataType.Name}: {e.Message}";
    }

    private RecordBatch Batch(ColumnBuilder[] builders, int length)
    {
        var arrays = new IArrowArray[builders.Length];
        for (int i = 0; i < builders.Length; i++) arrays[i] = builders[i].Build();
        return new RecordBatch(Schema, arrays, length);
    }
}
