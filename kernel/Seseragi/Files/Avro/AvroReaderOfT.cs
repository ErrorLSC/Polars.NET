using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using Apache.Arrow;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Avro;

/// <summary>
/// Reads the records of an Avro object container file as rows of <typeparamref name="T"/> (records, classes, structs, F#
/// records and tuples, mapped by member name as <c>DataFrame.Rows&lt;T&gt;()</c> maps them; a column matched ignoring case
/// when none matches exactly): only the columns
/// <typeparamref name="T"/> has are decoded, and <c>where</c> filters the rows as they are decoded when it lowers to the
/// reader's filter (<see cref="FiltersExactly"/>), else it is applied to the rows. The file is read front to back: its rows
/// can be read once.
/// </summary>
/// <remarks>
/// The options apply as they do to <see cref="AvroReader"/>: <see cref="AvroReadOptions.ReaderSchema"/> and
/// <see cref="AvroReadOptions.FieldMatching"/> decide the columns <typeparamref name="T"/> is matched against,
/// <see cref="AvroReadOptions.MaxRows"/> counts the rows delivered, <see cref="AvroReadOptions.Columns"/> narrows the
/// columns read (those of <typeparamref name="T"/> it leaves out stay at their defaults).
/// </remarks>
public sealed class AvroReader<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T> : IDisposable, IAsyncDisposable
{
    private readonly AvroReader _reader;
    private readonly TypedRows<T> _rows;
    private bool _read;

    private AvroReader(AvroReader reader, TypedPlan<T> plan, int parallelism)
    {
        _reader = reader;
        FiltersExactly = plan.Exact ?? reader.FiltersExactly;
        _rows = new TypedRows<T>(reader.ReadBatches, reader.ReadBatchesAsync, plan.Client, plan.ClientMaxRows, parallelism);
    }

    /// <summary>Opens the Avro file at <paramref name="path"/> and reads its header.</summary>
    /// <exception cref="AvroFormatException">The file is not an Avro object container file, or its header is damaged.</exception>
    /// <exception cref="ArgumentException">A member of <typeparamref name="T"/> names no column of the file (or the options are not valid).</exception>
    public static AvroReader<T> Open(string path, Expression<Func<T, bool>>? where = null, AvroReadOptions? options = null) =>
        Sync(OpenCoreAsync(AvroReader.OpenPath(path), where, (options ?? new()) with { LeaveOpen = false }, false, default));

    /// <summary>Opens an Avro stream (from its position) and reads its header; the stream is disposed with the reader unless <see cref="AvroReadOptions.LeaveOpen"/>.</summary>
    /// <inheritdoc cref="Open(string, Expression{Func{T, bool}}?, AvroReadOptions?)" path="/exception"/>
    public static AvroReader<T> Open(Stream stream, Expression<Func<T, bool>>? where = null, AvroReadOptions? options = null) =>
        Sync(OpenCoreAsync(stream ?? throw new ArgumentNullException(nameof(stream)), where, options ?? new(), false, default));

    /// <summary>Opens an Avro file held in memory, read in place (not copied): the memory must stay as it is until the reader is disposed.</summary>
    /// <inheritdoc cref="Open(string, Expression{Func{T, bool}}?, AvroReadOptions?)" path="/exception"/>
    public static AvroReader<T> Open(ReadOnlyMemory<byte> bytes, Expression<Func<T, bool>>? where = null, AvroReadOptions? options = null) =>
        Sync(OpenCoreAsync(new RandomAccessStream(new MemoryRandomAccess(bytes), 0), where, (options ?? new()) with { LeaveOpen = false }, false, default));

    /// <inheritdoc cref="Open(string, Expression{Func{T, bool}}?, AvroReadOptions?)"/>
    public static Task<AvroReader<T>> OpenAsync(string path, Expression<Func<T, bool>>? where = null, AvroReadOptions? options = null,
        CancellationToken cancellationToken = default) =>
        OpenCoreAsync(AvroReader.OpenPath(path), where, (options ?? new()) with { LeaveOpen = false }, true, cancellationToken).AsTask();

    /// <inheritdoc cref="Open(Stream, Expression{Func{T, bool}}?, AvroReadOptions?)"/>
    public static Task<AvroReader<T>> OpenAsync(Stream stream, Expression<Func<T, bool>>? where = null, AvroReadOptions? options = null,
        CancellationToken cancellationToken = default) =>
        OpenCoreAsync(stream ?? throw new ArgumentNullException(nameof(stream)), where, options ?? new(), true, cancellationToken).AsTask();

    private static async ValueTask<AvroReader<T>> OpenCoreAsync(Stream stream, Expression<Func<T, bool>>? where, AvroReadOptions options, bool useAsync,
        CancellationToken ct)
    {
        TypedPlan<T>? plan = null;
        AvroReader reader = await AvroReader.OpenCoreAsync(stream, options, columns =>
        {
            // The columns asked for (ColumnIndices: positions among the file's columns), then those T reads and the filter
            // its where lowers to, over the file's columns.
            IReadOnlyList<string>? asked = options.ColumnIndices is { } indices
                ? [.. indices.Select(i => (uint)i < (uint)columns.FieldsList.Count
                    ? columns.FieldsList[i].Name
                    : throw new ArgumentOutOfRangeException(nameof(options), $"Column index {i} is out of range (the file has {columns.FieldsList.Count} columns)."))]
                : options.Columns;
            plan = TypedRows.Plan(where, [.. columns.FieldsList.Select(f => f.Name)], _ => columns,
                new TypedRequest(asked, false, options.Filter, options.MaxRows, "Avro"), "file");
            AvroReadOptions chosen = options with { Columns = plan.Columns, ColumnIndices = null, MaxRows = plan.MaxRows };
            return plan.FilterRows ? chosen with { Filter = plan.Filter, FilterRows = true } : chosen;
        }, useAsync, ct).ConfigureAwait(false);
        return new AvroReader<T>(reader, plan!, options.Threads);
    }

    private static AvroReader<T> Sync(ValueTask<AvroReader<T>> opening) => opening.IsCompleted ? opening.Result : opening.AsTask().GetAwaiter().GetResult();

    /// <summary>
    /// Whether the rows are filtered exactly by the reader as they are decoded (else <c>where</c>, or the part of it the
    /// reader cannot evaluate, is applied to the rows made).
    /// </summary>
    public bool FiltersExactly { get; }

    /// <summary>The schema of the batches the rows are made from: the columns <typeparamref name="T"/> reads.</summary>
    public Schema Schema => _reader.Schema;

    internal AvroReader Inner => _reader;

    /// <summary>The rows, in file order (read once).</summary>
    public IEnumerable<T> ReadRows() => Once()._rows.ReadRows();

    /// <inheritdoc cref="ReadRows"/>
    public IAsyncEnumerable<T> ReadRowsAsync(CancellationToken cancellationToken = default) => Once()._rows.ReadRowsAsync(cancellationToken);

    /// <summary>The rows as a list (read once).</summary>
    public List<T> ReadList() => Once()._rows.ReadList();

    /// <inheritdoc cref="ReadList"/>
    public Task<List<T>> ReadListAsync(CancellationToken cancellationToken = default) => Once()._rows.ReadListAsync(cancellationToken);

    private AvroReader<T> Once()
    {
        if (_read) throw new InvalidOperationException("The rows of an Avro file can be read once: open it again to read them again.");
        _read = true;
        return this;
    }

    /// <summary>Releases the reader (and the stream, unless <see cref="AvroReadOptions.LeaveOpen"/>).</summary>
    public void Dispose() => _reader.Dispose();

    /// <inheritdoc cref="Dispose"/>
    public ValueTask DisposeAsync() => _reader.DisposeAsync();
}
