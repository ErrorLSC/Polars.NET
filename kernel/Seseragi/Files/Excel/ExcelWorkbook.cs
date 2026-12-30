using Kaminari.Seseragi.Files.IO;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.Excel.Ods;
using Kaminari.Seseragi.Files.Excel.Packaging;
using Kaminari.Seseragi.Files.Excel.Reading;
using Kaminari.Seseragi.Files.Excel.Xls;
using Kaminari.Seseragi.Files.Excel.Xlsb;
using Kaminari.Seseragi.Files.Excel.Xlsx;

namespace Kaminari.Seseragi.Files.Excel;

/// <summary>
/// An open workbook: its format, sheets, tables and date system, and readers for its sheets. The format is detected
/// from the content, not the file name. Opening reads the workbook's directory parts (not the sheets); a stream that
/// cannot seek is first copied into native memory, since a zip archive's directory sits at its end and a compound
/// file (.xls) is read at offsets throughout.
/// </summary>
public sealed class ExcelWorkbook : IDisposable, IAsyncDisposable
{
    private bool _disposed;

    private ExcelWorkbook(WorkbookSource source) => Source = source;

    /// <summary>The format-specific workbook (for tests that look at raw cells).</summary>
    internal WorkbookSource Source { get; }

    /// <summary>The container format.</summary>
    public ExcelFormat Format => Source.Format;

    /// <summary>Whether dates count from 1904-01-01 (the Mac date system) instead of 1900-01-01.</summary>
    public bool Date1904 => Source.Date1904;

    /// <summary>
    /// The sheets in tab order, hidden ones and chart sheets included (see <see cref="ExcelSheetInfo.Kind"/>). In an
    /// OpenDocument spreadsheet, whose sheets follow one another in one document, the first access scans the whole
    /// document (reading a sheet does not need it) and can raise <see cref="ExcelFormatException"/> for a malformed
    /// document.
    /// </summary>
    public IReadOnlyList<ExcelSheetInfo> Sheets => Source.Sheets;

    /// <summary>The tables defined on the worksheets (read on first access).</summary>
    public IReadOnlyList<ExcelTableInfo> Tables => Source.Tables;

    /// <summary>Opens a workbook file.</summary>
    public static ExcelWorkbook Open(string path) =>
        DualMode.Sync(OpenCoreAsync(OpenFile(path), false, false, default));

    /// <summary>Opens a workbook from a stream (left open with <paramref name="leaveOpen"/>).</summary>
    public static ExcelWorkbook Open(Stream stream, bool leaveOpen = false) =>
        DualMode.Sync(OpenCoreAsync(stream, leaveOpen, false, default));

    /// <summary>Opens a workbook held in memory, read in place (not copied): the memory must stay as it is until the workbook is disposed.</summary>
    public static ExcelWorkbook Open(ReadOnlyMemory<byte> bytes) => Open(new RandomAccessStream(new MemoryRandomAccess(bytes), 0));

    /// <inheritdoc cref="Open(string)"/>
    public static async Task<ExcelWorkbook> OpenAsync(string path, CancellationToken cancellationToken = default) =>
        await OpenCoreAsync(OpenFile(path), false, true, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc cref="Open(Stream, bool)"/>
    public static async Task<ExcelWorkbook> OpenAsync(Stream stream, bool leaveOpen = false, CancellationToken cancellationToken = default) =>
        await OpenCoreAsync(stream, leaveOpen, true, cancellationToken).ConfigureAwait(false);

    internal static FileStream OpenFile(string path) =>
        new(path, FileMode.Open, FileAccess.Read, FileShare.Read, 4096, FileOptions.RandomAccess);

    internal static async ValueTask<ExcelWorkbook> OpenCoreAsync(Stream stream, bool leaveOpen, bool useAsync, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(stream);
        try
        {
            return new(await DetectAsync(stream, leaveOpen, useAsync, ct).ConfigureAwait(false));
        }
        catch when (!leaveOpen)
        {
            if (useAsync) await stream.DisposeAsync().ConfigureAwait(false);
            else stream.Dispose();
            throw;
        }
    }

    // A stream that cannot seek is first copied into native memory: a zip directory sits at the end of the file,
    // and a compound file is read at offsets throughout.
    private static async ValueTask<WorkbookSource> DetectAsync(Stream stream, bool leaveOpen, bool useAsync, CancellationToken ct)
    {
        if (stream.CanSeek) return await DetectSeekableAsync(stream, leaveOpen, null, useAsync, ct).ConfigureAwait(false);
        var (memory, copy) = await NativeCopy.CopyAsync(stream, leaveOpen, useAsync, ct).ConfigureAwait(false);
        try
        {
            return await DetectSeekableAsync(memory, false, copy, useAsync, ct).ConfigureAwait(false);
        }
        catch
        {
            copy.Release();
            throw;
        }
    }

    // Zip containers are told apart by their parts, compound files by their streams. The source takes over the
    // stream (and the native copy) once opened; before that, a failure leaves them to the caller.
    private static async ValueTask<WorkbookSource> DetectSeekableAsync(Stream stream, bool leaveOpen, NativeByteBuffer? copy, bool useAsync, CancellationToken ct)
    {
        Span<byte> magic = stackalloc byte[8];
        long start = stream.Position;
        int n = stream.ReadAtLeast(magic, 8, throwOnEndOfStream: false);
        stream.Position = start;
        if (n == 8 && magic.SequenceEqual(CompoundFile.Signature))
        {
            var file = await CompoundFile.OpenAsync(new RandomAccessSource(stream, leaveOpen, copy), useAsync, ct).ConfigureAwait(false);
            try
            {
                if (file.Has("EncryptedPackage") || file.Has("EncryptionInfo"))
                    throw new ExcelFormatException("The workbook is encrypted (a password-protected .xlsx or .xlsb workbook), which is not supported.");
                return XlsWorkbook.FindStream(file) is { } name
                    ? await XlsWorkbook.OpenAsync(file, name, useAsync, ct).ConfigureAwait(false)
                    : throw new ExcelFormatException("The OLE2 compound file holds no Excel workbook (no Workbook stream).");
            }
            catch
            {
                file.Dispose();
                throw;
            }
        }
        if (n < 4 || !magic[..4].SequenceEqual("PK\u0003\u0004"u8))
        {
            // A flat OpenDocument file: XML whose root is office:document.
            const int HeadBytes = 16 * 1024;
            bool flat;
            string? flatType;
            using (var head = new NativeByteBuffer(HeadBytes, pooled: true))
            {
                int got = stream.ReadAtLeast(head.Span[..HeadBytes], HeadBytes, throwOnEndOfStream: false);
                stream.Position = start;
                flat = OdsWorkbook.IsFlat(head.Span[..got], out flatType);
            }
            if (flat)
            {
                return flatType is not null && OdsWorkbook.IsSpreadsheet(flatType)
                    ? await OdsWorkbook.OpenFlatAsync(new RandomAccessSource(stream, leaveOpen, copy), useAsync, ct).ConfigureAwait(false)
                    : throw new ExcelFormatException($"The flat OpenDocument file is not a spreadsheet (its type is '{flatType}').");
            }
            throw new ExcelFormatException("The data is not an Excel workbook (no zip or OLE2 signature, and no flat OpenDocument spreadsheet).");
        }
        var package = OpcPackage.Open(stream, leaveOpen, copy);
        try
        {
            if (XlsxWorkbook.FindWorkbookPart(package) is { } part && package.HasPart(part))
            {
                return part.EndsWith(".bin", StringComparison.OrdinalIgnoreCase)
                    ? XlsbWorkbook.Open(package, part)
                    : XlsxWorkbook.Open(package, part);
            }
            if (OdsWorkbook.MediaType(package) is { } mediaType)
            {
                return OdsWorkbook.IsSpreadsheet(mediaType)
                    ? await OdsWorkbook.OpenAsync(package, useAsync, ct).ConfigureAwait(false)
                    : throw new ExcelFormatException($"The OpenDocument package is not a spreadsheet (its type is '{mediaType}').");
            }
            throw new ExcelFormatException("The zip archive holds no Excel workbook.");
        }
        catch
        {
            package.Dispose();
            throw;
        }
    }

    /// <summary>
    /// A reader over one sheet or table of this workbook (chosen by <see cref="ExcelReadOptions.SheetName"/>,
    /// <see cref="ExcelReadOptions.SheetIndex"/> or <see cref="ExcelReadOptions.TableName"/>). The workbook must stay
    /// open while the reader is in use; <see cref="ExcelReadOptions.LeaveOpen"/> does not apply.
    /// </summary>
    public ExcelReader OpenSheet(ExcelReadOptions? options = null) =>
        DualMode.Sync(ExcelReader.OpenCoreAsync(this, options ?? new(), ownsWorkbook: false, useAsync: false, default));

    /// <inheritdoc cref="OpenSheet"/>
    public async Task<ExcelReader> OpenSheetAsync(ExcelReadOptions? options = null, CancellationToken cancellationToken = default) =>
        await ExcelReader.OpenCoreAsync(this, options ?? new(), ownsWorkbook: false, useAsync: true, cancellationToken).ConfigureAwait(false);

    /// <summary>A reader over the chosen sheet or table, and the sheet it reads.</summary>
    internal async ValueTask<(SheetReader Reader, ExcelSheetInfo Sheet)> OpenSheetReaderAsync(ExcelReadOptions options, bool useAsync, CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        options.Validate();
        if (options.TableName is null
            && await Source.TryOpenSheetDirectAsync(options.SheetName, options.SheetIndex, useAsync, ct).ConfigureAwait(false) is { } direct)
            return (await SheetReader.OpenAsync(direct.Source, options, direct.Sheet.Name, Date1904, null, useAsync, ct).ConfigureAwait(false), direct.Sheet);
        int index;
        ReadRange? range = null;
        if (options.TableName is { } tableName)
        {
            var table = Tables.FirstOrDefault(t => string.Equals(t.Name, tableName, StringComparison.OrdinalIgnoreCase))
                ?? throw new ArgumentException($"The workbook has no table named '{tableName}' ({(Tables.Count == 0 ? "it has none" : $"tables: {string.Join(", ", Tables.Select(static t => t.Name))}")}).", nameof(options));
            if (!ExcelCellReference.TryParseRange(table.Range, out var first, out var last))
                throw new ExcelFormatException($"Table '{table.Name}' has an invalid range '{table.Range}'.");
            index = Sheets.First(s => s.Name == table.SheetName).Index;
            range = new(first.Row, first.Column, last.Row, last.Column, table.HeaderRowCount, table.TotalsRowCount);
        }
        else if (options.SheetName is { } name)
        {
            index = Sheets.FirstOrDefault(s => string.Equals(s.Name, name, StringComparison.OrdinalIgnoreCase))?.Index
                ?? throw new ArgumentException($"The workbook has no sheet named '{name}' (sheets: {string.Join(", ", Sheets.Select(s => s.Name))}).", nameof(options));
        }
        else
        {
            index = options.SheetIndex;
            if ((uint)index >= (uint)Sheets.Count)
                throw new ArgumentOutOfRangeException(nameof(options), $"Sheet index {index} is out of range; the workbook has {Sheets.Count} sheets.");
        }
        if (Sheets[index].Kind != ExcelSheetKind.Worksheet)
            throw new ArgumentException(Sheets[index].Kind == ExcelSheetKind.Chartsheet
                ? $"Sheet '{Sheets[index].Name}' (index {index}) is a chart sheet: it holds a chart, no cells to read."
                : $"Sheet '{Sheets[index].Name}' (index {index}) is not a worksheet (a dialog or macro sheet): it holds no cells to read.", nameof(options));
        var source = await Source.OpenSheetAsync(index, useAsync, ct).ConfigureAwait(false);
        return (await SheetReader.OpenAsync(source, options, Sheets[index].Name, Date1904, range, useAsync, ct).ConfigureAwait(false), Sheets[index]);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        Source.Dispose();
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }
}
