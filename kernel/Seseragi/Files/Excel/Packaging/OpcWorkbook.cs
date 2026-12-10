using Kaminari.Seseragi.Files.Excel.Reading;

namespace Kaminari.Seseragi.Files.Excel.Packaging;

/// <summary>
/// What xlsx and xlsb workbooks share: an OPC package whose workbook part lists the sheets by relationship id, a
/// styles part, a shared strings part loaded when the first sheet is opened, and table parts related to the
/// worksheets, read on first use. A format reads its parts' content (XML or BIFF12 records).
/// </summary>
internal abstract class OpcWorkbook : WorkbookSource
{
    private readonly Dictionary<string, OpcRelationship> _relationships;
    private readonly List<ExcelSheetInfo> _sheets = [];
    private readonly List<string?> _sheetParts = []; // null for sheets without cells
    private readonly string? _sharedStringsPart;
    private SharedStringStore? _sharedStrings;
    private IReadOnlyList<ExcelTableInfo>? _tables;

    protected OpcWorkbook(OpcPackage package, string workbookPart)
    {
        Package = package;
        var relationships = package.Relationships(workbookPart);
        _relationships = relationships.ToDictionary(r => r.Id, StringComparer.Ordinal);
        _sharedStringsPart = relationships.FirstOrDefault(r => r.IsType("sharedStrings")).Target;
        StylesPart = relationships.FirstOrDefault(r => r.IsType("styles")).Target is { } styles && package.HasPart(styles) ? styles : null;
    }

    protected OpcPackage Package { get; }

    /// <summary>The styles part, when the workbook has one.</summary>
    protected string? StylesPart { get; }

    /// <summary>The kind of number format of each cell format (by its index in the cell formats).</summary>
    protected ExcelValueKind[] StyleKinds { get; set; } = [];

    public override IReadOnlyList<ExcelSheetInfo> Sheets => _sheets;

    public override IReadOnlyList<ExcelTableInfo> Tables => _tables ??= ReadTables();

    /// <summary>
    /// Adds the next sheet tab: its kind comes from the type of the relationship it names (none: a sheet without a
    /// part this package reads); only worksheets keep their part.
    /// </summary>
    protected void AddSheet(string name, ExcelSheetVisibility visibility, string? relationshipId)
    {
        OpcRelationship rel = default;
        bool found = relationshipId is not null && _relationships.TryGetValue(relationshipId, out rel);
        var kind = !found ? ExcelSheetKind.Other
            : rel.IsType("worksheet") ? ExcelSheetKind.Worksheet
            : rel.IsType("chartsheet") ? ExcelSheetKind.Chartsheet
            : ExcelSheetKind.Other;
        _sheets.Add(new(name, _sheets.Count, visibility, kind));
        _sheetParts.Add(kind == ExcelSheetKind.Worksheet ? rel.Target : null);
    }

    /// <summary>Loads the shared strings part as it decompresses.</summary>
    protected abstract ValueTask<SharedStringStore> LoadSharedStringsAsync(Stream part, bool useAsync, CancellationToken cancellationToken);

    /// <summary>The rows of a worksheet part.</summary>
    protected abstract ValueTask<SheetSource> OpenSourceAsync(Stream part, SharedStringStore? sharedStrings, bool useAsync, CancellationToken cancellationToken);

    /// <summary>The table a table part defines, or null when it defines none.</summary>
    protected abstract ExcelTableInfo? ReadTable(string part, string sheet);

    public override async ValueTask<SheetSource> OpenSheetAsync(int index, bool useAsync, CancellationToken cancellationToken)
    {
        if (_sharedStrings is null && _sharedStringsPart is not null && Package.HasPart(_sharedStringsPart))
        {
            using var part = Package.OpenPart(_sharedStringsPart);
            _sharedStrings = await LoadSharedStringsAsync(part, useAsync, cancellationToken).ConfigureAwait(false);
        }
        var stream = Package.OpenPart(_sheetParts[index]
            ?? throw new InvalidOperationException($"Sheet '{Sheets[index].Name}' is not a worksheet."));
        try
        {
            return await OpenSourceAsync(stream, _sharedStrings, useAsync, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            stream.Dispose();
            throw;
        }
    }

    private List<ExcelTableInfo> ReadTables()
    {
        List<ExcelTableInfo> tables = [];
        for (int i = 0; i < _sheetParts.Count; i++)
        {
            if (_sheetParts[i] is not { } part) continue;
            foreach (var rel in Package.Relationships(part))
            {
                if (rel.IsType("table") && Package.HasPart(rel.Target) && ReadTable(rel.Target, _sheets[i].Name) is { } table)
                    tables.Add(table);
            }
        }
        return tables;
    }

    public override void Dispose()
    {
        _sharedStrings?.Dispose();
        Package.Dispose();
    }
}
