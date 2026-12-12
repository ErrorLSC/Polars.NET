using System.Text;
using Kaminari.Seseragi.Files.Excel.Packaging;
using Kaminari.Seseragi.Files.Excel.Reading;
using Kaminari.Sazanami.Text.Xml;
using Kaminari.Seseragi.Files.Excel.Xml;

namespace Kaminari.Seseragi.Files.Excel.Xlsx;

/// <summary>
/// An xlsx workbook: sheets, the 1904 flag and cell formats read at open; tables on first use; the shared string table
/// when the first sheet is opened (it can be large and a caller may only want the sheet list).
/// </summary>
internal sealed class XlsxWorkbook : OpcWorkbook
{
    private XlsxWorkbook(OpcPackage package, string workbookPart) : base(package, workbookPart)
    {
        using (var workbook = package.ReadPart(workbookPart))
        {
            var x = new XmlSpanScanner<ExcelXml>(workbook.Span);
            while (x.Read())
            {
                if (x.Token != XmlToken.StartElement) continue;
                if (x.Is("workbookPr"u8))
                {
                    Date1904 = x.TryGetAttribute("date1904"u8, out var d) && ExcelXml.ParseBoolean(d);
                }
                else if (x.Is("sheet"u8))
                {
                    // Every sheet keeps its tab position; only worksheets hold cells.
                    if (!x.TryGetAttribute("name"u8, out var name) || !x.TryGetAttribute("id"u8, out var rid)) continue;
                    var state = x.TryGetAttribute("state"u8, out var st) ? st : default;
                    var visibility = state.SequenceEqual("hidden"u8) ? ExcelSheetVisibility.Hidden
                        : state.SequenceEqual("veryHidden"u8) ? ExcelSheetVisibility.VeryHidden
                        : ExcelSheetVisibility.Visible;
                    AddSheet(ExcelXml.DecodeString(name), visibility, XmlText.DecodeString<ExcelXml>(rid));
                }
            }
        }
        if (StylesPart is not null)
        {
            using var styles = package.ReadPart(StylesPart);
            StyleKinds = ReadStyles(styles.Span);
        }

        // cellXfs: the number format of each cell format index, classified.
        static ExcelValueKind[] ReadStyles(ReadOnlySpan<byte> styles)
        {
            Dictionary<int, ExcelValueKind> custom = [];
            List<ExcelValueKind> kinds = [];
            var x = new XmlSpanScanner<ExcelXml>(styles);
            bool inCellXfs = false, inNumFmts = false;
            while (x.Read())
            {
                if (x.Token == XmlToken.EndElement && x.Is("cellXfs"u8)) inCellXfs = false;
                if (x.Token == XmlToken.EndElement && x.Is("numFmts"u8)) inNumFmts = false;
                if (x.Token != XmlToken.StartElement) continue;
                if (x.Is("numFmts"u8))
                {
                    inNumFmts = !x.IsEmptyElement;
                }
                else if (inNumFmts && x.Is("numFmt"u8))
                {
                    if (x.TryGetAttribute("numFmtId"u8, out var id) && ExcelXml.TryParseInt(id, out int fmtId)
                        && x.TryGetAttribute("formatCode"u8, out var code))
                        custom[fmtId] = ExcelNumberFormat.Classify(XmlText.DecodeString<ExcelXml>(code));
                }
                else if (x.Is("cellXfs"u8))
                {
                    inCellXfs = !x.IsEmptyElement;
                }
                else if (inCellXfs && x.Is("xf"u8))
                {
                    int fmtId = x.TryGetAttribute("numFmtId"u8, out var id) && ExcelXml.TryParseInt(id, out int v) ? v : 0;
                    kinds.Add(custom.TryGetValue(fmtId, out var kind) ? kind : ExcelNumberFormat.BuiltIn(fmtId));
                    x.SkipElement();
                }
            }
            return [.. kinds];
        }
    }

    public override ExcelFormat Format => ExcelFormat.Xlsx;

    public override bool Date1904 { get; }

    /// <summary>Opens the workbook in a package whose root relationships name an xlsx workbook part.</summary>
    public static XlsxWorkbook Open(OpcPackage package, string workbookPart) => new(package, workbookPart);

    /// <summary>The workbook part named by the package's office-document relationship, if any.</summary>
    public static string? FindWorkbookPart(OpcPackage package) =>
        package.Relationships("").FirstOrDefault(r => r.IsType("officeDocument")).Target;

    protected override ValueTask<SharedStringStore> LoadSharedStringsAsync(Stream part, bool useAsync, CancellationToken cancellationToken) =>
        XlsxSharedStrings.LoadAsync(part, useAsync, cancellationToken);

    protected override async ValueTask<SheetSource> OpenSourceAsync(Stream part, SharedStringStore? sharedStrings, bool useAsync,
        CancellationToken cancellationToken) =>
        await XlsxSheetSource.OpenAsync(part, StyleKinds, sharedStrings, useAsync, cancellationToken).ConfigureAwait(false);

    protected override ExcelTableInfo? ReadTable(string part, string sheet)
    {
        using var bytes = Package.ReadPart(part);
        var x = new XmlSpanScanner<ExcelXml>(bytes.Span);
        while (x.Read())
        {
            if (x.Token != XmlToken.StartElement || !x.Is("table"u8)) continue;
            var nameAttr = x.TryGetAttribute("displayName"u8, out var dn) ? dn
                : x.TryGetAttribute("name"u8, out var n) ? n : default;
            if (nameAttr.IsEmpty || !x.TryGetAttribute("ref"u8, out var range)) return null;
            int header = x.TryGetAttribute("headerRowCount"u8, out var h) && ExcelXml.TryParseInt(h, out int hv) ? hv : 1;
            int totals = x.TryGetAttribute("totalsRowCount"u8, out var t) && ExcelXml.TryParseInt(t, out int tv) ? tv : 0;
            return new(XmlText.DecodeString<ExcelXml>(nameAttr), sheet, Encoding.UTF8.GetString(range), header, totals);
        }
        return null;
    }
}
