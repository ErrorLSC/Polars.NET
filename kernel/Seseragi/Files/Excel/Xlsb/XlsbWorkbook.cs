using Kaminari.Seseragi.Files.Excel.Packaging;
using Kaminari.Seseragi.Files.Excel.Reading;

namespace Kaminari.Seseragi.Files.Excel.Xlsb;

/// <summary>
/// A binary workbook ([MS-XLSB]): the same zip package and relationships as xlsx, with BIFF12 record parts for the
/// workbook, styles, shared strings, sheets and tables. Sheets, the 1904 flag and cell formats are read at open; the
/// shared strings when the first sheet is opened, tables on first use.
/// </summary>
internal sealed class XlsbWorkbook : OpcWorkbook
{
    private XlsbWorkbook(OpcPackage package, string workbookPart) : base(package, workbookPart)
    {
        using (var workbook = package.ReadBinaryPart(workbookPart))
        {
            foreach (var r in Biff12.Records(workbook.Span))
            {
                if (r.Type == Brt.WbProp)
                {
                    Date1904 = (new RecordReader(r.Data, r.Type).U32() & 1) != 0;
                }
                else if (r.Type == Brt.BundleSh)
                {
                    // BrtBundleSh (2.4.316): hsState, iTabID, strRelID (nullable), strName.
                    var x = new RecordReader(r.Data, r.Type);
                    uint state = x.U32();
                    x.Skip(4);
                    string? relId = x.TryNullableWideStringBytes(out var rid) ? WideText.ToString(rid) : null;
                    AddSheet(x.WideString(), Visibility(state), relId);
                }
                else if (r.Type == Brt.EndBundleShs)
                {
                    break;
                }
            }
        }
        if (StylesPart is not null)
        {
            using var styles = package.ReadBinaryPart(StylesPart);
            StyleKinds = ReadStyles(styles.Span);
        }

        // BrtFmt (number formats) and the BrtXF records between BrtBeginCellXFs and BrtEndCellXFs (cell formats;
        // the cell style XFs before them are not cell formats).
        static ExcelValueKind[] ReadStyles(ReadOnlySpan<byte> styles)
        {
            Dictionary<int, ExcelValueKind> custom = [];
            List<ExcelValueKind> kinds = [];
            bool inCellXfs = false;
            foreach (var r in Biff12.Records(styles))
            {
                switch (r.Type)
                {
                    case Brt.Fmt:
                    {
                        var x = new RecordReader(r.Data, r.Type);
                        int id = x.U16();
                        custom[id] = ExcelNumberFormat.Classify(x.WideString());
                        break;
                    }
                    case Brt.BeginCellXfs:
                        inCellXfs = true;
                        break;
                    case Brt.EndCellXfs:
                        inCellXfs = false;
                        break;
                    case Brt.Xf when inCellXfs:
                    {
                        var x = new RecordReader(r.Data, r.Type);
                        x.Skip(2); // ixfeParent
                        int fmtId = x.U16();
                        kinds.Add(custom.TryGetValue(fmtId, out var kind) ? kind : ExcelNumberFormat.BuiltIn(fmtId));
                        break;
                    }
                }
            }
            return [.. kinds];
        }
    }

    public override ExcelFormat Format => ExcelFormat.Xlsb;

    public override bool Date1904 { get; }

    public static XlsbWorkbook Open(OpcPackage package, string workbookPart) => new(package, workbookPart);

    protected override ValueTask<SharedStringStore> LoadSharedStringsAsync(Stream part, bool useAsync, CancellationToken cancellationToken) =>
        XlsbSharedStrings.LoadAsync(part, useAsync, cancellationToken);

    protected override async ValueTask<SheetSource> OpenSourceAsync(Stream part, SharedStringStore? sharedStrings, bool useAsync,
        CancellationToken cancellationToken) =>
        await XlsbSheetSource.OpenAsync(part, StyleKinds, sharedStrings, useAsync, cancellationToken).ConfigureAwait(false);

    // BrtBeginList (2.4.100): rfxList (rwFirst, rwLast, colFirst, colLast), lt, idList, crwHeader, crwTotals, flags,
    // six DXF ids, dwConnID, then stName and stDisplayName (nullable wide strings).
    protected override ExcelTableInfo? ReadTable(string part, string sheet)
    {
        using var bytes = Package.ReadBinaryPart(part);
        foreach (var r in Biff12.Records(bytes.Span))
        {
            if (r.Type != Brt.BeginList) continue;
            var x = new RecordReader(r.Data, r.Type);
            int rwFirst = x.I32(), rwLast = x.I32(), colFirst = x.I32(), colLast = x.I32();
            if (rwFirst < 0 || rwLast < rwFirst || rwLast >= ExcelCellReference.MaxRows
                || colFirst < 0 || colLast < colFirst || colLast >= ExcelCellReference.MaxColumns)
                throw new ExcelFormatException($"A table of sheet '{sheet}' has an invalid range.");
            x.Skip(8); // lt, idList
            int header = (int)x.U32(), totals = (int)x.U32();
            x.Skip(4 + 6 * 4 + 4); // flags, DXF ids, dwConnID
            string? name = x.TryNullableWideStringBytes(out var n) ? WideText.ToString(n) : null;
            string? display = x.TryNullableWideStringBytes(out var d) ? WideText.ToString(d) : null;
            string range = $"{ExcelCellReference.Format(rwFirst, colFirst)}:{ExcelCellReference.Format(rwLast, colLast)}";
            return new(display ?? name ?? "", sheet, range, header, totals);
        }
        return null;
    }
}
