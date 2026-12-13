using System.Data;
using System.Globalization;
using System.Text.RegularExpressions;
using Apache.Arrow.Types;

namespace Kaminari.Sazanami.Data.Database;

/// <summary>
/// The precision and scale a reader declares for its decimal columns: in the type name (Npgsql: <c>numeric(10, 2)</c>, or <c>numeric(5)</c> of scale 0) or
/// in its schema table (SqlClient, DuckDB.NET, MySqlConnector, ...).
/// </summary>
internal static partial class DeclaredDecimals
{
    /// <summary>
    /// The type of each decimal column of <paramref name="reader"/>; null where none is declared, or one a decimal128
    /// cannot have (SqlClient's <c>money</c> has scale 255, an Oracle <c>NUMBER</c> a negative one), and for other columns.
    /// </summary>
    public static Decimal128Type?[] Of(IDataReader reader)
    {
        var types = new Decimal128Type?[reader.FieldCount];
        bool missing = false;
        for (int i = 0; i < types.Length; i++)
        {
            if (reader.GetFieldType(i) != typeof(decimal)) continue;
            types[i] = OfName(reader.GetDataTypeName(i));
            missing |= types[i] is null;
        }
        // Npgsql's names tell all there is (a bare numeric has no scale), and its schema table opens a second connection.
        if (!missing || reader.GetType().Namespace == "Npgsql") return types;

        DataTable? table;
        try { table = reader.GetSchemaTable(); }
        catch (Exception e) when (e is NotSupportedException or NotImplementedException or InvalidOperationException) { return types; }
        if (table is null || table.Rows.Count < types.Length
            || !table.Columns.Contains("NumericPrecision") || !table.Columns.Contains("NumericScale")) return types;
        for (int i = 0; i < types.Length; i++)
        {
            if (types[i] is null && reader.GetFieldType(i) == typeof(decimal)
                && table.Rows[i]["NumericPrecision"] is IConvertible precision and not DBNull
                && table.Rows[i]["NumericScale"] is IConvertible scale and not DBNull)
                types[i] = Valid(precision.ToInt32(CultureInfo.InvariantCulture), scale.ToInt32(CultureInfo.InvariantCulture));
        }
        return types;
    }

    private static Decimal128Type? OfName(string? name) =>
        name is not null && Facets().Match(name) is { Success: true } match
        && int.TryParse(match.Groups[1].ValueSpan, CultureInfo.InvariantCulture, out int precision)
            ? Valid(precision, int.TryParse(match.Groups[2].ValueSpan, CultureInfo.InvariantCulture, out int scale) ? scale : 0)
            : null;

    private static Decimal128Type? Valid(int precision, int scale) =>
        precision is >= 1 and <= 38 && scale >= 0 && scale <= precision ? new(precision, scale) : null;

    [GeneratedRegex(@"\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)\s*$")]
    private static partial Regex Facets();
}
