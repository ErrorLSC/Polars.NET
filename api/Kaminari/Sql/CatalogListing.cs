using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Microsoft.FSharp.Collections;

namespace Kaminari.Sql;

/// <summary>The tables of a catalog that was added, as rows (<c>SHOW TABLES FROM lake</c>): listed again by each run.</summary>
internal sealed class CatalogListing(ITableCatalog catalog, FSharpList<SqlIdentifier> name, SqlStatementText statement) : OutsideTable
{
    private sealed record Listed((string, string)[] Tables, PlannedTable Rows);

    private volatile Listed _listed = new([], SqlCatalog.Shown([]));

    public override ILogicalTableSource Known => _listed.Rows;

    public override async ValueTask LookAsync(bool async, CancellationToken cancellationToken)
    {
        try
        {
            (string, string)[] tables = await catalog.ListAsync(name, async, cancellationToken).ConfigureAwait(false);
            if (!tables.AsSpan().SequenceEqual(_listed.Tables)) _listed = new(tables, SqlCatalog.Shown(tables));
        }
        catch (SqlTableUnreadable e)
        {
            throw statement.Error(SqlNameText.span(name), e.reason, e.hint?.Value!);
        }
    }
}
