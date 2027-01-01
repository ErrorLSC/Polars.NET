using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Microsoft.FSharp.Collections;

namespace Kaminari.Sql;

/// <summary>What is told of the files and the log of a table in a catalog that was added, as rows (<c>DESCRIBE HISTORY lake.sales</c>): looked up again by each run.</summary>
internal sealed class CatalogTelling(ITableCatalog catalog, FSharpList<SqlIdentifier> name, SqlTold told, SqlStatementText statement) : OutsideTable
{
    private volatile ILogicalTableSource _rows = MissingTable.Instance;

    public override ILogicalTableSource Known => _rows;

    public override async ValueTask LookAsync(bool async, CancellationToken cancellationToken)
    {
        try
        {
            _rows = await catalog.TellAsync(name, told, async, cancellationToken).ConfigureAwait(false);
        }
        catch (SqlTableUnreadable e)
        {
            throw statement.Error(SqlNameText.span(name), e.reason, e.hint?.Value!);
        }
    }
}
