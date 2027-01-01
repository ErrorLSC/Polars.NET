using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Lakehouse.Delta;

namespace Kaminari.Inazuma.Lakehouse;

/// <summary>A directory of a lake as a table, for as long as there is a Delta table in it: one that is gone is known as <see cref="MissingTable"/>, and one made there later is found when it is looked up.</summary>
internal sealed class LakeTable(string directory) : OutsideTable
{
    private volatile DeltaTable? _table;
    private volatile ILogicalTableSource _known = MissingTable.Instance;

    public override ILogicalTableSource Known => _known;

    public override async ValueTask LookAsync(bool async, CancellationToken cancellationToken)
    {
        try
        {
            if (_table is { } table) await table.LookAsync(async, cancellationToken).ConfigureAwait(false);
            else _table = table = await DeltaTable.OpenAsync(directory, null, null, async, cancellationToken).ConfigureAwait(false);
            _known = table.Known;
        }
        catch (DeltaTableNotFoundException)
        {
            _table = null;
            _known = MissingTable.Instance;
        }
    }
}
