using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Avro;

/// <summary>What the block headers of Avro files say of a dataset: its rows. (Nothing in them tells of values.)</summary>
internal sealed class AvroDatasetStatistics(AvroDataset dataset) : DatasetStatistics(dataset.Store, dataset.Files)
{
    /// <summary>The bytes of a file whose blocks are counted for an estimate, by their headers alone.</summary>
    private const long Looked = 4 << 20;

    // (Of a file of which some rows are selected they are known, but which blocks hold the first of them is not worth finding.)
    protected override bool CountsRows => dataset.Files.All(static f => f.Rows is null);

    protected override FileRows Rows(int index, bool exactly)
    {
        AvroDatasetFile file = dataset.Files[index];
        IRandomAccess source = DualMode.Sync(DatasetFiles.OpenAsync(dataset.Store, file, dataset.Versions, index, default));
        try
        {
            if (file.Rows is { } selected) return new(selected.RowCount, Exact: true, source.Length);
            AvroFileHead head = DualMode.Sync(AvroFileHead.ReadAsync(source, useAsync: false, default));
            var units = new AvroBlockUnits(source, head, unitBytes: 1);
            // (One block where each is a request.)
            DualMode.Sync(units.PassAsync(long.MaxValue, exactly ? long.MaxValue : units.Hops ? Looked : 1, useAsync: false, default));
            double share = units.Over ? 1 : (double)(source.Length - head.DataStart) / (units.Position - head.DataStart);
            return new(units.Rows * share, units.Over, source.Length);
        }
        finally
        {
            DatasetFiles.Close(source);
        }
    }
}
