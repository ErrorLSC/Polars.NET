using Kaminari.Seseragi.Lakehouse.Storage;
using Apache.Arrow;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files.IO;
using Polars.NET.Core.Arrow;
using Polars.NET.Core.Delta;
using Polars.NET.Core.IO.Plugins;

using static Polars.NET.Core.IO.ManagedFrames;
using Polars.NET.Core.Storage;

namespace Polars.NET.Core.Avro;

/// <summary>
/// Avro files at a path read as a dataset (<see cref="AvroDataset"/>): a file, a directory (every file below it), a
/// glob, on the local file system or a cloud store; Hive partitions from <c>key=value</c> directories. Columns the
/// engine has no type for are adapted as <see cref="PolarsArrowCompat"/> adapts them (as single-file reads did).
/// </summary>
public static class ManagedAvro
{
    /// <summary>
    /// A lazy scan of the Avro files at <paramref name="path"/>: the columns, row groups of blocks, leading rows and
    /// filter (rows the filter rules out left out as they are decoded; partition values decide which files are read)
    /// each run asks for; <paramref name="columns"/> (or <paramref name="projection"/>, positions in the dataset's
    /// columns) the columns the frame has.
    /// </summary>
    /// <exception cref="FileNotFoundException">No file is at <paramref name="path"/>.</exception>
    public static LazyFrameHandle ScanAvro(string path, ulong? nRows, string[]? columns, int[]? projection, bool parallel, SchemaHandle? schema, bool glob,
        string? rowIndexName, uint rowIndexOffset, string? includePathColumn, bool hivePartitioning, SchemaHandle? hivePartitionSchema, bool tryParseHiveDates,
        CloudArgs? cloud)
    {
        var (dataset, owner, given) = Open(path, schema, glob, includePathColumn, hivePartitioning, hivePartitionSchema, tryParseHiveDates, cloud);
        try
        {
            string[]? chosen = Chosen(dataset, columns, projection);
            int threads = parallel ? -1 : 1;
            Scan scan;
            Schema adapted;
            bool convert;
            using (AvroDatasetReader probe = dataset.OpenReader(new AvroReadOptions { Columns = chosen, RowIndexColumn = rowIndexName }))
            {
                adapted = PolarsArrowCompat.Adapt(probe.Schema, out convert);
                scan = new Scan(adapted, rowIndexName, rowIndexOffset, limit: null);
            }
            ulong fingerprint = new FingerprintBuilder()
                .Add("avro").Add(path).Add(cloud).Add(scan.Schema).Add(glob).Add(rowIndexName).Add((long)rowIndexOffset).Add(includePathColumn)
                .Add(hivePartitioning).Add(tryParseHiveDates)
                .Value;
            // The scan owns the dataset and its store from here on.
            var owners = new Owners(dataset, owner);
            owner = null;
            LazyFrameHandle lf = ManagedScans.Open($"avro[{ManagedScans.Shown(path)}]", fingerprint, scan, rowIndexName, Batches, Exactly, owners);
            return given.CastBack(ManagedScans.Head(lf, RowLimit(nRows)));

            IEnumerable<RecordBatch> Batches(ScanRun run)
            {
                using AvroDatasetReader reader = dataset.OpenReader(new AvroReadOptions
                {
                    Columns = run.Columns ?? chosen,
                    MaxRows = run.Limit,
                    RowIndexColumn = run.Indexed ? rowIndexName : null,
                    Filter = run.Filter,
                    FilterRows = run.Filter is not null,
                    MaxDegreeOfParallelism = threads,
                });
                Schema delivered = convert ? PolarsArrowCompat.Adapt(reader.Schema, out _) : reader.Schema;
                foreach (RecordBatch batch in reader.ReadBatches()) yield return convert ? PolarsArrowCompat.Convert(batch, delivered) : batch;
            }

            bool Exactly(Kaminari.Samidare.IR.ScalarExpr filter)
            {
                using AvroDatasetReader reader = dataset.OpenReader(new AvroReadOptions { Filter = filter, FilterRows = true });
                return reader.FiltersExactly;
            }
        }
        catch
        {
            dataset.Dispose();
            owner?.Dispose();
            throw;
        }
        finally
        {
            given.Dispose();
        }
    }

    private static (AvroDataset Dataset, IDisposable? Owner, GivenTypes Given) Open(string path, SchemaHandle? schema, bool glob, string? includePathColumn,
        bool hivePartitioning, SchemaHandle? hivePartitionSchema, bool tryParseHiveDates, CloudArgs? cloud)
    {
        ArgumentNullException.ThrowIfNull(path);
        bool url = StorageLocations.IsUrl(path);
        if (!url && !File.Exists(path) && !Directory.Exists(path) && (!glob || path.IndexOfAny(['*', '?', '[']) < 0))
            throw new FileNotFoundException($"Avro file not found: {path}", path);
        RoutingFileStore? owner = ManagedStores.Open([path], (cloud ?? CloudArgs.Local).WithProviderFrom(path));
        var given = new GivenTypes(schema, null, ignoreErrors: false);
        try
        {
            var options = new AvroDatasetOptions
            {
                Store = owner,
                Schema = given.Schema,
                Glob = glob,
                FilePathColumn = includePathColumn,
                Partitioning = hivePartitioning ? HivePartitioning.On : HivePartitioning.Off,
                PartitionSchema = hivePartitionSchema is null ? null : ArrowSchemaOf(hivePartitionSchema),
                ParseHiveDates = tryParseHiveDates,
            };
            return (AvroDataset.Open(path, options), owner, given);
        }
        catch
        {
            given.Dispose();
            owner?.Dispose();
            throw;
        }
    }

    /// <summary>The columns asked: by name, or by position in the dataset's columns; null for all of them.</summary>
    private static string[]? Chosen(AvroDataset dataset, string[]? columns, int[]? projection)
    {
        if (columns is not null && projection is not null) throw new ArgumentException("Give columns or a projection, not both.", nameof(projection));
        if (projection is null) return columns;
        var fields = dataset.Schema.FieldsList;
        return [.. projection.Select(i => (uint)i < (uint)fields.Count
            ? fields[i].Name
            : throw new ArgumentOutOfRangeException(nameof(projection), $"Column index {i} is out of range ({fields.Count} columns)."))];
    }

    private static long? RowLimit(ulong? rows) => rows is { } n ? (long)Math.Min(n, long.MaxValue) : null;

    /// <summary>A dataset and its store, released with the scan.</summary>
    private sealed class Owners(AvroDataset dataset, IDisposable? store) : IDisposable
    {
        public void Dispose()
        {
            dataset.Dispose();
            store?.Dispose();
        }
    }
}
