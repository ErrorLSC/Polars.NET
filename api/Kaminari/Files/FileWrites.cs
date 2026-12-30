using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari;

/// <summary>The rows of a query written to files as the engine gives them: no object is made of a row.</summary>
internal static class FileWrites
{
    /// <summary>
    /// Writes one file, which is there whole or not at all: its bytes go to a hidden file beside it, renamed once the last row is written. So the query may read
    /// the very file it is written to. Gives the rows written.
    /// </summary>
    public static async ValueTask<long> ToPathAsync(PlannedRows planned, FileFormat format, string path, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrEmpty(path);
        if (path.Contains("://", StringComparison.Ordinal))
            throw new NotSupportedException($"One file is written to a local path or a stream, not to '{path}'. A dataset is written to a store: WriteParquetDataset(path, dataset: new() {{ Store = store }}) and its like.");
        string target = Path.GetFullPath(path);
        if (Directory.Exists(target)) throw new IOException($"'{path}' is a directory: name a file in it, or write the rows as files under it (WriteParquetDataset and its like).");
        // (A link stays one: what it points to is replaced.)
        if (File.Exists(target) && File.ResolveLinkTarget(target, returnFinalTarget: true) is { } linked) target = linked.FullName;
        format = format.Named(path);
        FileRows rows = format.Bind(planned);
        FileWriteStream file = LocalFileWrites.OpenWrite(target, createOnly: false);
        file.SyncOnCommit = false;
        try
        {
            long written = await WriteAsync(rows, format, file, async, cancellationToken).ConfigureAwait(false);
            if (async) await file.CommitAsync(cancellationToken).ConfigureAwait(false);
            else file.Commit();
            return written;
        }
        finally
        {
            if (async) await file.DisposeAsync().ConfigureAwait(false);
            else file.Dispose();
        }
    }

    /// <summary>Writes one file into a stream, from where it stands; it stays open. Gives the rows written.</summary>
    public static async ValueTask<long> ToStreamAsync(PlannedRows planned, FileFormat format, Stream stream, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(stream);
        if (!stream.CanWrite) throw new ArgumentException("The stream is not writable.", nameof(stream));
        return await WriteAsync(format.Bind(planned), format, stream, async, cancellationToken).ConfigureAwait(false);
    }

    private static async ValueTask<long> WriteAsync(FileRows rows, FileFormat format, Stream stream, bool async, CancellationToken cancellationToken)
    {
        BatchOutput output = format.Open(stream, rows);
        try
        {
            long written = 0;
            // (The run ends before the file is completed, and lets go of the files it read.)
            using (IBatchStream run = rows.Query.Execute())
            {
                while (await run.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
                {
                    written += batch.Length;
                    await output.WriteAsync(Under(rows.Schema, batch), async, cancellationToken).ConfigureAwait(false);
                }
            }
            await output.CompleteAsync(async, cancellationToken).ConfigureAwait(false);
            return written;
        }
        catch
        {
            output.Abort();
            throw;
        }
        finally
        {
            await output.DisposeAsync(async).ConfigureAwait(false);
        }
    }

    /// <summary>Writes files under a directory, or a prefix of a store.</summary>
    public static async ValueTask<DatasetWriteResult<TFile>> ToDatasetAsync<TFile>(PlannedRows planned, FileFormat<TFile> format, string path, DatasetWriteOptions? dataset, bool async, CancellationToken cancellationToken)
        where TFile : DatasetWrittenFile
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrEmpty(path);
        FileRows rows = format.Bind(planned);
        DatasetWriter<TFile> writer = await format.OpenAsync(path, rows, dataset, async, cancellationToken).ConfigureAwait(false);
        try
        {
            using (IBatchStream run = rows.Query.Execute())
            {
                while (await run.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
                {
                    using RecordBatch part = Under(rows.Schema, batch);
                    if (async) await writer.WriteAsync(part, cancellationToken).ConfigureAwait(false);
                    else writer.Write(part);
                }
            }
            return async ? await writer.CompleteAsync(cancellationToken).ConfigureAwait(false) : writer.Complete();
        }
        finally
        {
            // (Not completed, the write is given up: nothing of it stays.)
            if (async) await writer.DisposeAsync().ConfigureAwait(false);
            else writer.Dispose();
        }
    }

    // The columns of a batch, with the names and marks of the file's.
    private static RecordBatch Under(Schema schema, RecordBatch batch) => new(schema, [.. batch.Arrays], batch.Length);
}
