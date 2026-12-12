using Apache.Arrow;

namespace Kaminari.Seseragi.Files.Avro;

/// <summary>
/// Avro object container files for a <see cref="DatasetSink{TPartition}"/>: written by <see cref="AvroWriter"/> with
/// the options given. Rows come as runs of the caller's batches, encoded row by row into the file's blocks (Avro is a
/// row format: runs need no gathering); a file's size is measured once its block being gathered is written.
/// </summary>
internal sealed class AvroFileFormat(AvroWriteOptions options) : DatasetFileFormat
{
    private Schema? _schema;
    private AvroWriteOptions? _options;

    public override string Extension => ".avro";

    public override void Prepare(Schema schema, bool sideBySide, int threads, bool measured)
    {
        _schema = schema;
        _options = options with { LeaveOpen = true };
    }

    public override DatasetFileWriter Open(Stream stream) => new Writer(AvroWriter.Create(stream, _schema!, _options));

    /// <summary>A file's writer.</summary>
    private sealed class Writer(AvroWriter writer) : DatasetFileWriter
    {
        protected override long MeasureBytes()
        {
            writer.FlushBlock(); // the block gathered so far, compressed and written: the size is exact
            return writer.BytesWritten;
        }

        protected override void WriteCore(RecordBatch batch, int start, int count) =>
            writer.Write(start == 0 && count == batch.Length ? batch : batch.Slice(start, count));

        /// <summary>The block being gathered.</summary>
        public override long HeldBytes => writer.PendingBytes;

        public override long BytesWritten => writer.BytesWritten;

        /// <summary>Writes the block being gathered (to hold less memory).</summary>
        public override void EndChunk() => writer.FlushBlock();

        public override object? Complete()
        {
            writer.Complete();
            writer.Dispose();
            return null;
        }

        public override void Abort() => writer.Abort();
    }
}
