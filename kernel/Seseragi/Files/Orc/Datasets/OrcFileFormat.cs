using Apache.Arrow;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// ORC files for a <see cref="DatasetSink{TPartition}"/>: written by <see cref="OrcWriter"/> with the options given.
/// A file's size is measured as the bytes written plus the stripe being gathered (its chunks compressed as they fill;
/// the open ones counted as they are: a bound), so measuring writes nothing out. A file's writer completes with its
/// <see cref="OrcWriteResult"/> (statistics, stripes) for the caller's metadata. The files' schema is the batches',
/// or what <paramref name="schemaOf"/> makes of it (field metadata that become type attributes, say).
/// </summary>
internal sealed class OrcFileFormat(OrcWriteOptions options, Func<Schema, Schema>? schemaOf = null) : DatasetFileFormat
{
    private Schema? _schema;
    private OrcWriteOptions? _options;

    public override string Extension => ".orc";

    public override void Prepare(Schema schema, bool sideBySide, int threads, bool measured)
    {
        _schema = schemaOf is null ? schema : schemaOf(schema);
        _options = options with { LeaveOpen = true };
    }

    public override DatasetFileWriter Open(Stream stream) => new Writer(OrcWriter.Create(stream, _schema!, _options));

    /// <summary>A file's writer.</summary>
    private sealed class Writer(OrcWriter writer) : DatasetFileWriter
    {
        protected override long MeasureBytes() => writer.BytesWritten + writer.PendingBytes;

        protected override void WriteCore(RecordBatch batch, int start, int count) =>
            writer.Write(start == 0 && count == batch.Length ? batch : batch.Slice(start, count));

        /// <summary>The stripe being gathered.</summary>
        public override long HeldBytes => writer.HeldBytes;

        public override long BytesWritten => writer.BytesWritten;

        /// <summary>Writes the stripe being gathered (to hold less memory).</summary>
        public override void EndChunk() => writer.FlushStripe();

        public override object? Complete() => writer.Complete();

        public override void Abort() => writer.Abort();
    }
}
