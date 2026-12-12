using System.Text;
using Apache.Arrow;
using Kaminari.Seseragi.Files.Csv;
using Kaminari.Seseragi.Files.Json;

namespace Seseragi.Files.Tests;

/// <summary>
/// What the CSV and JSON readers share at their edges: a stream that gives its bytes one at a time still shows its
/// compression by its first four bytes, and a reader can be left after its first batch.
/// </summary>
public class TextReadEdgesTests
{
    private const int Records = 400;

    private static byte[] Json => Encoding.UTF8.GetBytes(string.Concat(Enumerable.Range(0, Records).Select(i => $"{{\"a\":{i},\"s\":\"x{i}\"}}\n")));

    private static byte[] Csv => Encoding.UTF8.GetBytes("a,s\n" + string.Concat(Enumerable.Range(0, Records).Select(i => $"{i},x{i}\n")));

    [Fact]
    public void ZstdInput_GivenAByteAtATime_IsDecompressed()
    {
        // The zstd magic is four bytes: a reader that took fewer would read the frame as text.
        byte[] json = new ZstdSharp.Compressor().Wrap(Json).ToArray(), csv = new ZstdSharp.Compressor().Wrap(Csv).ToArray();
        using (JsonReader reader = JsonReader.Open(new Trickle(json)))
            Assert.Equal(Records, Count(reader.ReadBatches()));
        using (CsvReader reader = CsvReader.Open(new Trickle(csv)))
            Assert.Equal(Records, Count(reader.ReadBatches()));
    }

    [Fact]
    public void AReaderLeftAfterItsFirstBatch_ReleasesWhatItReadAhead()
    {
        // Small units and batches: units are decoded ahead when the first batch is taken; leaving the enumeration ends the
        // reader's loop (its window and those units disposed: DualModeTests pin that the loop's cleanup runs), and the
        // reader is disposed after without a failure.
        using (JsonReader reader = JsonReader.Open(Json.AsMemory(), new JsonReadOptions { BatchSize = 10, UnitBytes = 256, MaxDegreeOfParallelism = 4 }))
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                batch.Dispose();
                break;
            }
        using (CsvReader reader = CsvReader.Open(Csv.AsMemory(), new CsvReadOptions { BatchSize = 10, UnitBytes = 256, MaxDegreeOfParallelism = 4 }))
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                batch.Dispose();
                break;
            }
    }

    private static long Count(IEnumerable<RecordBatch> batches)
    {
        long rows = 0;
        foreach (RecordBatch batch in batches)
        {
            rows += batch.Length;
            batch.Dispose();
        }
        return rows;
    }

    /// <summary>A stream that cannot seek and gives one byte per read.</summary>
    private sealed class Trickle(byte[] bytes) : Stream
    {
        private int _at;
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));
        public override int Read(Span<byte> buffer)
        {
            if (_at == bytes.Length || buffer.IsEmpty) return 0;
            buffer[0] = bytes[_at++];
            return 1;
        }
        public override void Flush() { }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
