using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Compression;
using Kaminari.Sazanami.Encodings;
using Kaminari.Seseragi.Files.Orc;

namespace Seseragi.Files.Fuzz;

/// <summary>
/// The ORC cases: three in four are a corpus file (TestData/orc: pyarrow's files and Apache ORC's examples, Java and
/// C++ writers, every codec and encoding) with a few mutations aimed in part at stripe starts (stream data), stripe
/// footers and the file's tail (postscript, footer, metadata), read with random options (columns, row limits, the row
/// index, row filters, timestamp units, a stream that cannot seek, consumers that stop early). The fourth feed random
/// bytes straight to the kernels under the reader: the run-length decoders (bytes, booleans, integers of versions 1 and
/// 2), the LZO1X decoder and the Protocol Buffers reader. Any input either reads to the end or is refused with
/// <see cref="OrcFormatException"/> (kernels: <see cref="InvalidDataException"/>).
/// </summary>
internal sealed class OrcCases(IReadOnlyList<string> corpus) : IFuzzCases
{
    private readonly Dictionary<string, (byte[] Bytes, long[] Hot, int Tail)> _files = [];

    public string Extension => ".orc";

    public bool HasFile(long n) => n % 4 != 3;

    public Outcome Run(long seed, long n)
    {
        Random random = Cases.RandomFor(seed, n);
        try
        {
            return HasFile(n) ? ReadFile(Mutate(random, out _), random) : Kernels(random);
        }
        catch (Exception e)
        {
            return Outcome.From(e);
        }
    }

    public byte[] FileOf(long seed, long n, out string source) => Mutate(Cases.RandomFor(seed, n), out source);

    private byte[] Mutate(Random random, out string source)
    {
        source = corpus[random.Next(corpus.Count)];
        var (original, hot, tail) = Load(source);
        return Mutations.Apply(random, original, hot, tail, r => Load(corpus[r.Next(corpus.Count)]).Bytes);
    }

    /// <summary>A corpus file, its stripes' data and footer starts, and its tail's length (postscript, footer, metadata).</summary>
    private (byte[] Bytes, long[] Hot, int Tail) Load(string path)
    {
        if (_files.TryGetValue(path, out var known)) return known;
        byte[] bytes = File.ReadAllBytes(path);
        List<long> hot = [];
        int tail = 0;
        try
        {
            using OrcFile file = OrcFile.Open(bytes);
            foreach (OrcStripeInfo s in file.Footer.Stripes)
            {
                hot.Add((long)(s.Offset + s.IndexLength));
                hot.Add((long)(s.Offset + s.IndexLength + s.DataLength));
            }
            tail = (int)(1 + bytes[^1] + (long)file.PostScript.FooterLength + (long)file.PostScript.MetadataLength);
        }
        catch (OrcFormatException)
        {
            // Files the reader refuses as they are (versions, damage) are mutated anywhere.
        }
        return _files[path] = (bytes, [.. hot], tail);
    }

    private static Outcome ReadFile(byte[] bytes, Random random)
    {
        try
        {
            Stream? stream = random.Next(4) switch
            {
                0 => new MemoryStream(bytes),
                1 => new NonSeekable(new MemoryStream(bytes)),
                _ => null,
            };
            using OrcFile file = stream is null ? OrcFile.Open(bytes) : OrcFile.Open(stream);
            // The stripes' statistics (damaged ones read as none).
            if (random.Next(3) == 0) _ = file.ReadStripeStatisticsAsync(useAsync: false, default).AsTask().GetAwaiter().GetResult();
            var options = new OrcReadOptions
            {
                MaxRows = random.Next(6) == 0 ? random.Next(0, 3000) : null,
                RowIndexColumn = random.Next(4) == 0 ? "__fuzz_row" : null,
                // Rows selected by number (a dataset's selection): stripes holding none not read.
                Rows = random.Next(4) == 0 ? Kaminari.Sazanami.Rows.RowRanges.Of([(random.Next(0, 3000), random.Next(0, 500)), (random.Next(3000, 6000), random.Next(0, 50))]) : null,
            };
            Schema schema = file.Schema;
            string[] names = [.. schema.FieldsList.Select(f => f.Name).Distinct()];
            if (random.Next(3) == 0 && names.Length > 1) options = options with { Columns = [.. names.Where(_ => random.Next(2) == 0)] };
            if (random.Next(3) == 0) options = options with { Filter = Cases.RandomFilter(random, schema), FilterRows = random.Next(4) != 0 };
            if (random.Next(3) == 0)
            {
                // Row groups chosen at random: the stripes decoded as runs of the groups left, from their positions.
                int seed = random.Next();
                options = options with
                {
                    KeepGroups = (stripe, n) =>
                    {
                        var choice = new Random(seed + stripe);
                        return [.. Enumerable.Range(0, n).Select(_ => choice.Next(3) == 0)];
                    },
                    FetchGap = random.Next(2) == 0 ? 0 : 1 << 20,
                };
            }
            if (random.Next(4) == 0)
            {
                // Timestamps in another unit (values beyond it or finer than it refused).
                Dictionary<string, IArrowType> types = [];
                foreach (Field f in schema.FieldsList)
                {
                    // Names a damaged file gives several columns are left alone (the hook goes by name).
                    if (schema.FieldsList.Count(g => g.Name == f.Name) != 1) continue;
                    // Timestamps in another unit; binaries as fixed-size ones, longs as times of day (values that do not fit refused).
                    IArrowType? type = f.DataType switch
                    {
                        TimestampType t => new TimestampType((TimeUnit)random.Next(4), t.Timezone),
                        BinaryType => new FixedSizeBinaryType(random.Next(1, 20)),
                        Int64Type => new Time64Type(TimeUnit.Microsecond),
                        _ => null,
                    };
                    if (type is not null) types[f.Name] = type;
                }
                options = options with { Types = types };
            }
            using OrcReader reader = file.OpenReader(options);
            int stop = random.Next(4) == 0 ? random.Next(4) : int.MaxValue; // a consumer that stops early
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                batch.Dispose();
                if (--stop < 0) break;
            }
            return Outcome.Read;
        }
        catch (OrcFormatException e)
        {
            return Outcome.Refused(e);
        }
        catch (NotSupportedException e) when (e.Message.Contains("cannot be filtered"))
        {
            return Outcome.Refused(e);
        }
    }

    /// <summary>Random bytes to the run-length decoders, the LZO decoder and the Protocol Buffers reader.</summary>
    private static Outcome Kernels(Random random)
    {
        byte[] input = new byte[random.Next(0, random.Next(2) == 0 ? 64 : 4096)];
        random.NextBytes(input);
        int count = random.Next(0, 5000);
        try
        {
            switch (random.Next(6))
            {
                case 0:
                    OrcRle.IntegersV2(input, new long[count], random.Next(2) == 0);
                    break;
                case 1:
                    OrcRle.IntegersV1(input, new long[count], random.Next(2) == 0);
                    break;
                case 2:
                    OrcRle.Bytes(input, new byte[count]);
                    break;
                case 3:
                    OrcRle.Booleans(input, new byte[count], new byte[(count + 7) / 8]);
                    break;
                case 4:
                    LzoBlock.Decompress(input, new byte[random.Next(0, 1 << 16)]);
                    break;
                default:
                {
                    var reader = new ProtobufReader(input);
                    while (reader.TryNext(out _, out var type)) reader.Skip(type);
                    break;
                }
            }
            return Outcome.Read;
        }
        catch (InvalidDataException e)
        {
            return Outcome.Refused(e);
        }
    }

    private sealed class NonSeekable(Stream inner) : Stream
    {
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => inner.Read(buffer, offset, count);
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
