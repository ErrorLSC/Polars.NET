using System.Text;
using Apache.Arrow;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Json;
using Kaminari.Seseragi.Files.Json.Reading;
using Seseragi.Files.Tests.Parquet;
using static Seseragi.Files.Tests.Json.JsonReadTests;

namespace Seseragi.Files.Tests.Json;

/// <summary>
/// Columns inferred from many units side by side: the same columns, in the same order, and the same failures as from
/// the records taken in one by one (one thread), wherever the units and the sample end.
/// </summary>
public sealed class JsonInferenceAheadTests
{
    [Fact]
    public async Task RandomInputs_AreInferredAsByOneThread()
    {
        int failed = 0, typed = 0;
        for (int seed = 0; seed < 300; seed++)
        {
            var random = new Random(seed);
            List<string> records = Records(random);
            foreach (JsonFormat format in Enum.GetValues<JsonFormat>())
            {
                byte[] bytes = Encoding.UTF8.GetBytes(format == JsonFormat.Lines ? string.Join("\n", records) : $"[{string.Join(random.Next(2) == 0 ? "," : ",\n", records)}]");
                int? length = random.Next(3) == 0 ? null : random.Next(1, records.Count + 10);
                var options = new JsonReadOptions { Format = format, InferSchemaLength = length, UnitBytes = random.Next(20, 600), MaxDegreeOfParallelism = 1 };
                string expected = await Inferred(bytes, options, Source.Memory, useAsync: false);
                if (expected.StartsWith("fails")) failed++;
                else typed++;
                foreach (Source source in Sources)
                {
                    bool useAsync = random.Next(2) == 0;
                    string actual = await Inferred(bytes, options with { MaxDegreeOfParallelism = random.Next(2, 9) }, source, useAsync);
                    Assert.True(expected == actual, $"seed {seed}, {format}, {length} records, units of {options.UnitBytes}, {source}, async {useAsync}:\n{expected}\n{actual}");
                }
            }
        }
        Assert.True(failed > 50 && typed > 200, $"{failed} failed, {typed} typed");
    }

    // The columns inferred, or the failure.
    private static async Task<string> Inferred(byte[] bytes, JsonReadOptions options, Source source, bool useAsync)
    {
        string? path = null;
        try
        {
            using JsonReader reader = useAsync && source is (Source.Memory or Source.NonSeekable)
                ? await JsonReader.OpenAsync(source == Source.Memory ? new MemoryStream(bytes) : new NonSeekable(new MemoryStream(bytes)), options)
                : Open(bytes, options, source, ref path);
            return Types(reader.Schema);
        }
        catch (Exception e) when (e is JsonFormatException or JsonValueException)
        {
            return $"fails: {e.GetType().Name} {e.Message}";
        }
        finally
        {
            if (path is not null) File.Delete(path);
        }
    }

    // Records whose fields (at any depth) are a random part of a set that may widen, in changing orders, at times damaged.
    private static List<string> Records(Random random)
    {
        int count = random.Next(5, 200), known = random.Next(1, 6);
        int widen = random.Next(4) switch { 0 => 0, 1 => 2, _ => 60 }; // new fields never, all the time, now and then
        int damaged = random.Next(4) == 0 ? random.Next(count) : -1;
        bool shuffled = random.Next(2) == 0, mixed = random.Next(3) == 0;
        List<string> records = [];
        for (int i = 0; i < count; i++)
        {
            if (widen > 0 && known < 15 && random.Next(widen) == 0) known++;
            string record = Object(0);
            if (i == damaged)
                record = random.Next(4) switch
                {
                    0 => record[..^1],
                    1 => "7",
                    2 => """{"f0":1e999}""",
                    _ => """{"f0":1} {"f0":2}""",
                };
            records.Add(record);
        }
        return records;

        string Object(int depth)
        {
            IEnumerable<int> fields = Enumerable.Range(0, depth == 0 ? known : 1 + known / 3).Where(_ => random.Next(6) > 0);
            if (shuffled) fields = fields.OrderBy(_ => random.Next());
            return $"{{{string.Join(",", fields.Select(f => $"\"{(f == 3 ? "f\\u0033" : $"f{f}")}\":{Value(f, depth)}"))}}}";
        }

        string Value(int field, int depth) => random.Next(12) == 0 ? "null" : (depth < 2 ? field % 5 : field % 3) switch
        {
            0 => random.Next(50) == 0 ? "1.5" : $"{random.Next(1000)}",
            1 => mixed && random.Next(100) == 0 ? "3" : $"\"{new string('s', random.Next(20))}\"",
            2 => random.Next(2) == 0 ? "true" : "false",
            3 => Object(depth + 1),
            _ => $"[{string.Join(",", Enumerable.Range(0, random.Next(3)).Select(_ => Object(depth + 1)))}]",
        };
    }

    [Theory]
    [InlineData("""{"a":1,"b":{"x":1},"l":[{"y":1}]}""", """{"b":{"x":"s"},"a":null}""", true)]
    [InlineData("""{"a":1,"b":{"x":1},"l":[{"y":1}]}""", """{"l":[],"b":{}}""", true)]
    [InlineData("""{"a":1,"b":{"x":1},"l":[{"y":1}]}""", """{"c":1}""", false)]
    [InlineData("""{"a":1,"b":{"x":1},"l":[{"y":1}]}""", """{"b":{"x":1,"z":1}}""", false)]
    [InlineData("""{"a":1,"b":{"x":1},"l":[{"y":1}]}""", """{"l":[{"z":1}]}""", false)]
    [InlineData("""{"a":1,"l":null}""", """{"l":[1]}""", true)]
    [InlineData("""{"a":1,"l":null}""", """{"l":[[{}]]}""", true)]
    [InlineData("""{"a":1,"l":null}""", """{"l":[[{"z":1}]]}""", false)]
    public void AShapeCovers_WhatBringsNoField_AtAnyDepth(string known, string other, bool covers)
    {
        using JsonShape a = Shape(known), b = Shape(other);
        Assert.Equal(covers, a.Covers(b));

        static JsonShape Shape(string record)
        {
            var shape = new JsonShape("");
            using var unit = new TextUnitBytes(Encoding.UTF8.GetBytes(record), fileStart: true, null, fileEnd: true);
            Assert.Null(JsonDecode.Observe(shape, unit, document: false, long.MaxValue).Error);
            return shape;
        }
    }

    [Fact]
    public void AStream_IsNotReadPastTheSample()
    {
        byte[] bytes = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Range(0, 20_000).Select(i => $"{{\"id\":{100_000 + i},\"name\":\"n{i:D6}\"}}\n")));
        foreach (int sample in (int[])[1, 500, 5000, 5001])
        {
            Assert.Equal(Read(1), Read(8));

            long Read(int threads)
            {
                var stream = new MemoryStream(bytes);
                using JsonReader reader = JsonReader.Open(new NonSeekable(stream), new JsonReadOptions { InferSchemaLength = sample, UnitBytes = 2000, MaxDegreeOfParallelism = threads });
                return stream.Position;
            }
        }
    }

    [Fact]
    public void ASampleEndingInAUnitOfMoreRecordsThanAnyBefore_TakesNoneAfterIt()
    {
        // Two records a unit, then hundreds: the sample ends before the one that would make the column text.
        string text = string.Concat(Enumerable.Repeat($"{{\"a\":1,\"pad\":\"{new string('x', 900)}\"}}\n", 20))
            + string.Concat(Enumerable.Range(0, 100).Select(i => i < 60 ? "{\"a\":2}\n" : "{\"a\":\"text\"}\n"));
        foreach (int threads in (int[])[1, 8])
            foreach (Source source in Sources)
                foreach ((int sample, string type) in ((int, string)[])[(80, "int64"), (81, "utf8view")])
                    Assert.Equal($"a: {type}, pad: utf8view", Types(Read(text, new JsonReadOptions
                    {
                        InferSchemaLength = sample, UnitBytes = 2000, MaxDegreeOfParallelism = threads, IgnoreErrors = true,
                    }, source).Schema));
    }

    [Fact]
    public async Task ADatasetsFirstFile_IsInferredAsByOneThread_FromAnyStore()
    {
        // Several units of the default size; a field that comes late, a type that widens later still. Every file's records
        // united are taken in by one thread a file.
        const int Count = 120_000;
        string text = string.Concat(Enumerable.Range(0, Count).Select(i =>
            $"{{\"id\":{i},\"{(i % 2 == 0 ? "Name" : "name")}\":\"some text to fill the units {i}\",\"o\":{{\"k\":{i}{(i == 90_000 ? ".5,\"late\":true" : "")}}}}}\n"));
        var memory = new MemoryFileStore();
        memory.Add("a.jsonl", Encoding.UTF8.GetBytes(text));
        memory.Add("bad.jsonl", Encoding.UTF8.GetBytes(text + "{\"id\":\n"));
        foreach (IFileStore store in (IFileStore[])[memory, new ParquetDatasetRequestTests.RemoteStore(memory)])
            foreach (bool ignoringCase in (bool[])[false, true])
            {
                var first = new JsonDatasetOptions { Store = store, InferSchemaLength = null, CaseInsensitiveNames = ignoringCase };
                var united = first with { SchemaMode = DatasetSchemaMode.UnionByName };
                string expected = Columns(united, "a.jsonl");
                Assert.Equal(ignoringCase ? "id: int64, Name: utf8view, o: {k: double, late: bool}" : "id: int64, Name: utf8view, o: {k: double, late: bool}, name: utf8view", expected);
                Assert.Equal(expected, Columns(first, "a.jsonl"));
                using (JsonDataset dataset = await JsonDataset.OpenAsync("a.jsonl", first)) Assert.Equal(expected, Types(dataset.Schema));
                string failure = Assert.Throws<JsonFormatException>(() => Columns(united, "bad.jsonl")).Message;
                Assert.StartsWith($"bad.jsonl: Line {Count + 1}", failure);
                Assert.Equal(failure, Assert.Throws<JsonFormatException>(() => Columns(first, "bad.jsonl")).Message);
            }

        static string Columns(JsonDatasetOptions options, string path)
        {
            using JsonDataset dataset = JsonDataset.Open(path, options);
            return Types(dataset.Schema);
        }
    }
}
