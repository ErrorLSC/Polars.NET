using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;

namespace Sazanami.Tests;

/// <summary>Long strings that a kernel makes block after block, held by the batches they went to.</summary>
public sealed unsafe class TextRoomTests
{
    private static readonly Schema s_schema = new([new Field("t", StringViewType.Default, true)], null);

    private static StringViewArray Texts(IEnumerable<string?> texts)
    {
        StringViewArray.Builder builder = new();
        foreach (string? text in texts) _ = text is null ? builder.AppendNull() : builder.Append(text);
        return builder.Build();
    }

    /// <summary>Blocks of any size, some kept by a batch (held or copied), some by none: every batch has its strings, also once all else is gone.</summary>
    [Fact]
    public void Strings_StayAsTheyWereMade()
    {
        Random random = new(5);
        List<(RecordBatch Batch, List<string?> Expected)> made = [];
        for (int round = 0; round < 40; round++)
        {
            using BlockScratch scratch = new();
            using TextRoom joined = new();
            using MapMemo cased = new();
            using BlockAppender appender = new(new Schema([s_schema.GetFieldByIndex(0), new Field("u", StringViewType.Default, true)], null));
            List<string?> expected = [];
            for (int block = 0; block < 60; block++)
            {
                scratch.Reset();
                int length = random.Next(4) == 0 ? 3000 : random.Next(0, 80);
                string?[] texts = [.. Enumerable.Range(0, random.Next(1, 200)).Select(i => random.Next(5) == 0 ? null : new string((char)('a' + random.Next(26)), random.Next(2) == 0 ? length : random.Next(20)))];
                using StringViewArray array = Texts(texts);
                using ArrowBlocks blocks = new();
                blocks.Open([array], views: true);
                ColumnBlock given = blocks.Block(0, 0, texts.Length, scratch);
                ColumnBlock[] columns = [TextBlocks.Concat([given, given], texts.Length, scratch, joined), TextBlocks.Cased(given, false, scratch, cased)];
                if (random.Next(3) == 0) continue; // kept by no one: the next strings may take their place
                appender.Append(columns, texts.Length, scratch, share: random.Next(4) != 0);
                foreach (string? text in texts) expected.AddRange([text + text, text?.ToUpperInvariant()]);
                if (random.Next(8) != 0) continue;
                made.Add((appender.Take(), expected));
                expected = [];
            }
            made.Add((appender.Take(), expected));
        }
        foreach (var (batch, expected) in made)
        {
            using (batch)
            {
                for (int c = 0; c < 2; c++)
                {
                    StringViewArray texts = (StringViewArray)batch.Column(c);
                    Assert.Equal(expected.Where((_, i) => i % 2 == c), Enumerable.Range(0, batch.Length).Select(i => texts.IsNull(i) ? null : texts.GetString(i)));
                }
            }
        }
    }

    /// <summary>What was made of a dictionary's entries is held by the rows that have it, whatever dictionaries come after it.</summary>
    [Fact]
    public void StringsOfEntries_StayAsTheyWereMade()
    {
        Random random = new(7);
        using BlockScratch scratch = new();
        using MapMemo memo = new();
        List<(RecordBatch Batch, string?[] Expected)> made = [];
        Schema schema = new([new Field("u", StringViewType.Default, true)], null);
        for (int round = 0; round < 60; round++)
        {
            string?[] texts = [.. Enumerable.Range(0, random.Next(1, 300)).Select(i => random.Next(6) == 0 ? null : new string((char)('a' + random.Next(26)), random.Next(40)))];
            using StringViewArray array = Texts(texts);
            using ArrowBlocks blocks = new();
            blocks.Open([array], views: true);
            using BlockAppender appender = new(schema);
            List<string?> expected = [];
            long id = ArrowBlocks.NextDictionary();
            for (int block = 0; block < 6; block++)
            {
                scratch.Reset();
                ColumnBlock entries = blocks.Block(0, 0, texts.Length, scratch);
                int[] at = [.. Enumerable.Range(0, 100).Select(_ => random.Next(texts.Length))];
                fixed (int* indices = at)
                {
                    ColumnBlock given = ColumnBlock.Flat(StorageType.Views, indices, null, at.Length);
                    (given.Encoding, given.EntriesId) = (BlockEncoding.Dictionary, id);
                    given.Entries = &entries;
                    appender.Append([TextBlocks.Cased(given, false, scratch, memo)], at.Length, scratch, share: random.Next(4) != 0);
                }
                expected.AddRange(at.Select(a => texts[a]?.ToUpperInvariant()));
            }
            made.Add((appender.Take(), [.. expected]));
        }
        Assert.Equal(60, memo.Dictionaries);
        foreach (var (batch, expected) in made)
        {
            using (batch)
            {
                StringViewArray texts = (StringViewArray)batch.Column(0);
                Assert.Equal(expected, Enumerable.Range(0, batch.Length).Select(i => texts.IsNull(i) ? null : texts.GetString(i)));
            }
        }
    }

    /// <summary>Blocks that go on in the same memory are one data buffer of the batch, not one each.</summary>
    [Fact]
    public void ABatch_HasABufferForEachMemory()
    {
        using BlockScratch scratch = new();
        using MapMemo memo = new();
        using BlockAppender appender = new(s_schema);
        using StringViewArray array = Texts(Enumerable.Repeat("a text of thirty bytes, or more", 1000));
        using ArrowBlocks blocks = new();
        blocks.Open([array], views: true);
        for (int block = 0; block < 100; block++)
        {
            scratch.Reset();
            appender.Append([TextBlocks.Cased(blocks.Block(0, 0, 1000, scratch), false, scratch, memo)], 1000, scratch);
        }
        using RecordBatch batch = appender.Take();
        Assert.InRange(batch.Column(0).Data.Buffers.Length - 2, 2, 12); // 3 MB: 64 KB, then twice as much each, up to 1 MB
        StringViewArray texts = (StringViewArray)batch.Column(0);
        for (int i = 0; i < batch.Length; i += 997) Assert.Equal("A TEXT OF THIRTY BYTES, OR MORE", texts.GetString(i));
    }

    [Fact]
    public void WhatNoOneHolds_IsWrittenOver()
    {
        using TextRoom room = new();
        room.Begin(1000, out byte* first, out int start);
        Assert.Equal(0, start);
        room.End(900);
        room.Begin(1000, out byte* again, out start);
        Assert.Equal(0, start);
        Assert.True(first == again);
        BytesBuffer held = room.End(800);
        held.Owner!.AddBuffer();
        room.Begin(1000, out again, out start);
        Assert.True(first == again && start == 800);
        room.End(1200);
        held.Owner.Release();
        room.Begin(1 << 20, out _, out start); // more than there is room for
        Assert.Equal(0, start);
        room.End(0);
    }
}
