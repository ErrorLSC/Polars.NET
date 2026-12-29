using System.Runtime.InteropServices;
using System.Text;
using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Filters;

namespace Sazanami.Tests;

/// <summary><see cref="ValueMap"/>: texts and numbers looked up, whatever the encoding of the block.</summary>
public unsafe class ValueMapTests
{
    // Alike in their first four bytes, in all but the last, and in their lengths; one is there twice.
    private static readonly string[] Keys = ["", "a", "abcd", "abcde", "abcdf", "a text of many bytes", "a text of many bytez", "a", "é"];

    private static byte[][] Bytes(IEnumerable<string> texts) => [.. texts.Select(Encoding.UTF8.GetBytes)];

    private static byte[][] Bytes(IEnumerable<int> numbers) => [.. numbers.Select(static n => MemoryMarshal.AsBytes([n]).ToArray())];

    private static ColumnBlock Texts(string?[] rows, BlockScratch scratch)
    {
        byte[] all = [.. rows.SelectMany(static r => Encoding.UTF8.GetBytes(r ?? ""))];
        byte* bytes = scratch.RentPointer<byte>(all.Length);
        all.CopyTo(new Span<byte>(bytes, all.Length));
        Int128* views = scratch.RentPointer<Int128>(rows.Length); // (a null's: left as it came, no view to follow)
        for (int i = 0, at = 0; i < rows.Length; i++)
        {
            if (rows[i] is not { } text) continue;
            byte[] value = Encoding.UTF8.GetBytes(text);
            views[i] = NativeBinaryViewBuilder.View(value, 0, at);
            at += value.Length;
        }
        ColumnBlock block = ColumnBlock.Flat(StorageType.Views, views, Valid(rows, scratch), rows.Length);
        block.Buffers = scratch.RentPointer<BytesBuffer>(1);
        *block.Buffers = new(bytes, all.Length);
        block.BufferCount = 1;
        return block;
    }

    private static ulong* Valid<T>(T[] rows, BlockScratch scratch)
    {
        ulong* valid = scratch.RentPointer<ulong>(Masks.Words(rows.Length));
        new Span<ulong>(valid, Masks.Words(rows.Length)).Clear();
        for (int i = 0; i < rows.Length; i++) if (rows[i] is not null) valid[i >> 6] |= 1UL << (i & 63);
        return valid;
    }

    private static bool Has(ReadOnlySpan<ulong> mask, int row) => (mask[row >> 6] >> (row & 63) & 1) != 0;

    [Fact]
    public void Texts_AreFound_InEveryEncoding()
    {
        using BlockScratch scratch = new();
        using ValueMap map = new(StorageType.Views, Bytes(Keys), StorageType.Int32, Bytes(Enumerable.Range(100, Keys.Length)));
        string?[] entries = [.. Keys, null, "ab", "abcdg", "a text of many bytex", "A"];
        string?[] rows = [.. Enumerable.Range(0, 150).Select(i => i % 11 == 0 ? null : entries[i * 5 % entries.Length])];
        int?[] expected = [.. rows.Select(static r => r is not null && Keys.IndexOf(r) is >= 0 and var at ? 100 + at : (int?)null)];

        ColumnBlock flat = Texts(rows, scratch);
        Check(flat);

        ColumnBlock* dictionary = scratch.RentPointer<ColumnBlock>(1);
        *dictionary = Texts(entries, scratch);
        int* indices = scratch.RentPointer<int>(rows.Length); // (a null row's names no entry)
        for (int i = 0; i < rows.Length; i++) indices[i] = i % 11 == 0 ? -1 : i * 5 % entries.Length;
        ColumnBlock encoded = ColumnBlock.Flat(StorageType.Views, indices, flat.Valid, rows.Length);
        encoded.Encoding = BlockEncoding.Dictionary;
        encoded.Entries = dictionary;
        Check(encoded);

        void Check(in ColumnBlock block)
        {
            Span<ulong> listed = scratch.RentMask(rows.Length);
            ColumnBlock found = map.Map(block, listed, scratch);
            for (int i = 0; i < rows.Length; i++)
            {
                Assert.Equal(expected[i] is not null, Has(listed, i));
                Assert.Equal(expected[i], found.Valid == null || Has(found.ValidWords, i) ? found.As<int>()[i] : null);
            }
        }
    }

    [Fact]
    public void Numbers_GiveTexts_AndAConstantIsEveryRows()
    {
        using BlockScratch scratch = new();
        using ValueMap map = new(StorageType.Int32, Bytes([7, -1, 7, int.MaxValue]), StorageType.Views, Bytes(["seven", "a name longer than a view holds", "never", ""]));
        int?[] rows = [.. Enumerable.Range(0, 70).Select(static i => (i % 5) switch { 0 => 7, 1 => -1, 2 => (int?)null, 3 => int.MaxValue, _ => i })];
        int* values = scratch.RentPointer<int>(rows.Length);
        for (int i = 0; i < rows.Length; i++) values[i] = rows[i] ?? 7; // (a null's is a key, and not looked up)
        Span<ulong> listed = scratch.RentMask(rows.Length);
        ColumnBlock found = map.Map(ColumnBlock.Flat(StorageType.Int32, values, Valid(rows, scratch), rows.Length), listed, scratch);
        ColumnBlock texts = BlockKernels.Flatten(found, StorageType.Views, scratch);
        for (int i = 0; i < rows.Length; i++)
        {
            string? expected = rows[i] switch { 7 => "seven", -1 => "a name longer than a view holds", int.MaxValue => "", _ => null };
            Assert.Equal(expected is not null, Has(listed, i));
            Assert.Equal(expected, texts.Valid == null || Has(texts.ValidWords, i) ? Encoding.UTF8.GetString(texts.Bytes(i)) : null);
        }

        ColumnBlock constant = ColumnBlock.Flat(StorageType.Int32, values, null, 3);
        constant.Encoding = BlockEncoding.Constant;
        texts = BlockKernels.Flatten(map.Map(constant, listed, scratch), StorageType.Views, scratch);
        Assert.All(Enumerable.Range(0, 3), i => Assert.Equal("seven"u8, texts.Bytes(i)));
        Assert.Equal(StorageType.Null, map.Map(ColumnBlock.Nulls(4), listed, scratch).Storage);
        Assert.Equal(0UL, listed[0]);
    }
}
