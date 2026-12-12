using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;

namespace Sazanami.Tests;

/// <summary>
/// Binaries and text into fixed-size binaries (<see cref="ArrowConversionRules.FixedBytes"/>, UUIDs at
/// <see cref="ArrowConversionRules.UuidPaths"/>), and nulls a null struct implies below it (<see cref="ArrowNulls"/>).
/// </summary>
public class ArrowFixedBytesTests
{
    private const string Uuid = "8c5e2f1a-0b3c-4d5e-8f60-718293a4b5c6";
    private static readonly byte[] UuidBytes = Convert.FromHexString("8c5e2f1a0b3c4d5e8f60718293a4b5c6");

    private static ArrowConversion Compile(IArrowType from, IArrowType to, ArrowConversionRules rules, string root = "c")
    {
        Assert.True(ArrowWidening.TryCompile(from, to, rules, root, out ArrowConversion? conversion, out ArrowConversionError? error), error?.Message);
        return conversion;
    }

    private static BinaryArray Binaries(params byte[]?[] values)
    {
        var b = new BinaryArray.Builder();
        foreach (byte[]? v in values)
        {
            if (v is null) b.AppendNull();
            else b.Append(v.AsSpan());
        }
        return b.Build(PooledArrowAllocator.Instance);
    }

    private static StringArray Texts(params string?[] values)
    {
        var b = new StringArray.Builder();
        foreach (string? v in values) b.Append(v);
        return b.Build(PooledArrowAllocator.Instance);
    }

    /// <summary>The values as hex, "null" for a null.</summary>
    private static string[] Hex(IArrowArray array)
    {
        var f = (FixedSizeBinaryArray)array;
        return [.. Enumerable.Range(0, f.Length).Select(i => f.IsNull(i) ? "null" : Convert.ToHexString(f.GetBytes(i)))];
    }

    [Fact]
    public void Binaries_become_fixed_size_only_with_the_rule_and_only_of_their_width()
    {
        Assert.False(ArrowWidening.CanConvert(BinaryType.Default, new FixedSizeBinaryType(4), default));
        Assert.False(ArrowWidening.CanConvert(StringType.Default, new FixedSizeBinaryType(16), new(FixedBytes: true))); // text only into uuids
        using BinaryArray source = Binaries([1, 2, 3, 4], null, [5, 6, 7, 8]);
        using IArrowArray fixedSize = Compile(BinaryType.Default, new FixedSizeBinaryType(4), new(FixedBytes: true)).Convert(source);
        Assert.Equal(["01020304", "null", "05060708"], Hex(fixedSize));

        using BinaryArray wrong = Binaries([1, 2]);
        var e = Assert.Throws<ArrowValueException>(() => Compile(BinaryType.Default, new FixedSizeBinaryType(4), new(FixedBytes: true)).Convert(wrong));
        Assert.Equal(("c", "has a value of 2 bytes (0x0102); every value must have 4 bytes"), (e.Path, e.Message));
    }

    [Fact]
    public void Uuids_take_their_bytes_or_their_canonical_text_at_their_paths()
    {
        var rules = new ArrowConversionRules(FixedBytes: true, UuidPaths: new HashSet<string> { "c", "s.u" });
        using StringArray text = Texts(Uuid, Uuid.ToUpperInvariant(), null);
        using IArrowArray fromText = Compile(StringType.Default, new FixedSizeBinaryType(16), rules).Convert(text);
        Assert.Equal([Convert.ToHexString(UuidBytes), Convert.ToHexString(UuidBytes), "null"], Hex(fromText));
        // Binaries: 16 bytes as they are, 36 as text.
        using BinaryArray bytes = Binaries(UuidBytes, System.Text.Encoding.UTF8.GetBytes(Uuid));
        using IArrowArray fromBytes = Compile(BinaryType.Default, new FixedSizeBinaryType(16), rules).Convert(bytes);
        Assert.Equal([Convert.ToHexString(UuidBytes), Convert.ToHexString(UuidBytes)], Hex(fromBytes));
        // Not at a uuid path: 36 bytes are refused as any fixed(16) value.
        using BinaryArray textBytes = Binaries(System.Text.Encoding.UTF8.GetBytes(Uuid));
        Assert.Throws<ArrowValueException>(() => Compile(BinaryType.Default, new FixedSizeBinaryType(16), rules, "other").Convert(textBytes));

        // Text is never taken as bytes, though it has 16 of them.
        foreach (string bad in (string[])["8c5e2f1a0b3c4d5e8f60718293a4b5c6", "{8c5e2f1a-0b3c-4d5e-8f60-718293a4b5c6}", "8c5e2f1a-0b3c-4d5e-8f60-718293a4b5cz", "x",
                     "abcdefghijklmnop"])
        {
            using StringArray one = Texts(bad);
            var e = Assert.Throws<ArrowValueException>(() => Compile(StringType.Default, new FixedSizeBinaryType(16), rules).Convert(one));
            Assert.StartsWith($"has the value '{bad}', which is not a UUID", e.Message);
        }
        using BinaryArray short3 = Binaries([1, 2, 3]);
        Assert.StartsWith("has the value of 3 bytes (0x010203), which is not a UUID",
            Assert.Throws<ArrowValueException>(() => Compile(BinaryType.Default, new FixedSizeBinaryType(16), rules).Convert(short3)).Message);

        // Below a struct, by path.
        var structType = new StructType([new Field("u", StringType.Default, true)]);
        var target = new StructType([new Field("u", new FixedSizeBinaryType(16), true)]);
        using StringArray inner = Texts(Uuid);
        using var s = new StructArray(structType, 1, [inner], ArrowBuffer.Empty, 0);
        using IArrowArray converted = Compile(structType, target, rules, "s").Convert(s);
        Assert.Equal([Convert.ToHexString(UuidBytes)], Hex(((StructArray)converted).Fields[0]));
    }

    [Fact]
    public void A_null_struct_makes_the_values_below_it_null()
    {
        // s: [{t: {k: 1}}, null, {t: null}, {t: {k: 4}}]; the slots below null structs hold values (as a writer may leave them).
        using Int32Array k = new Int32Array.Builder().Append(1).Append(2).Append(3).Append(4).Build(PooledArrowAllocator.Instance);
        var tType = new StructType([new Field("k", Int32Type.Default, true)]);
        using var t = new StructArray(tType, 4, [k], new ArrowBuffer((byte[])[0b1011]), 1);
        var sType = new StructType([new Field("t", tType, true)]);
        using var s = new StructArray(sType, 4, [t], new ArrowBuffer((byte[])[0b1101]), 1);

        using IArrowArray masked = ArrowNulls.NullWhereAncestorsNull(k, [s, t], out bool owned);
        Assert.True(owned);
        var values = (Int32Array)masked;
        Assert.Equal([1, null, null, 4], Enumerable.Range(0, 4).Select(i => values.GetValue(i)));
        Assert.Equal(2, masked.NullCount);

        // No null above a valid value: the value itself.
        using var all = new StructArray(tType, 4, [k], ArrowBuffer.Empty, 0);
        Assert.Same(k, ArrowNulls.NullWhereAncestorsNull(k, [all], out bool kept));
        Assert.False(kept);
    }
}
