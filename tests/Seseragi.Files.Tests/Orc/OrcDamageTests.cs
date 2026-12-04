using Apache.Arrow;
using Kaminari.Seseragi.Files.Orc;
using static Seseragi.Files.Tests.Orc.HandBuiltOrc;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// Damage no writer produces, in files built by hand (<see cref="HandBuiltOrc"/>), refused with
/// <see cref="OrcFormatException"/> naming it: list lengths beyond 2^31 items, encodings this reader does not read,
/// decimals beyond their precision (negative ones too), null map keys, null rows at the root.
/// </summary>
public class OrcDamageTests
{
    private static List<RecordBatch> Read(byte[] file)
    {
        using OrcFile orc = OrcFile.Open(file.AsMemory());
        using OrcReader reader = orc.OpenReader();
        return [.. reader.ReadBatches()];
    }

    private static string Refused(byte[] file) => Assert.Throws<OrcFormatException>(() => Read(file)).Message;

    [Fact]
    public void A_hand_built_file_reads()
    {
        byte[] file = File([new(Struct, [1], ["a"]), new(Int)], 3, [new(1, Data, Integers(true, 1, -2, 3))]);
        RecordBatch batch = Assert.Single(Read(file));
        Assert.Equal([1, -2, 3], ((Int32Array)batch.Column(0)).Values.ToArray());
        batch.Dispose();
    }

    [Fact]
    public void List_lengths_beyond_two_to_the_31_items_are_refused()
    {
        byte[] file = File([new(Struct, [1], ["l"]), new(List, [2]), new(Int)], 2,
            [new(1, Length, Integers(false, 1L << 40, 1)), new(2, Data, Integers(true, 7))]);
        Assert.Contains("list 0 has length 1099511627776", Refused(file));
    }

    [Fact]
    public void Encodings_this_reader_does_not_read_are_refused()
    {
        Node[] strings = [new(Struct, [1], ["s"]), new(Utf8)];
        Part[] one = [new(1, Length, Integers(false, 1)), new(1, Data, "a"u8.ToArray())];
        Assert.Contains("as encoding 9", Refused(File(strings, 1, one, new() { [1] = (9, 0) })));
        // A dictionary for an integer column.
        byte[] ints = File([new(Struct, [1], ["i"]), new(Int)], 1, [new(1, Data, Integers(false, 0))], new() { [1] = (DictionaryV2, 1) });
        Assert.Contains("encodes column 1 (Int) as DictionaryV2", Refused(ints));
    }

    [Fact]
    public void Decimals_beyond_their_precision_are_refused_negative_ones_too()
    {
        Node[] types = [new(Struct, [1], ["d"]), new(Dec, Precision: 5, Scale: 2)];
        string message = Refused(File(types, 2, [new(1, Data, Varints(12345, -100000)), new(1, Secondary, Integers(true, 2, 2))]));
        Assert.Contains("value 1 (-100000 × 10^-2) does not fit decimal(5, 2)", message);
        RecordBatch batch = Assert.Single(Read(File(types, 2, [new(1, Data, Varints(12345, -99999)), new(1, Secondary, Integers(true, 2, 2))])));
        Assert.Equal(["123.45", "-999.99"], [((Decimal128Array)batch.Column(0)).GetString(0), ((Decimal128Array)batch.Column(0)).GetString(1)]);
        batch.Dispose();
    }

    [Fact]
    public void Null_map_keys_are_refused()
    {
        byte[] file = File([new(Struct, [1], ["m"]), new(Map, [2, 3]), new(Int), new(Int)], 1,
        [
            new(1, Length, Integers(false, 2)),
            new(2, Present, Bits(true, false)), new(2, Data, Integers(true, 5)),
            new(3, Data, Integers(true, 1, 2)),
        ]);
        Assert.Contains("a map key is null", Refused(file));
    }

    [Fact]
    public void Null_rows_at_the_root_are_refused()
    {
        byte[] file = File([new(Struct, [1], ["a"]), new(Int)], 2, [new(0, Present, Bits(true, false)), new(1, Data, Integers(true, 1))]);
        Assert.Contains("1 null rows at its root", Refused(file));
    }
}
