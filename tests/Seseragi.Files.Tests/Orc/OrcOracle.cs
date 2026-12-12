using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Ipc;
using Kaminari.Seseragi.Files.Orc;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// An ORC file compared with the table an oracle read from it (Arrow IPC): column names, types (unions aside), row
/// counts, and every value (floats to the bit; unions member by member, pyarrow reading them as sparse unions and this
/// reader as a struct of the tag and a field per member).
/// </summary>
internal static class OrcOracle
{
    public static void Compare(string orcPath, string expectedPath, OrcReadOptions? options = null, string? cut = null)
    {
        using OrcFile file = OrcFile.Open(orcPath);
        using IpcFile ipc = IpcFile.Open(expectedPath);
        using IpcReader expectedReader = ipc.OpenReader();
        List<RecordBatch> expected = [.. expectedReader.ReadBatches()];
        using OrcReader reader = file.OpenReader(options);
        List<RecordBatch> actual = [.. reader.ReadBatches()];
        try
        {
            Schema want = ipc.Schema;
            Assert.Equal(want.FieldsList.Select(f => f.Name), reader.Schema.FieldsList.Select(f => f.Name));
            Assert.Equal(expected.Sum(b => (long)b.Length), actual.Sum(b => (long)b.Length));
            Assert.Equal(file.RowCount, actual.Sum(b => (long)b.Length));
            for (int c = 0; c < want.FieldsList.Count; c++)
            {
                Field field = want.FieldsList[c];
                if (field.DataType is not UnionType && field.Name != cut) AssertSameType(field.DataType, reader.Schema.FieldsList[c].DataType, field.Name);
                List<string> wantValues = [.. Rows(expected, c)], gotValues = [.. Rows(actual, c)];
                // A decimal read wider, cut to the oracle's 6 digits.
                if (field.Name == cut) gotValues = [.. gotValues.Select(v => v == "null" ? v : v[..(v.IndexOf('.') + 7)])];
                for (int r = 0; r < wantValues.Count; r++)
                {
                    if (wantValues[r] != gotValues[r])
                        throw new Xunit.Sdk.XunitException($"column '{field.Name}' row {r}: expected {Cut(wantValues[r])}, read {Cut(gotValues[r])}");
                }
            }
        }
        finally
        {
            foreach (RecordBatch b in expected) b.Dispose();
            foreach (RecordBatch b in actual) b.Dispose();
        }
    }

    private static string Cut(string s) => s.Length > 300 ? s[..300] + "…" : s;

    private static void AssertSameType(IArrowType want, IArrowType got, string name)
    {
        string w = want.ToString() ?? "", g = got.ToString() ?? "";
        if (want is NestedType wn && got is NestedType gn)
        {
            Assert.Equal(wn.Fields.Count, gn.Fields.Count);
            for (int i = 0; i < wn.Fields.Count; i++) AssertSameType(wn.Fields[i].DataType, gn.Fields[i].DataType, $"{name}.{wn.Fields[i].Name}");
            Assert.Equal(want.TypeId, got.TypeId);
            return;
        }
        if (want is TimestampType wt && got is TimestampType gt)
        {
            Assert.True(wt.Unit == gt.Unit && wt.Timezone == gt.Timezone, $"{name}: expected {wt.Unit} {wt.Timezone}, read {gt.Unit} {gt.Timezone}");
            return;
        }
        if (want is Decimal128Type wd && got is Decimal128Type gd)
        {
            Assert.True(wd.Precision == gd.Precision && wd.Scale == gd.Scale, $"{name}: expected decimal({wd.Precision}, {wd.Scale}), read decimal({gd.Precision}, {gd.Scale})");
            return;
        }
        Assert.True(want.TypeId == got.TypeId, $"{name}: expected {w}, read {g}");
    }

    /// <summary>Column <paramref name="c"/>'s rows rendered (unions as the struct this reader makes of them; floats by their bits).</summary>
    private static IEnumerable<string> Rows(List<RecordBatch> batches, int c)
    {
        foreach (RecordBatch batch in batches)
        {
            IArrowArray column = batch.Column(c);
            for (int i = 0; i < batch.Length; i++) yield return Render(column, i);
        }
    }

    private static string Render(IArrowArray a, int i) => a switch
    {
        UnionArray u => Union(u, i),
        // A null union, or a member's null: the same for comparison.
        StructArray s when s.Data.DataType is StructType { Fields: [{ Name: "tag" }, ..] } && (s.IsNull(i) || UnionMemberNull(s, i)) => "null union",
        FloatArray f when !f.IsNull(i) => $"f32:{BitConverter.SingleToInt32Bits(f.GetValue(i)!.Value):X8}",
        DoubleArray d when !d.IsNull(i) => $"f64:{BitConverter.DoubleToInt64Bits(d.GetValue(i)!.Value):X16}",
        _ => ArrowRender.Value(a, i),
    };

    private static bool UnionMemberNull(StructArray s, int i)
    {
        var tag = (Int8Array)s.Fields[0];
        return tag.IsNull(i) || s.Fields[1 + tag.GetValue(i)!.Value].IsNull(i);
    }

    private static string Union(UnionArray u, int i)
    {
        int tag = u.TypeIds[i];
        IArrowArray member = u.Fields[tag];
        if (member.IsNull(i)) return "null union";
        var parts = u.Fields.Select((f, k) => $"field{k}: {(k == tag ? ArrowRender.Value(f, i) : "null")}");
        return "{tag: " + tag + ", " + string.Join(", ", parts) + "}";
    }
}
