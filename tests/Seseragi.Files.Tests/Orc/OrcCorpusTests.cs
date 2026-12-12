using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Orc;
using Xunit.Abstractions;

namespace Seseragi.Files.Tests.Orc;

/// <summary>
/// The ORC oracle corpus (opt-in: <c>SESERAGI_ORC_CORPUS</c>, the directory <c>tools/orc/gen_corpus.py</c> and
/// <c>oracle_examples.py</c> fill): every file pyarrow wrote (every type, file versions 0.11 and 0.12, every codec pyarrow
/// writes, run-length versions 1 and 2, direct and dictionary strings, many stripes) and every Apache ORC example
/// (written by ORC Java and C++ since Hive 0.11) reads value for value as pyarrow reads it: types, nulls and values
/// (floats to the bit). Unions are compared member by member (pyarrow reads them as sparse unions, this reader as a
/// struct of the tag and a field per member).
/// </summary>
[Trait("Category", "Interop")]
public sealed class OrcCorpusTests(ITestOutputHelper output)
{
    private static readonly string? Corpus = Environment.GetEnvironmentVariable("SESERAGI_ORC_CORPUS");

    /// <summary>Files pyarrow reads but this reader refuses (each its own test).</summary>
    private static readonly HashSet<string> Refused = ["encrypted__sample1", "encrypted__sample2", "decimal64_v2", "decimal64_v2_cplusplus", "version1999",
        "orc-file-11-format"];

    [Fact]
    public void Every_file_reads_as_pyarrow_reads_it()
    {
        if (string.IsNullOrEmpty(Corpus)) return;
        List<(string Orc, string Expected)> cases = [];
        foreach (string orc in Directory.GetFiles(Path.Combine(Corpus, "pyarrow"), "*.orc").Order())
        {
            string expected = Path.ChangeExtension(orc, ".arrow");
            if (File.Exists(expected)) cases.Add((orc, expected));
        }
        string examples = Path.Combine(Corpus, "download", "orc", "examples");
        foreach (string expected in Directory.GetFiles(Path.Combine(Corpus, "expected-examples"), "*.arrow").Order())
        {
            string name = Path.GetFileNameWithoutExtension(expected);
            if (Refused.Contains(name)) continue;
            cases.Add((Path.Combine(examples, name.Replace("__", "/") + ".orc"), expected));
        }
        Assert.True(cases.Count >= 59, $"{cases.Count} corpus files found");
        List<string> failures = [];
        foreach (var (orc, expected) in cases)
        {
            try
            {
                OrcOracle.Compare(orc, expected);
            }
            catch (Exception e)
            {
                failures.Add($"{Path.GetFileName(orc)}: {e.GetType().Name}: {e.Message.Split('\n')[0]}");
            }
        }
        foreach (string failure in failures) output.WriteLine(failure);
        Assert.True(failures.Count == 0, $"{failures.Count} of {cases.Count} files differ:\n{string.Join('\n', failures)}");
    }

    /// <summary>
    /// Hive 0.11's decimals have no precision: pyarrow reads them as decimal(38, 6), and it and ORC Java cut a value of
    /// scale 7 down to 6 digits. This reader refuses the value instead, naming the way out, and reads it exactly with a
    /// wider decimal asked for (a dataset's given schema); cut to 6 digits it is what the others read.
    /// </summary>
    [Fact]
    public void Hive_011_decimals_beyond_scale_6_are_refused_and_read_exactly_when_asked()
    {
        if (string.IsNullOrEmpty(Corpus)) return;
        string orc = Path.Combine(Corpus, "download", "orc", "examples", "orc-file-11-format.orc");
        string expected = Path.Combine(Corpus, "expected-examples", "orc-file-11-format.arrow");
        using (OrcFile file = OrcFile.Open(orc))
        using (OrcReader reader = file.OpenReader())
        {
            var e = Assert.Throws<OrcFormatException>(() => reader.ReadBatches().ToList());
            Assert.Contains("'decimal1'", e.Message);
            Assert.Contains("123456786547456 × 10^-7", e.Message);
            Assert.Contains("does not fit decimal(38, 6) exactly", e.Message);
        }
        var wider = new OrcReadOptions { Types = new Dictionary<string, IArrowType> { ["decimal1"] = new Decimal128Type(38, 10) } };
        OrcOracle.Compare(orc, expected, wider, cut: "decimal1");
    }
}
