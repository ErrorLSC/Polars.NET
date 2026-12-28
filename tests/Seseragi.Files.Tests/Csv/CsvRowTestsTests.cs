using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Filters;
using Kaminari.Seseragi.Files.Csv;

namespace Seseragi.Files.Tests.Csv;

/// <summary>
/// Tests of rows beside a CSV reader's filter (<see cref="CsvReadOptions.RowTests"/>): asked of the rows the filter keeps, and what they leave out is neither
/// delivered nor decoded. What a read gives with a test is what it gives without one, the rows the test leaves out taken away.
/// </summary>
public sealed class CsvRowTestsTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("seseragi-csv-tests-").FullName;

    public void Dispose() => Directory.Delete(_root, recursive: true);

    private static readonly Schema s_schema = new([new Field("id", Int64Type.Default, true), new Field("key", Int32Type.Default, true), new Field("name", StringViewType.Default, true),
        new Field("day", Date32Type.Default, true), new Field("price", DoubleType.Default, true), new Field("note", StringType.Default, true)], null);

    // Every seventh key is null; names repeat, some quoted with a separator and a line end inside.
    private static string Text(int rows)
    {
        StringBuilder text = new("id,key,name,day,price,note\n");
        for (int i = 0; i < rows; i++) text.Append($"{i},{(i % 7 == 6 ? "" : $"{i * 31 % 100}")},{(i % 5 == 0 ? $"\"n,{i % 13}\n\"" : $"name number {i % 13}")},2024-{1 + i % 12:D2}-{1 + i % 28:D2},{i * 0.25},note {i}\n");
        return text.ToString();
    }

    private static List<string?[]> Rows(string text, CsvReadOptions options)
    {
        using CsvReader reader = CsvReader.Open(Encoding.UTF8.GetBytes(text), options);
        return RowMarks.Rows(reader.ReadBatches());
    }

    private static readonly ScalarExpr s_some = ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("price"), ScalarExpr.NewLiteral(LiteralValue.NewFloat64(400)));

    // The key as it is filtered by, and tested: its values are the filter's.
    private static readonly ScalarExpr s_keys = ScalarExpr.NewBinary(BinaryOp.Lt, ScalarExpr.NewColumn("key"), ScalarExpr.NewLiteral(LiteralValue.NewInt64(60)));

    public static TheoryData<string, int, int> Ways()
    {
        TheoryData<string, int, int> ways = [];
        foreach (string way in (string[])["key", "name", "day", "note", "key,name", "none", "all"])
        {
            foreach (var (unit, batch) in ((int, int)[])[(1 << 20, 65536), (1 << 20, 37), (900, 1000), (40, 64)]) ways.Add(way, unit, batch);
        }
        return ways;
    }

    [Theory]
    [MemberData(nameof(Ways))]
    public void WhatATestLeavesOut_IsWhatIsMissing(string way, int unit, int batch)
    {
        string text = Text(3000);
        string[] tested = way is "none" or "all" ? ["key"] : way.Split(',');
        Func<string?[], bool> kept = way switch
        {
            "none" => static _ => false,
            "all" => static _ => true,
            "day" => static v => v[0]!.EndsWith('3'),
            "note" => static v => v[0]!.EndsWith("17"),
            "name" => static v => v[0]!.Contains('1'),
            _ => static v => v[0] is { } key && int.Parse(key) % 10 == 3,
        };
        foreach (ScalarExpr? filter in (ScalarExpr?[])[null, s_some, s_keys])
        {
            foreach (string[]? columns in (string[]?[])[null, [.. tested, "id"]])
            {
                CsvReadOptions options = new() { Schema = s_schema, UnitBytes = unit, BatchSize = batch, Filter = filter, FilterRows = true, Columns = columns };
                List<string?[]> without = Rows(text, options);
                // (Delivered in the schema's order, whichever they are asked for in.)
                string[] given = [.. s_schema.FieldsList.Select(static f => f.Name).Where(n => columns?.Contains(n) != false)];
                int[] at = [.. tested.Select(c => System.Array.IndexOf(given, c))];
                List<string?[]> expected = [.. without.Where(row => kept([.. at.Select(a => row[a])]))];
                RowMarks test = new(s_schema, tested, kept);
                List<string?[]> rows = Rows(text, options with { RowTests = [test] });
                Assert.Equal(expected, rows);
                Assert.Equal(without.Count, test.Asked); // of the rows the filter keeps, and no others
                // The first rows of those left.
                Assert.Equal(expected.Take(50), Rows(text, options with { RowTests = [test], MaxRows = 50 }));
            }
        }
    }

    [Fact]
    public void SeveralTests_AreAllAsked_AndOneThatStops_LeavesTheRestAsTheyAre()
    {
        string text = Text(3000);
        CsvReadOptions options = new() { Schema = s_schema, UnitBytes = 900, FilterRows = true, MaxDegreeOfParallelism = 1 };
        List<string?[]> all = Rows(text, options);
        RowMarks third = new(s_schema, ["key"], static v => v[0] is { } key && int.Parse(key) % 3 == 0), ones = new(s_schema, ["name"], static v => v[0]!.Contains('1'));
        Assert.Equal(all.Where(static r => r[1] is { } key && int.Parse(key) % 3 == 0 && r[2]!.Contains('1')), Rows(text, options with { RowTests = [third, ones] }));
        // Once it asks no more, every row comes: some units read with it, the others as without one.
        RowMarks stopping = new(s_schema, ["key"], static _ => false) { StopsAfter = 1000 };
        List<string?[]> left = Rows(text, options with { RowTests = [stopping] });
        Assert.Equal(all.Skip((int)stopping.Asked), left);
        Assert.InRange(left.Count, 1, 2000);
    }

    [Fact]
    public void ATestThatCannotBeAnswered_OrSavesNothing_IsNotAsked()
    {
        string text = Text(300);
        RowMarks other = new(s_schema, ["key"], static _ => false) { Types = [Int64Type.Default] }, missing = new(s_schema, ["none"], static _ => false) { Types = [Int64Type.Default] }, stopped = new(s_schema, ["key"], static _ => false) { Stopped = true };
        CsvReadOptions options = new() { Schema = s_schema, FilterRows = true };
        Assert.Equal(300, Rows(text, options with { RowTests = [other, missing, stopped] }).Count);
        RowMarks key = new(s_schema, ["key"], static _ => false);
        Assert.Equal(300, Rows(text, options with { RowTests = [key], Columns = ["key"] }).Count);           // no other column to save
        Assert.Equal(300, Rows(text, options with { RowTests = [key], Columns = ["id", "name"] }).Count);    // its column is not read
        Assert.Equal(300, Rows(text, options with { RowTests = [key], RowIndexColumn = "row" }).Count);      // rows are numbered
        Assert.Equal(300, Rows(text, options with { RowTests = [key], FilterRows = false }).Count);
        Assert.Equal([0L, 0, 0, 0], [other.Asked, missing.Asked, stopped.Asked, key.Asked]);
    }

    [Theory]
    [InlineData(1 << 20)]
    [InlineData(200)]
    public void AValueOfTheWrongType_FailsInARowKept_AndInTheTestedColumnOfAnyRow(int unit)
    {
        // Row 200 (id 199): key 199 * 31 % 100 = 69.
        string text = Text(300);
        CsvReadOptions options = new() { Schema = s_schema, UnitBytes = unit, FilterRows = true };
        string price = text.Replace(",49.75,note 199", ",x,note 199"), key = text.Replace("\n199,69,", "\n199,x,");
        RowMarks without = new(s_schema, ["key"], static v => v[0] != "69"), with = new(s_schema, ["key"], static v => v[0] == "69"), none = new(s_schema, ["key"], static _ => false);
        Assert.Equal(297, Rows(price, options with { RowTests = [without] }).Count);
        Assert.StartsWith("Row 200 ", Assert.Throws<CsvValueException>(() => Rows(price, options with { RowTests = [with] })).Message);
        Assert.StartsWith("Row 200 ", Assert.Throws<CsvValueException>(() => Rows(key, options with { RowTests = [none] })).Message);
        // An earlier row's comes first; past the rows asked for nothing fails.
        string both = key.Replace(",12.25,note 49", ",x,note 49"); // key 19
        Assert.StartsWith("Row 50 ", Assert.Throws<CsvValueException>(() => Rows(both, options with { RowTests = [new RowMarks(s_schema, ["key"], static v => v[0] == "19")] })).Message);
        Assert.StartsWith("Row 200 ", Assert.Throws<CsvValueException>(() => Rows(both, options with { RowTests = [none] })).Message);
        Assert.Single(Rows(key, options with { RowTests = [new RowMarks(s_schema, ["key"], static v => v[0] == "0")], MaxRows = 1 }));
        // Nor is a later row's told instead: the key of row 200 comes before the price of row 250.
        string later = key.Replace(",62.25,note 249", ",x,note 249");
        Assert.StartsWith("Row 200 ", Assert.Throws<CsvValueException>(() => Rows(later, options with { RowTests = [new RowMarks(s_schema, ["key"], static _ => true)] })).Message);
        // Where such values are nulls, they are.
        Assert.Equal(300, Rows(key, options with { RowTests = [new RowMarks(s_schema, ["key"], static _ => true)], IgnoreErrors = true }).Count);
    }

    [Fact]
    public void ADatesFormat_FoundInTheFile_IsTheSameWithATestAndWithout()
    {
        // Days first: known from the rows the types are inferred from, or only from a later one.
        foreach (int first in (int[])[0, 500])
        {
            StringBuilder text = new("id,day,note\n");
            for (int i = 0; i < 1000; i++) text.Append($"{i},{(i < first ? "" : $"{1 + i % 28:D2}/{1 + i % 12:D2}/2024")},n{i}\n");
            CsvReadOptions options = new() { UnitBytes = 700, FilterRows = true, SchemaOverrides = new Dictionary<string, IArrowType> { ["day"] = Date32Type.Default } };
            List<string?[]> all = Rows(text.ToString(), options);
            RowMarks days = new(s_schema, ["day"], static v => v[0] is { } day && day.EndsWith("05")), ids = new(s_schema, ["id"], static v => int.Parse(v[0]!) % 3 == 0) { Types = [Int64Type.Default] };
            // (A unit read before the format is known asks nothing of the days: rows may come that the test would leave out, never fewer.)
            List<string?[]> some = Rows(text.ToString(), options with { RowTests = [days] });
            Assert.Subset(all.Select(static r => string.Join('|', r)).ToHashSet(), some.Select(static r => string.Join('|', r)).ToHashSet());
            Assert.Equal(all.Where(static r => r[1]?.EndsWith("05") == true), some.Where(static r => r[1]?.EndsWith("05") == true));
            Assert.Equal(all.Where(static r => int.Parse(r[0]!) % 3 == 0), Rows(text.ToString(), options with { RowTests = [ids] }));
        }
    }

    [Fact]
    public void ADataset_AsksOfItsFilesColumns_NotOfThoseOfThePath()
    {
        foreach (int part in (int[])[1, 2])
        {
            Directory.CreateDirectory(Path.Combine(_root, $"key={part}"));
            File.WriteAllText(Path.Combine(_root, $"key={part}", "a.csv"), "id,key,note\n1,7,a\n2,8,b\n3,9,c\n");
        }
        using CsvDataset dataset = CsvDataset.Open(_root);
        Assert.Equal(["2", "2"], Ids(new RowMarks(s_schema, ["id"], static v => v[0] == "2")));
        RowMarks key = new(s_schema, ["key"], static _ => false) { Types = [Int64Type.Default] };
        Assert.Equal(6, Ids(key).Count);
        Assert.Equal(0, key.Asked);

        List<string?> Ids(IRowTest test)
        {
            using CsvDatasetReader reader = dataset.OpenReader(new CsvReadOptions { FilterRows = true, RowTests = [test] });
            return [.. RowMarks.Rows(reader.ReadBatches()).Select(static r => r[0])];
        }
    }
}
