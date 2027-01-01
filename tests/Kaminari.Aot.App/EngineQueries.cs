using System.Globalization;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Kaminari.Inazuma;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Seseragi.Files.Parquet;
using Microsoft.FSharp.Collections;

/// <summary>
/// SQL over a Parquet file from the text to the rows on the managed engine: the app runs it under Native AOT, its tests
/// under the JIT, and both must write the same.
/// </summary>
internal static class EngineQueries
{
    /// <summary>What the engine runs, then what it refuses (by name).</summary>
    private static readonly string[] Queries =
    [
        "SELECT * FROM sales",
        "SELECT Id, Price * 2 AS Twice, Note FROM sales WHERE Lots > 3 AND Open",
        "SELECT Id, CASE WHEN Lots IS NULL THEN -1 WHEN Lots > 40 THEN 1 ELSE Lots END AS Lots, COALESCE(Note, 'none') AS Note FROM sales WHERE NOT (Id % 7 = 0)",
        "SELECT Id, Price / Id AS PerId, Lots + 1 AS More, CAST(Lots AS BIGINT) AS Big FROM sales WHERE Price BETWEEN 10 AND 20 OR Note IS NULL",
        "SELECT Note, At, Fee FROM sales WHERE Note LIKE 'note 1%' AND At >= TIMESTAMP '2026-01-01 05:00:00'",
        "SELECT Id FROM sales WHERE Note IN ('note 3', 'a note that is longer than twelve bytes 12') AND Lots NOT IN (1, 2)",
        "SELECT Id, Lots > 10 AS Many, 'constant text beyond a view' AS Text FROM sales LIMIT 5 OFFSET 2990",
        "SELECT 1 AS One FROM sales LIMIT 3",
        "WITH RECURSIVE t(Id, Notes) AS (SELECT Id, Note FROM sales WHERE Id = 1 UNION SELECT s.Id, t.Notes || s.Note FROM t JOIN sales s ON s.Id = t.Id * 3 WHERE s.Note IS NOT NULL) SELECT * FROM t ORDER BY Id",
        "SELECT Id FROM sales WHERE Id < 0",
        "SELECT Id, Fee * 0.07 AS Tax, (1 - Fee) * (1 + Fee) AS Charge, Fee / 3 AS Third, CASE WHEN Id > 7 THEN Fee * Lots ELSE 0 END AS Total FROM sales WHERE Fee BETWEEN 0.06 - 0.01 AND 0.06 + 2.5",
        "SELECT sum(Lots) FROM sales",
        "SELECT Id, Note FROM sales WHERE Id < 40 ORDER BY Price DESC, Note NULLS FIRST",
        "SELECT Open, Lots % 3 AS Part, count(*) AS Many, count(Note) AS Noted, sum(Lots) AS Lots, sum(Fee) AS Fees, avg(Fee) AS Fee, avg(Price) AS Price, min(At) AS First, max(Price) AS Most FROM sales WHERE Id > 100 GROUP BY Open, Lots % 3 HAVING count(*) > 400 ORDER BY 1, 2 NULLS LAST",
        "SELECT Note, sum(Fee * (1 - Fee)) AS Total FROM sales GROUP BY Note ORDER BY Total DESC, Note LIMIT 7",
        "SELECT max(Fee), sum(Price), count(*) FROM sales WHERE Id < 0",
        "SELECT min(Note), max(Note), count(DISTINCT Lots), max(abs(Lots - 30)), min(abs(Fee - 2.5)), max(abs(Price - 20)) FROM sales",
        "SELECT Lots, min(Note) AS Least, max(Note) AS Most FROM sales GROUP BY Lots ORDER BY Lots NULLS FIRST LIMIT 9",
        "SELECT Id, (SELECT Note FROM sales WHERE Id = 5) AS One FROM sales WHERE Id < 3",
        "SELECT upper(Note) AS Loud, lower('ÜBER') AS Low, concat('note: ', Note, ' of ', Note) AS Twice, Note || '!' AS Cried, round(Fee, 1) AS Fee, round(Price * 1.337, 2) AS Price, At + INTERVAL '5' DAY > TIMESTAMP '2026-01-07 00:00:00' AS Late FROM sales WHERE Id % 3 = 0",
        "SELECT Lots, round(stddev(Price), 9) AS Spread, round(var_pop(Lots), 9) AS None FROM sales GROUP BY Lots ORDER BY Lots NULLS FIRST LIMIT 9",
        "SELECT sum(DISTINCT Lots), count(DISTINCT Lots) FROM sales",
        "SELECT length(Note), Fee * 2 FROM sales",
        "SELECT stddev(DISTINCT Price) OVER (ORDER BY Id ROWS 2 PRECEDING) FROM sales",
        "SELECT Id, median(Price) OVER w AS Middle, mad(Price) OVER w AS Apart, mode(Lots) OVER w AS Most, count(DISTINCT Lots) OVER w AS Many, len(max(Price, 3) OVER w) AS Dear, len(approx_top_k(Lots, 2) OVER w) AS Often, cardinality(histogram(Lots) OVER w) AS Kinds FROM sales WINDOW w AS (ORDER BY Id ROWS 9 PRECEDING) ORDER BY Id LIMIT 9",
        "SELECT Open, round(skewness(Price * Price), 6) AS Leans, fsum(Price) AS Total, round(entropy(Lots), 9) AS Bits, histogram(Lots % 3)[1]::BIGINT AS Often, approx_top_k(Lots % 3, 2)[2] AS Most, mad(Price) AS Apart FROM sales GROUP BY Open ORDER BY Open",
        "SELECT Id, round(kurtosis_pop(Price) OVER (ORDER BY Id ROWS 9 PRECEDING), 6) AS Ends, favg(Price) OVER (ORDER BY Id) AS Mean, len(list(Lots) OVER (ORDER BY Id ROWS 1 PRECEDING)) AS Near, arg_max(Note, Price) OVER (ORDER BY Id ROWS 3 PRECEDING) AS Dear FROM sales ORDER BY Id LIMIT 9",
        "SELECT Id, regexp_replace(Note, '([a-z]+) ([0-9]+)', '\\2 \\1') AS Turned, regexp_extract(Note, '\\d+$') AS Last, array_to_string(regexp_extract_all(Note, '[aeiou].', 0), ';') AS Vowels, array_to_string(regexp_split_to_array(Note, '[ei]+'), ';') AS Parts, substring_index(Note, ' ', -2) AS Behind, Note LIKE '%_1_' AS Shaped FROM sales WHERE regexp_matches(Note, '^n.*[13-5]$') ORDER BY Id LIMIT 20",
        "SELECT Lots, round(corr(Price, Id), 6) AS Together, round(regr_slope(Price, Id), 9) AS Slope, first(Note ORDER BY Id DESC) AS Last FROM sales GROUP BY ALL ORDER BY ALL LIMIT 9",
        "SELECT Id FROM sales WHERE (Lots, Id) IN (SELECT max(Lots), max(Id) FROM sales GROUP BY Open) OR regexp_matches(Note, 'E 1(1|2)$', 'i') ORDER BY 1 LIMIT 50",
        "SELECT Open, round(stddev(DISTINCT Price), 9) AS Spread, median(DISTINCT Lots) AS Middle, quantile_disc(DISTINCT Fee, 0.3) AS Part FROM sales GROUP BY Open ORDER BY Open",
        "SELECT Lots, array_to_string(list_transform(list_filter(array_agg(Note ORDER BY Id), x -> length(x) > 7), x -> upper(x)), ';') AS Notes, len(CASE WHEN Lots > 30 THEN array_agg(Id) ELSE [1, 2] END) AS Many FROM sales GROUP BY Lots ORDER BY Lots NULLS FIRST LIMIT 9",
        "SELECT Id, arg_max(Note, Id) OVER (PARTITION BY Lots) AS Last, list_max(list_transform(array_agg(Id) OVER (PARTITION BY Lots), lambda x: x * 2)) AS Most FROM sales ORDER BY Id LIMIT 9",
        "SELECT Id, round([Price, Fee, 1]::FLOAT[] <-> [3.5, 0.25, 1]::FLOAT[], 3) AS Far, round(list_cosine_similarity([Price, Id + 1], [1, 2]), 6) AS Alike FROM sales ORDER BY [Price, Fee, 1]::FLOAT[] <-> [3.5, 0.25, 1]::FLOAT[], Id LIMIT 9",
    ];

    /// <summary>Each query's text and what it gave, over a file of rows written to <paramref name="directory"/>.</summary>
    public static string Run(string directory)
    {
        string path = Path.Combine(directory, "sales.parquet");
        ParquetWriter.WriteRows(path, Enumerable.Range(0, 3000).Select(static i => new Sale(i, i % 50 / 2.0, i % 9 == 0 ? null : i % 60, i % 3 != 0,
            i % 11 == 0 ? null : i % 5 == 0 ? $"a note that is longer than twelve bytes {i % 40}" : $"note {i % 40}", new DateTime(2026, 1, 1).AddMinutes(i), i % 100 / 4m)),
            new ParquetWriteOptions { RowGroupRows = 1100 });
        using ParquetSource sales = new("sales", path);
        SqlCatalog catalog = new();
        catalog.Register("sales", sales);
        StringBuilder text = new();
        foreach (string query in Queries)
        {
            text.Append(query).Append('\n');
            try
            {
                var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, SqlPlans.Backend.Instance, query);
                Write(CompiledQuery.Create(plan, sources, inOrder: inOrder), text);
            }
            catch (UnsupportedPlanException e)
            {
                text.Append(e.Message).Append('\n');
            }
        }
        return text.ToString();
    }

    private static void Write(CompiledQuery query, StringBuilder text)
    {
        text.AppendJoin('\t', query.Schema.FieldsList.Select(static f => $"{f.Name}:{f.DataType.Name}")).Append('\n');
        using IBatchStream rows = query.Execute();
        while (rows.ReadNextRecordBatch() is { } batch)
        {
            using (batch)
            {
                for (int i = 0; i < batch.Length; i++) text.AppendJoin('\t', Enumerable.Range(0, batch.ColumnCount).Select(c => Value(batch.Column(c), i))).Append('\n');
            }
        }
    }

    private static string Value(IArrowArray array, int i) => array.IsNull(i) ? "null" : array switch
    {
        BooleanArray a => a.GetValue(i) == true ? "true" : "false",
        Int32Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
        Int64Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
        DoubleArray a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
        FloatArray a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
        Decimal128Array a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
        TimestampArray a => a.GetValue(i)!.Value.ToString(CultureInfo.InvariantCulture),
        StringViewArray a => a.GetString(i),
        _ => throw new NotSupportedException(array.Data.DataType.Name),
    };
}

[Kaminari.Sazanami.FrameRow]
public sealed record Sale(int Id, double Price, int? Lots, bool Open, string? Note, DateTime At, decimal Fee);

/// <summary>A Parquet file as the engine's source.</summary>
internal sealed class ParquetSource(string name, string path) : IBatchSource, IDisposable
{
    private readonly ParquetFile _file = ParquetFile.Open(path);

    public string Name => name;

    public LogicalSchema Schema => field ??= new(ListModule.OfSeq(_file.Schema.FieldsList.Select(static f => new LogicalField(f.Name, LogicalType.NewArrow(f.DataType), f.IsNullable))));

    public IBatchStream Open(IReadOnlyList<int> columns)
    {
        ParquetReader reader = _file.OpenReader(new ParquetReadOptions { Columns = [.. columns.Select(c => _file.Schema.FieldsList[c].Name)] });
        return new Batches(reader, reader.ReadBatches().GetEnumerator());
    }

    public void Dispose() => _file.Dispose();

    private sealed class Batches(ParquetReader reader, IEnumerator<RecordBatch> batches) : IBatchStream
    {
        public Schema Schema => reader.Schema;

        public ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default) => new(ReadNextRecordBatch(cancellationToken));

        public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default) => batches.MoveNext() ? batches.Current : null;

        public void Dispose()
        {
            batches.Dispose();
            reader.Dispose();
        }
    }
}
