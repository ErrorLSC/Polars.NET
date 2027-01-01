#nullable enable
using Kaminari.Seseragi.Lakehouse.Storage;
using System.Globalization;
using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Polars.CSharp.Linq;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Iceberg;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;
using ArrowSchema = Apache.Arrow.Schema;
using Polars.NET.Core.Storage;
using Polars.TestSupport;

namespace Polars.CSharp.Tests;

/// <summary>
/// Iceberg tables read through the engine (<see cref="IcebergKernelScan"/> as a managed scan): every case of every
/// table of the corpus (Spark, Iceberg's Java API, pyiceberg; deletes of every kind) against the rows its writers read,
/// each column alone, counts, leading rows, the path column, repeated and concurrent runs, the engine's types, and
/// the public entry over a table on disk.
/// </summary>
[RunsLong]
public sealed class IcebergScanTests
{
    private static readonly HashSet<string> NotRead = ["big_v2"];

    private static readonly HashSet<string> WithDeletes = ["del_mor_v2", "del_mor_v3", "del_evolved_v2", "eqdel_v2", "eqdel_part_v2"];

    // The three corpora: the Parquet one, and the same tables with Avro, and with ORC, data and delete files.
    public static TheoryData<string, string> Cases() => CasesOf([.. IcebergCorpus.TableNames, .. IcebergCorpus.AvroTableNames, .. IcebergCorpus.OrcTableNames]);

    /// <summary>The cases of <paramref name="tables"/> (those the scan reads).</summary>
    internal static TheoryData<string, string> CasesOf(IEnumerable<string> tables)
    {
        var data = new TheoryData<string, string>();
        foreach (string table in tables.Where(t => !NotRead.Contains(IcebergCorpus.Bare(t))))
        {
            foreach (JsonElement c in IcebergCorpus.Table(table).GetProperty("cases").EnumerateArray()) data.Add(table, c.GetProperty("name").GetString()!);
        }
        return data;
    }

    /// <summary>The cases of the tables with deletes, and of those whose columns come from elsewhere than the files.</summary>
    public static TheoryData<string, string> ColumnCases()
    {
        var data = new TheoryData<string, string>();
        foreach (string table in (string[])[.. WithDeletes, "defaults_v3", "namemap_v2", "part_identity_v2", "evolve_v2", "addfiles_part_v2", "py_v2"])
        {
            foreach (JsonElement c in IcebergCorpus.Table(table).GetProperty("cases").EnumerateArray()) data.Add(table, c.GetProperty("name").GetString()!);
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void RowsAreTheWritersRows(string table, string @case)
    {
        (LazyFrame lf, TableScan scan) = Open(table, @case);
        using (lf)
        {
            List<string> rows = Rows(lf);
            Assert.Equal(CaseOf(table, @case).GetProperty("rows").GetInt32(), rows.Count);
            Assert.Equal(Expected(table, @case, scan.ArrowSchema), rows);
        }
    }

    /// <summary>
    /// A table read from Parquet files and the same table read from Avro files, and from ORC files, give one stream
    /// schema (a table may have all: its batches are one stream), whatever types it has.
    /// </summary>
    [Theory]
    [InlineData("types_v2")]
    [InlineData("jtypes_v2")]
    [InlineData("evolve_v2")]
    [InlineData("defaults_v3")]
    [InlineData("namemap_v2")]
    public void ParquetAvroAndOrcDataFilesReadWithOneSchema(string table)
    {
        (LazyFrame parquet, _) = Open(table, "current", pathColumn: "_file");
        (LazyFrame avro, _) = Open(IcebergCorpus.Avro + table, "current", pathColumn: "_file");
        // The ORC tables Spark could not read back have no cases (see OrcTablesIcebergsJavaReaderCannotRead).
        (LazyFrame orc, _) = HasCases(IcebergCorpus.Orc + table) ? Open(IcebergCorpus.Orc + table, "current", pathColumn: "_file") : Open(table, "current", pathColumn: "_file");
        using (parquet)
        using (avro)
        using (orc)
        using (DataFrame p = parquet.Collect())
        using (DataFrame a = avro.Collect())
        using (DataFrame o = orc.Collect())
        {
            // The engine's types in full (nested fields, units, time zones).
            Assert.Equal(p.Columns.Select(c => $"{c}: {p.Schema[c]}"), a.Columns.Select(c => $"{c}: {a.Schema[c]}"));
            Assert.Equal(p.Columns.Select(c => $"{c}: {p.Schema[c]}"), o.Columns.Select(c => $"{c}: {o.Schema[c]}"));
            Assert.Equal(p.Height, a.Height);
            Assert.Equal(p.Height, o.Height);
        }
    }

    private static bool HasCases(string table) => IcebergCorpus.Table(table).GetProperty("cases").GetArrayLength() > 0;

    /// <summary>
    /// The ORC tables Iceberg 1.12's Java reader (Spark) cannot read back: one whose struct field has an initial-default
    /// ("ORC cannot read default value for field st.b") reads, as the spec says, the rows the same table gives in
    /// Parquet; ones whose plain ORC files (added with add_files) hold local date-times (ORC TIMESTAMP) for a timestamptz
    /// column are refused, naming the column, as the Java reader refuses them ("Can not promote TIMESTAMP type").
    /// </summary>
    [Fact]
    public void OrcTablesIcebergsJavaReaderCannotRead()
    {
        Assert.False(HasCases(IcebergCorpus.Orc + "defaults_v3"));
        using (var lf = new LazyFrame(IcebergKernelScan.Scan(IcebergCorpus.Storage(IcebergCorpus.Orc + "defaults_v3"), null, null, null, null, null,
                   IcebergCorpus.Map, CloudArgs.Local, "defaults_v3")))
        {
            TableMetadata metadata = MetadataFiles.Load(IcebergCorpus.Storage("defaults_v3"), null).Metadata;
            ArrowSchema schema = TableScan.Plan(IcebergCorpus.Storage("defaults_v3"), metadata).ArrowSchema;
            Assert.Equal(Expected("defaults_v3", "current", schema).Order(StringComparer.Ordinal), Rows(lf).Order(StringComparer.Ordinal));
        }
        foreach (string table in (string[])["addfiles_part_v2", "namemap_v2"])
        {
            Assert.False(HasCases(IcebergCorpus.Orc + table));
            using var lf = new LazyFrame(IcebergKernelScan.Scan(IcebergCorpus.Storage(IcebergCorpus.Orc + table), null, null, null, null, null,
                IcebergCorpus.Map, CloudArgs.Local, table));
            var error = Assert.ThrowsAny<Exception>(() => lf.Collect().Dispose());
            Assert.Contains("'ts': timestamp[ns] cannot be read as timestamp[us, UTC]", error.Message);
        }
    }

    [Theory]
    [MemberData(nameof(ColumnCases))]
    public void EachColumnAloneHoldsItsValues(string table, string @case)
    {
        (LazyFrame lf, TableScan scan) = Open(table, @case);
        using (lf)
        {
            foreach (Apache.Arrow.Field field in scan.ArrowSchema.FieldsList)
            {
                using LazyFrame one = lf.Select(Col(field.Name));
                Assert.Equal(Expected(table, @case, new ArrowSchema([field], null)), Rows(one));
            }
        }
    }

    /// <summary>
    /// The gate for everything the scan does with a filter (the reader's row groups, pages and rows; files and
    /// manifests left out): a filtered read is the rows the engine keeps of the whole read, for predicates over every
    /// column the engine compares and nested fields, with values the column holds. Run by
    /// <see cref="IcebergParquetFilteredReadTestsA"/> and its five kin, each of half the tables of one corpus.
    /// </summary>
    internal static void FilteredReadsAreTheRowsTheEngineKeeps(string table, string @case)
    {
        int runs = 0, filtered = 0;
        (LazyFrame lf, _) = Open(table, @case, reports: r =>
        {
            Interlocked.Increment(ref runs);
            if (r.Filter is not null) Interlocked.Increment(ref filtered);
        });
        using (lf)
        {
            using DataFrame all = lf.Collect();
            int predicates = 0;
            foreach ((string what, Func<Expr> predicate) in Predicates(all))
            {
                predicates++;
                using DataFrame kept = all.Filter(predicate());
                List<string> expected = IcebergRows.Render([kept.ToArrow()]);
                using LazyFrame pushed = lf.Filter(predicate());
                int before = filtered;
                Assert.True(expected.SequenceEqual(Rows(pushed)), $"{table}/{@case}: {what}");
                // A predicate over a top-level column reaches the scan (else this gate tests nothing of it); the
                // engine may keep one over a nested field to itself.
                if (!what.Contains('.')) Assert.True(filtered > before, $"{table}/{@case}: {what} did not reach the scan");
                // Leading rows of a filtered read are rows the filter keeps.
                using LazyFrame head = pushed.Head(2);
                List<string> leading = Rows(head);
                Assert.Equal(Math.Min(2, expected.Count), leading.Count);
                Assert.All(leading, r => Assert.Contains(r, expected));
            }
            if (all.Height > 0) Assert.True(predicates > 0, $"{table}/{@case}: no predicate");
        }
    }

    /// <summary>Predicates over each column the engine compares: comparisons with the lowest, a middle and the highest value it holds, nulls, prefixes.</summary>
    private static IEnumerable<(string, Func<Expr>)> Predicates(DataFrame all)
    {
        foreach (string column in all.Columns)
        {
            DataType type = all.Schema[column];
            // Nested columns: a struct's first field compared, a list's length and its first element's presence.
            if (type.Kind == DataTypeKind.Struct)
            {
                using DataFrame fields = all.Select(Col(column).Struct.Unnest());
                string first = fields.Columns[0];
                DataType fieldType = fields.Schema[first];
                if (Values(fields, first) is { Count: > 0 } inner && Literal(inner[inner.Count / 2], fieldType) is not null)
                {
                    object mid = inner[inner.Count / 2];
                    yield return ($"{column}.{first} >= middle", () => Col(column).Struct.Field(first) >= Literal(mid, fieldType)!);
                    yield return ($"{column}.{first} is null", () => Col(column).Struct.Field(first).IsNull());
                }
                continue;
            }
            if (type.Kind == DataTypeKind.Binary)
            {
                yield return ($"{column} is null", () => Col(column).IsNull());
                yield return ($"{column} == itself", () => Col(column) == Col(column));
                continue;
            }
            if (type.Kind == DataTypeKind.List)
            {
                yield return ($"{column}.len() > 1", () => Col(column).List.Len() > 1);
                continue;
            }
            if (type.Kind is not (DataTypeKind.Int32 or DataTypeKind.Int64 or DataTypeKind.Float32 or DataTypeKind.Float64 or DataTypeKind.Decimal
                or DataTypeKind.String or DataTypeKind.Boolean or DataTypeKind.Date or DataTypeKind.Datetime or DataTypeKind.Time))
                continue;
            yield return ($"{column} is null", () => Col(column).IsNull());
            yield return ($"{column} is not null", () => Col(column).IsNotNull());
            List<object>? values = Values(all, column);
            if (values is not { Count: > 0 }) continue;
            values.Sort(Comparer<object>.Default);
            foreach ((string name, object v) in ((string, object)[])[("lowest", values[0]), ("middle", values[values.Count / 2]), ("highest", values[^1])])
            {
                if (Literal(v, type) is null) break;
                yield return ($"{column} == {name}", () => Col(column) == Literal(v, type)!);
                yield return ($"{column} < {name}", () => Col(column) < Literal(v, type)!);
                yield return ($"{column} >= {name}", () => Col(column) >= Literal(v, type)!);
            }
            object low = values[0], high = values[^1];
            if (Literal(low, type) is not null)
            {
                yield return ($"{column} == lowest or highest", () => (Col(column) == Literal(low, type)!) | (Col(column) == Literal(high, type)!));
                yield return ($"{column} > highest", () => Col(column) > Literal(high, type)!);
                yield return ($"{column} is null or < lowest", () => Col(column).IsNull() | (Col(column) < Literal(low, type)!));
            }
            if (values[values.Count / 2] is string { Length: > 0 } text)
            {
                string part = text[..Math.Min(2, text.Length)];
                yield return ($"{column} starts with", () => Col(column).Str.StartsWith(part));
                // Conjuncts the reader may not evaluate: it then says it filters inexactly, and the engine filters.
                yield return ($"{column} contains and ends with", () => Col(column).Str.Contains(part, literal: true) & Col(column).Str.EndsWith(text[^1..]));
            }
            if (type.Kind is DataTypeKind.Int32 or DataTypeKind.Int64 && Literal(values[values.Count / 2], type) is not null)
            {
                object mid = values[values.Count / 2];
                yield return ($"{column} >= middle and odd", () => (Col(column) >= Literal(mid, type)!) & ((Col(column) % 2) == 1));
            }
        }
    }

    /// <summary>The non-null, non-NaN values of a column; null when they have no .NET value (decimals beyond .NET's).</summary>
    private static List<object>? Values(DataFrame all, string column)
    {
        try
        {
            List<object> values = [.. Enumerable.Range(0, (int)all.Height).Select(r => all[r, column]).OfType<object>().Where(v => v is not (double.NaN or float.NaN))];
            // A decimal of more digits than System.Decimal holds is read rounded to 28 or 29 of them: no value of the
            // column to compare with.
            return values.Any(v => v is decimal d && Mantissa(d) >= 1e27m) ? null : values;
        }
        catch (OverflowException)
        {
            return null;
        }
    }

    /// <summary>The digits of a decimal as a whole number.</summary>
    private static decimal Mantissa(decimal d)
    {
        Span<int> bits = stackalloc int[4];
        decimal.GetBits(d, bits);
        return new decimal(bits[0], bits[1], bits[2], false, 0);
    }

    /// <summary>A value of a column as a literal of the column's type; null for a type with no literal here.</summary>
    private static Expr? Literal(object value, DataType type) => (value switch
    {
        int v => Polars.Lit(v),
        long v => Polars.Lit(v),
        float v => Polars.Lit(v),
        double v => Polars.Lit(v),
        decimal v => Polars.Lit(v),
        string v => Polars.Lit(v),
        bool v => Polars.Lit(v),
        DateOnly v => Polars.Lit(v),
        DateTime v => Polars.Lit(v),
        DateTimeOffset v => Polars.Lit(v),
        TimeOnly v => Polars.Lit(v),
        TimeSpan v => Polars.Lit(v),
        _ => null,
    })?.Cast(type);

    /// <summary>The data files a filtered read of a table reads, and the rows it gives.</summary>
    private static (int Files, long Rows) Pruned(string table, Func<Expr> predicate, string @case = "current")
    {
        int files = -1;
        (LazyFrame lf, _) = Open(table, @case, reports: r => { if (r.Filter is not null) files = r.DataFiles; });
        using (lf)
        using (LazyFrame filtered = lf.Filter(predicate()))
        using (DataFrame df = filtered.Collect())
            return (files, df.Height);
    }

    [Fact]
    public void ManifestsWhosePartitionsCannotMatchAreNotRead()
    {
        // big_v2: four appends (four manifests) of days(ts): Mar 1, Mar 1, Mar 1–2, Mar 2.
        (LazyFrame schemaOnly, TableScan big) = Open("big_v2", "summary");
        DataType ts;
        using (schemaOnly)
        using (LazyFrame none = schemaOnly.Head(0))
        using (DataFrame empty = none.Collect())
            ts = empty.Schema["ts"];
        int manifests = big.Manifests.Count, read = -1, files = -1;
        Assert.True(manifests >= 4);
        long Read(Func<Expr> predicate)
        {
            (LazyFrame lf, _) = Open("big_v2", "summary", reports: r => { if (r.Filter is not null) (read, files) = (r.Manifests, r.DataFiles); });
            using (lf)
            using (LazyFrame filtered = lf.Filter(predicate()))
            using (DataFrame df = filtered.Collect())
                return df.Height;
        }
        Assert.Equal(0, Read(() => Col("ts") < Literal(new DateTimeOffset(2024, 1, 1, 0, 0, 0, TimeSpan.Zero), ts)!));
        Assert.Equal((0, 0), (read, files));
        long late = Read(() => Col("ts") >= Literal(new DateTimeOffset(2024, 3, 2, 6, 0, 0, TimeSpan.Zero), ts)!);
        Assert.True(late > 0);
        Assert.InRange(read, 1, manifests - 2);
    }

    [Fact]
    public void LinqAndSqlFiltersLeaveFilesOut()
    {
        int files = -1;
        (LazyFrame lf, TableScan big) = Open("big_v2", "summary", reports: r => { if (r.Filter is not null) files = r.DataFiles; });
        using (lf)
        {
            // A LINQ query's Where reaches the scan through the engine (no Iceberg source of its own).
            List<long> ids = [.. lf.AsQueryable<BigRow>().Where(r => r.Id >= 199_995).Select(r => r.Id)];
            Assert.Equal([199_995L, 199_996L, 199_997L, 199_998L, 199_999L], ids.Order());
            Assert.InRange(files, 1, big.Tasks.Count - 1);

            files = -1;
            using var sql = new SqlContext();
            sql.Register("big", lf);
            using LazyFrame query = sql.Execute("SELECT id FROM big WHERE id < 3");
            using DataFrame df = query.Collect();
            Assert.Equal(3, df.Height);
            Assert.InRange(files, 1, big.Tasks.Count - 1);
        }
    }

    private sealed record BigRow(long Id, string? S, double? X, DateTimeOffset? Ts);

    [Fact]
    public void FilesOutsideTheFiltersRangeAreNotRead()
    {
        (_, TableScan big) = Open("big_v2", "summary");
        int all = big.Tasks.Count;
        Assert.Equal((0, 0L), Pruned("big_v2", () => Col("id") > 10_000_000L, "summary"));
        Assert.Equal((0, 0L), Pruned("big_v2", () => Col("id") < 0L, "summary"));
        (int some, long rows) = Pruned("big_v2", () => Col("id") == 5L, "summary");
        Assert.Equal(1L, rows);
        Assert.InRange(some, 1, all - 1);
        // A string column with full metrics, a range of its values.
        (int prefix, _) = Pruned("big_v2", () => Col("s") > "zzzz", "summary");
        Assert.Equal(0, prefix);
    }

    [Theory]
    [InlineData("part_identity_v2", "s")]
    [InlineData("part_identity_v2", "dt")]
    [InlineData("part_truncate_v2", "id")]
    [InlineData("part_truncate_v2", "s")]
    [InlineData("part_time_v2", "dt")]
    [InlineData("part_time_v2", "ts")]
    [InlineData("part_time_v2", "tsntz")]
    [InlineData("part_hours_v2", "ts")]
    [InlineData("part_identity_v1", "s")]
    [InlineData("part_time_v1", "ts")]
    [InlineData("big_v2", "ts")]
    [InlineData("part_bucket_v2", "id")]
    [InlineData("part_bucket_v2", "s")]
    [InlineData("part_bucket_v2", "dt")]
    [InlineData("part_bucket_v2", "ts")]
    [InlineData("part_bucket_v2", "dec")]
    [InlineData("part_bucket_v1", "l")]
    [InlineData("py_v2", "id")]
    public void APartitionSourceValueReadsTheFilesOfItsPartitionsOnly(string table, string column)
    {
        string @case = table == "big_v2" ? "summary" : "current";
        (LazyFrame lf, TableScan scan) = Open(table, @case);
        object value;
        DataType type;
        using (lf)
        using (DataFrame all = lf.Collect())
        {
            type = all.Schema[column];
            List<object> values = Values(all, column)!;
            values.Sort(Comparer<object>.Default);
            value = values[values.Count / 2];
        }
        (int files, long rows) = Pruned(table, () => Col(column) == Literal(value, type)!, @case);
        Assert.True(rows > 0);
        Assert.InRange(files, 1, scan.Tasks.Count - 1);
    }

    [Fact]
    public void OnlyTheColumnsWithMetricsRuleFilesOut()
    {
        // metrics_v2: id full, s truncate(2), x counts (the table's default is none).
        (_, TableScan scan) = Open("metrics_v2", "current");
        int all = scan.Tasks.Count;
        Assert.Equal(0, Pruned("metrics_v2", () => Col("id") > 1_000_000).Files);
        Assert.Equal(0, Pruned("metrics_v2", () => Col("s") > "zzzz").Files);       // a cut bound is still a bound
        Assert.Equal(all, Pruned("metrics_v2", () => Col("x") > 1e300).Files);      // counts: no bounds
        Assert.Equal(0, Pruned("metrics_v2", () => Col("x").IsNull()).Files);         // counts: no nulls
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void CountsAreTheCasesRows(string table, string @case)
    {
        (LazyFrame lf, _) = Open(table, @case);
        using (lf)
        {
            using LazyFrame counted = lf.Select(Len());
            using DataFrame df = counted.Collect();
            Assert.Equal(CaseOf(table, @case).GetProperty("rows").GetInt64(), Convert.ToInt64(df[0, 0], CultureInfo.InvariantCulture));
        }
    }

    [Theory]
    [InlineData("del_mor_v2")]
    [InlineData("del_mor_v3")]
    [InlineData("del_evolved_v2")]
    [InlineData("eqdel_v2")]
    [InlineData("eqdel_part_v2")]
    [InlineData("part_identity_v2")]
    public void LeadingRowsAreRowsOfTheTable(string table)
    {
        (LazyFrame lf, TableScan scan) = Open(table, "current");
        using (lf)
        {
            List<string> expected = Expected(table, "current", scan.ArrowSchema);
            foreach (int n in (int[])[1, expected.Count - 1, expected.Count, expected.Count + 5])
            {
                using LazyFrame head = lf.Head((uint)n);
                List<string> rows = Rows(head);
                Assert.Equal(Math.Min(n, expected.Count), rows.Count);
                List<string> left = [.. expected];
                Assert.All(rows, r => Assert.True(left.Remove(r), $"{r} is not a row of the table (or is read twice)."));
            }
        }
    }

    [Theory]
    [InlineData("del_mor_v2")]
    [InlineData("eqdel_part_v2")]
    [InlineData("part_identity_v2")]
    [InlineData("py_v2")]
    public void ThePathColumnNamesEachRowsDataFileAsTheManifestsDo(string table)
    {
        (LazyFrame lf, TableScan scan) = Open(table, "current", pathColumn: "_file");
        using (lf)
        {
            HashSet<string> files = [.. scan.Tasks.Select(t => t.File.FilePath)];
            using DataFrame df = lf.Collect();
            Assert.Equal("_file", df.Columns.Last());
            Assert.Equal(DataTypeKind.String, df.Schema["_file"].Kind);
            Series paths = df.Column("_file");
            Assert.All(Enumerable.Range(0, (int)df.Height), r => Assert.Contains((string)paths[r]!, files));
            // The table's columns are as read without it; the column alone counts every row.
            using LazyFrame without = lf.Drop("_file");
            Assert.Equal(Expected(table, "current", scan.ArrowSchema), Rows(without));
            using LazyFrame alone = lf.Select(Col("_file"));
            using DataFrame only = alone.Collect();
            Assert.Equal(df.Height, only.Height);
        }
        var error = Assert.Throws<IcebergException>(() => Open(table, "current", pathColumn: scan.ArrowSchema.FieldsList[0].Name));
        Assert.Contains($"has a column named '{scan.ArrowSchema.FieldsList[0].Name}'", error.Message);
    }

    [Theory]
    [InlineData("del_mor_v2")]
    [InlineData("del_mor_v3")]
    [InlineData("eqdel_v2")]
    [InlineData("eqdel_part_v2")]
    public void TheEagerEngineReadsTheSameRows(string table)
    {
        (LazyFrame lf, TableScan scan) = Open(table, "current");
        using (lf)
        {
            List<string> expected = Expected(table, "current", scan.ArrowSchema);
            Assert.Equal(expected, Rows(lf, eager: true));
            Apache.Arrow.Field last = scan.ArrowSchema.FieldsList[^1];
            using LazyFrame one = lf.Select(Col(last.Name));
            Assert.Equal(Expected(table, "current", new ArrowSchema([last], null)), Rows(one, eager: true));
            using LazyFrame head = lf.Head(2);
            List<string> rows = Rows(head, eager: true);
            Assert.Equal(2, rows.Count);
            Assert.All(rows, r => Assert.Contains(r, expected));
        }
    }

    [Fact]
    public void AFileThatFailsWhenTheFrameRunsFailsWithTheKernelsException()
    {
        // The delete files are read on the first run: a missing one fails the run (lazy and eager) as the kernel says.
        TableMetadata metadata = MetadataFiles.Load(IcebergCorpus.Storage("del_mor_v2")).Metadata;
        TableScan scan = TableScan.Plan(IcebergCorpus.Storage("del_mor_v2"), metadata);
        HashSet<string> deletes = [.. scan.Tasks.SelectMany(t => t.PositionDeletes).Select(d => d.FilePath)];
        Assert.NotEmpty(deletes);
        string Resolve(string path) => deletes.Contains(path) ? IcebergCorpus.Map(path) + ".gone" : IcebergCorpus.Map(path);
        using var lf = new LazyFrame(IcebergKernelScan.Scan(IcebergCorpus.Storage("del_mor_v2"), null, null, null, null, null, Resolve, CloudArgs.Local, "del_mor_v2"));
        foreach (Func<DataFrame> run in (Func<DataFrame>[])[() => lf.Collect(), lf.CollectEagerRead])
        {
            var error = Assert.Throws<IcebergException>(() => run().Dispose());
            Assert.Contains("The position delete file", error.Message);
            Assert.Contains("cannot be read", error.Message);
        }
    }

    [Theory]
    [InlineData("del_mor_v2")]
    [InlineData("del_mor_v3")]
    [InlineData("eqdel_part_v2")]
    [InlineData("del_evolved_v2")]
    public void LaterRunsReadNoDeleteFileAgain(string table)
    {
        // Delete files are opened at the paths the scan resolves: count those of the table's delete files.
        TableMetadata metadata = MetadataFiles.Load(IcebergCorpus.Storage(table)).Metadata;
        HashSet<string> deletes = [.. TableScan.Plan(IcebergCorpus.Storage(table), metadata).Tasks
            .SelectMany(t => (IEnumerable<Kaminari.Seseragi.Lakehouse.Iceberg.Manifests.ContentFile>)[.. t.PositionDeletes, .. t.EqualityDeletes, .. (t.DeletionVector is { } v ? [v] : (Kaminari.Seseragi.Lakehouse.Iceberg.Manifests.ContentFile[])[])])
            .Select(d => d.FilePath)];
        Assert.NotEmpty(deletes);
        int opened = 0;
        string Resolve(string path)
        {
            if (deletes.Contains(path)) Interlocked.Increment(ref opened);
            return IcebergCorpus.Map(path);
        }
        using var lf = new LazyFrame(IcebergKernelScan.Scan(IcebergCorpus.Storage(table), null, null, null, null, null, Resolve, CloudArgs.Local, table));
        long rows = Rows(lf).Count;
        int first = opened;
        Assert.True(first > 0);
        // Again, whole and filtered (a run that plans other files): every delete file was read already.
        Assert.Equal(rows, Rows(lf).Count);
        using (DataFrame all = lf.Collect())
        {
            string column = all.Columns[0];
            using LazyFrame filtered = lf.Filter(Col(column).IsNotNull());
            Rows(filtered);
        }
        Assert.Equal(first, opened);
    }

    [Theory]
    [InlineData("del_mor_v2")]
    [InlineData("part_identity_v2")]
    [InlineData("py_v2")]
    public void APathColumnFilterKeepsTheRowsOfThatFile(string table)
    {
        (LazyFrame lf, _) = Open(table, "current", pathColumn: "_file");
        using (lf)
        using (DataFrame all = lf.Collect())
        {
            string path = (string)all.Column("_file")[0]!;
            foreach (Func<Expr> predicate in (Func<Expr>[])[() => Col("_file") == Polars.Lit(path), () => Col("_file") != Polars.Lit(path),
                () => Col("_file").Str.StartsWith(path[..^3])])
            {
                using DataFrame kept = all.Filter(predicate());
                using LazyFrame pushed = lf.Filter(predicate());
                Assert.Equal(IcebergRows.Render([kept.ToArrow()]), Rows(pushed));
            }
        }
    }

    [Fact]
    public void AFrameRunsAgainAndSideBySide()
    {
        (LazyFrame lf, TableScan scan) = Open("eqdel_part_v2", "current");
        using (lf)
        {
            List<string> expected = Expected("eqdel_part_v2", "current", scan.ArrowSchema);
            Assert.Equal(expected, Rows(lf));
            Assert.Equal(expected, Rows(lf));
            List<string>[] side = [.. Enumerable.Range(0, 4).AsParallel().Select(_ => Rows(lf))];
            Assert.All(side, rows => Assert.Equal(expected, rows));
        }
    }

    [Fact]
    public void TheLargeTableAddsUp()
    {
        JsonElement summary = JsonDocument.Parse(File.ReadAllText(Path.Combine(IcebergCorpus.Root, "expected/big_v2/summary.jsonl"))).RootElement;
        (LazyFrame lf, _) = Open("big_v2", "summary");
        using (lf)
        {
            using LazyFrame agg = lf.Select(
                Len().Alias("count"), Col("id").Sum().Alias("sum_id"), Col("id").Min().Alias("min_id"), Col("id").Max().Alias("max_id"),
                Col("s").NUnique().Alias("distinct_s"));
            using DataFrame df = agg.Collect();
            Assert.Equal(summary.GetProperty("count").GetInt64(), Convert.ToInt64(df[0, "count"], CultureInfo.InvariantCulture));
            Assert.Equal(summary.GetProperty("sum_id").GetInt64(), Convert.ToInt64(df[0, "sum_id"], CultureInfo.InvariantCulture));
            Assert.Equal(summary.GetProperty("min_id").GetInt64(), Convert.ToInt64(df[0, "min_id"], CultureInfo.InvariantCulture));
            Assert.Equal(summary.GetProperty("max_id").GetInt64(), Convert.ToInt64(df[0, "max_id"], CultureInfo.InvariantCulture));
            Assert.Equal(summary.GetProperty("distinct_s").GetInt64(), Convert.ToInt64(df[0, "distinct_s"], CultureInfo.InvariantCulture));
            // Filters are the engine's: every row is read and tested.
            using LazyFrame thousands = lf.Filter(Col("id").IsBetween(Lit(1000L), Lit(1999L))).Select(Len());
            using DataFrame t = thousands.Collect();
            Assert.Equal(summary.GetProperty("count_id_1000s").GetInt64(), Convert.ToInt64(t[0, 0], CultureInfo.InvariantCulture));
        }
    }

    [Fact]
    public void TheEngineTakesEveryIcebergType()
    {
        (LazyFrame java, _) = Open("jtypes_v3", "current");
        using (java)
        {
            using DataFrame df = java.Collect();
            Assert.Equal(DataTypeKind.Binary, df.Schema["u"].Kind);  // uuid: its 16 bytes
            Assert.Equal(DataTypeKind.Binary, df.Schema["fx"].Kind); // fixed[5]
            Assert.Equal(DataTypeKind.Time, df.Schema["t"].Kind);
            Assert.All(Enumerable.Range(0, (int)df.Height), r => Assert.True(df.Column("u")[r] is null or byte[] { Length: 16 }));
        }
        (LazyFrame spark, _) = Open("types_v3", "current");
        using (spark)
        {
            using DataFrame df = spark.Collect();
            PolarsSchema schema = df.Schema;
            Assert.Equal((DataTypeKind.Decimal, 38, 10), (schema["dec38"].Kind, schema["dec38"].Precision, schema["dec38"].Scale));
            Assert.Equal((DataTypeKind.Datetime, "UTC"), (schema["ts"].Kind, schema["ts"].TimeZone));
            Assert.Equal((DataTypeKind.Datetime, ""), (schema["tsntz"].Kind, schema["tsntz"].TimeZone ?? ""));
            Assert.Equal(DataTypeKind.Map, schema["m"].Kind);
            Assert.Equal(DataTypeKind.Struct, schema["st"].Kind);
            Assert.Equal(DataTypeKind.List, schema["arr"].Kind);
        }
    }

    // ------------------------------------------------------------------ the public entry

    [Fact]
    public void AnEmptyTableReadsByItsDirectoryOrItsMetadataFile()
    {
        using TempDirectory dir = EmptyTable();
        string table = dir.Path;
        string metadata = Path.Combine(table, "metadata", "v1.metadata.json");
        foreach (string location in (string[])[table, table + "/", metadata])
        {
            using LazyFrame lf = LazyFrame.ScanIceberg(location);
            using DataFrame df = lf.Collect();
            Assert.Equal(0, df.Height);
            Assert.Equal(["a", "b"], df.Columns);
            Assert.Equal((DataTypeKind.Int64, DataTypeKind.String), (df.Schema["a"].Kind, df.Schema["b"].Kind));
        }
        using DataFrame eager = DataFrame.ReadIceberg(table, includePathColumn: "_file");
        Assert.Equal(["a", "b", "_file"], eager.Columns);
    }

    [Fact]
    public void WrongReadsAreRefusedWithTheirReason()
    {
        using TempDirectory dir = EmptyTable();
        string table = dir.Path;
        Assert.Throws<ArgumentException>(() => LazyFrame.ScanIceberg(table, snapshotId: 1, reference: "main"));
        Assert.Throws<ArgumentException>(() => LazyFrame.ScanIceberg(table, reference: "b", asOf: DateTimeOffset.UnixEpoch));
        Assert.Throws<ArgumentException>(() => LazyFrame.ScanIceberg(table, includePathColumn: " "));
        Assert.Contains("no snapshot 42", Assert.Throws<IcebergException>(() => LazyFrame.ScanIceberg(table, snapshotId: 42)).Message);
        Assert.Contains("no branch or tag 'nope'", Assert.Throws<IcebergException>(() => LazyFrame.ScanIceberg(table, reference: "nope")).Message);
        string missing = Path.Combine(Path.GetTempPath(), "iceberg-missing-" + Guid.NewGuid().ToString("N"));
        Assert.Throws<IcebergTableNotFoundException>(() => LazyFrame.ScanIceberg(missing));
    }

    [Theory]
    [InlineData("/w/db/t", "/w/db/t", null)]
    [InlineData("/w/db/t/", "/w/db/t", null)]
    [InlineData("/w/db/t/metadata/v3.metadata.json", "/w/db/t", "/w/db/t/metadata/v3.metadata.json")]
    [InlineData("/w/db/t/metadata/00002-abc.metadata.json", "/w/db/t", "/w/db/t/metadata/00002-abc.metadata.json")]
    [InlineData("/w/db/t/metadata/v3.metadata.json.gz", "/w/db/t", "/w/db/t/metadata/v3.metadata.json.gz")]
    [InlineData("s3://b/w/t/metadata/v1.metadata.json", "s3://b/w/t", "s3://b/w/t/metadata/v1.metadata.json")]
    [InlineData("s3://b/w/t", "s3://b/w/t", null)]
    [InlineData("/w/elsewhere/v1.metadata.json", "/w/elsewhere", "/w/elsewhere/v1.metadata.json")]
    public void ALocationNamesATableOrOneOfItsMetadataFiles(string location, string root, string? file)
    {
        Assert.Equal((root, file), IcebergKernelScan.Split(location));
    }

    [Theory]
    [InlineData("file:/tmp/w/t/data/a.parquet", "/tmp/w/t/data/a.parquet")]   // Spark (Hadoop)
    [InlineData("file:///tmp/w/t/data/a.parquet", "/tmp/w/t/data/a.parquet")] // pyiceberg, Java
    [InlineData("/tmp/w/t/data/a.parquet", "/tmp/w/t/data/a.parquet")]
    [InlineData("s3a://bucket/w/t/data/a.parquet", "s3a://bucket/w/t/data/a.parquet")]
    [InlineData("abfss://c@acct.dfs.core.windows.net/t/a.parquet", "abfss://c@acct.dfs.core.windows.net/t/a.parquet")]
    public void FilePathsResolveToLocalPathsOrStayUrls(string path, string resolved)
    {
        Assert.Equal(resolved, StorageLocations.Combine("/somewhere/else", path));
    }

    // ------------------------------------------------------------------

    [Theory]
    [InlineData("eqdel_v2")]
    [InlineData("eqdel_part_v2")]
    [InlineData("del_mor_v2")]
    [InlineData("del_mor_v3")]
    [InlineData("avrodata_v2")]
    [InlineData("orcdata_v2")]
    public void Each_rows_position_is_its_place_in_its_data_file_whatever_deletes_leave_out(string table)
    {
        // What merge-on-read deletes write: the scan's position column, with equality deletes, position deletes and
        // deletion vectors applied, against each data file's own rows.
        var hooks = new IcebergKernelScan.ScanHooks(RowIndexColumn: "__pos");
        using var lf = new LazyFrame(IcebergKernelScan.Scan(IcebergCorpus.Storage(table), IcebergCorpus.MetadataFile(table), null, null, null, "__file",
            IcebergCorpus.Map, CloudArgs.Local, table, hooks: hooks));
        using LazyFrame selected = lf.Select(Col("id").Cast(DataType.Int64), Col("__file"), Col("__pos"));
        using DataFrame df = selected.Collect();
        long[] ids = df["id"].ToArray<long>(), positions = df["__pos"].ToArray<long>();
        string[] files = df["__file"].ToArray<string>();
        Dictionary<string, long[]> raw = [];
        int skipped = 0;
        for (int i = 0; i < ids.Length; i++)
        {
            if (!raw.TryGetValue(files[i], out long[]? fileIds)) raw[files[i]] = fileIds = RawIds(IcebergCorpus.Map(files[i]));
            Assert.True(fileIds[positions[i]] == ids[i], $"{table}: row {ids[i]} at {positions[i]} of {Path.GetFileName(files[i])}, which holds {fileIds[positions[i]]} there");
            if (i > 0 && files[i] == files[i - 1] && positions[i] > positions[i - 1] + 1) skipped++;
        }
        // The deleted rows left gaps (the check is not of positions that happen to count 0, 1, 2 …), but for Avro and ORC without deletes.
        if (table is not ("avrodata_v2" or "orcdata_v2")) Assert.True(skipped > 0, $"{table}: no row of a file was left out");

        static long[] RawIds(string path)
        {
            List<long> all = [];
            if (path.EndsWith(".avro", StringComparison.Ordinal))
            {
                using var avro = Kaminari.Seseragi.Files.Avro.AvroReader.Open(path, new Kaminari.Seseragi.Files.Avro.AvroReadOptions { Columns = ["id"] });
                Collect(avro.ReadBatches(), all);
            }
            else if (path.EndsWith(".orc", StringComparison.Ordinal))
            {
                using var orc = Kaminari.Seseragi.Files.Orc.OrcFile.Open(path);
                using var reader = orc.OpenReader(new Kaminari.Seseragi.Files.Orc.OrcReadOptions { Columns = ["id"] });
                Collect(reader.ReadBatches(), all);
            }
            else
            {
                using var parquet = Kaminari.Seseragi.Files.Parquet.ParquetFile.Open(path);
                using var reader = parquet.OpenReader(new Kaminari.Seseragi.Files.Parquet.ParquetReadOptions { Columns = ["id"] });
                Collect(reader.ReadBatches(), all);
            }
            return [.. all];
        }

        static void Collect(IEnumerable<Apache.Arrow.RecordBatch> batches, List<long> all)
        {
            foreach (Apache.Arrow.RecordBatch batch in batches)
            {
                using (batch)
                {
                    Apache.Arrow.IArrowArray column = batch.Column(0);
                    for (int r = 0; r < batch.Length; r++)
                        all.Add(column switch
                        {
                            Apache.Arrow.Int32Array a => a.GetValue(r) ?? long.MinValue,
                            Apache.Arrow.Int64Array a => a.GetValue(r) ?? long.MinValue,
                            _ => throw new InvalidOperationException(column.Data.DataType.Name),
                        });
                }
            }
        }
    }

    /// <summary>A case's frame (read through the engine) and the kernel's plan of the same snapshot (its schema types the expected rows).</summary>
    private static (LazyFrame, TableScan) Open(string table, string @case, string? pathColumn = null, Action<IcebergKernelScan.ScanReport>? reports = null)
    {
        JsonElement read = CaseOf(table, @case).GetProperty("read");
        (long? id, string? reference, DateTimeOffset? asOf) = read.GetProperty("kind").GetString() switch
        {
            "current" => ((long?)null, (string?)null, (DateTimeOffset?)null),
            "snapshot" => (read.GetProperty("value").GetInt64(), null, null),
            "timestamp" => (null, null, DateTimeOffset.FromUnixTimeMilliseconds(read.GetProperty("value").GetInt64())),
            "branch" or "tag" => (null, read.GetProperty("value").GetString(), null),
            var k => throw new InvalidOperationException(k),
        };
        var lf = new LazyFrame(IcebergKernelScan.Scan(IcebergCorpus.Storage(table), IcebergCorpus.MetadataFile(table), id, reference, asOf, pathColumn,
            IcebergCorpus.Map, CloudArgs.Local, table, reports));
        TableMetadata metadata = MetadataFiles.Load(IcebergCorpus.Storage(table), IcebergCorpus.MetadataFile(table)).Metadata;
        TableScan scan = TableScan.Plan(IcebergCorpus.Storage(table), metadata, new SnapshotSelector(id, reference, asOf?.ToUnixTimeMilliseconds()));
        return (lf, scan);
    }

    private static JsonElement CaseOf(string table, string @case) =>
        IcebergCorpus.Table(table).GetProperty("cases").EnumerateArray().Single(c => c.GetProperty("name").GetString() == @case);

    private static List<string> Rows(LazyFrame lf, bool eager = false)
    {
        using DataFrame df = eager ? lf.CollectEagerRead() : lf.Collect();
        return IcebergRows.Render([df.ToArrow()]);
    }

    private static List<string> Expected(string table, string @case, ArrowSchema schema) =>
        IcebergRows.Expected(IcebergCorpus.ExpectedFile(table, CaseOf(table, @case).GetProperty("file").GetString()!), schema);

    /// <summary>A table without snapshots (columns a long, b string), in a new directory.</summary>
    private static TempDirectory EmptyTable()
    {
        var dir = new TempDirectory("iceberg-empty-");
        string table = dir.Path;
        Directory.CreateDirectory(Path.Combine(table, "metadata"));
        File.WriteAllText(Path.Combine(table, "metadata", "v1.metadata.json"), $$"""
            {"format-version": 2, "table-uuid": "8b1c7e8e-5a43-4c5f-9a32-0d6c1d1e2f3a", "location": "file:{{table}}", "last-sequence-number": 0,
             "last-updated-ms": 1, "last-column-id": 2,
             "schemas": [{"schema-id": 0, "type": "struct", "fields": [{"id": 1, "name": "a", "required": false, "type": "long"}, {"id": 2, "name": "b", "required": false, "type": "string"}]}],
             "current-schema-id": 0, "default-spec-id": 0, "last-partition-id": 999, "partition-specs": [{"spec-id": 0, "fields": []}],
             "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}], "current-snapshot-id": -1}
            """);
        return dir;
    }
}

// The filtered reads of each corpus are two classes, each of every other table: xunit runs a class's tests one after
// another, and the classes side by side. One class of all three corpora (287 cases, 97 s) was the longest chain of the
// C# tests and took them past their time limit under the load of a parallel regression run; one class per corpus
// (32-42 s each, started late) still did, beside the LINQ, TPC-DS and SQL tests.

[RunsLong]
public sealed class IcebergParquetFilteredReadTestsA
{
    public static TheoryData<string, string> Cases() => IcebergScanTests.CasesOf(IcebergCorpus.TableNames.Where((_, i) => i % 2 == 0));

    [Theory]
    [MemberData(nameof(Cases))]
    public void FilteredReadsAreTheRowsTheEngineKeeps(string table, string @case) => IcebergScanTests.FilteredReadsAreTheRowsTheEngineKeeps(table, @case);
}

[RunsLong]
public sealed class IcebergParquetFilteredReadTestsB
{
    public static TheoryData<string, string> Cases() => IcebergScanTests.CasesOf(IcebergCorpus.TableNames.Where((_, i) => i % 2 == 1));

    [Theory]
    [MemberData(nameof(Cases))]
    public void FilteredReadsAreTheRowsTheEngineKeeps(string table, string @case) => IcebergScanTests.FilteredReadsAreTheRowsTheEngineKeeps(table, @case);
}

[RunsLong]
public sealed class IcebergAvroFilteredReadTestsA
{
    public static TheoryData<string, string> Cases() => IcebergScanTests.CasesOf(IcebergCorpus.AvroTableNames.Where((_, i) => i % 2 == 0));

    [Theory]
    [MemberData(nameof(Cases))]
    public void FilteredReadsAreTheRowsTheEngineKeeps(string table, string @case) => IcebergScanTests.FilteredReadsAreTheRowsTheEngineKeeps(table, @case);
}

[RunsLong]
public sealed class IcebergAvroFilteredReadTestsB
{
    public static TheoryData<string, string> Cases() => IcebergScanTests.CasesOf(IcebergCorpus.AvroTableNames.Where((_, i) => i % 2 == 1));

    [Theory]
    [MemberData(nameof(Cases))]
    public void FilteredReadsAreTheRowsTheEngineKeeps(string table, string @case) => IcebergScanTests.FilteredReadsAreTheRowsTheEngineKeeps(table, @case);
}

[RunsLong]
public sealed class IcebergOrcFilteredReadTestsA
{
    public static TheoryData<string, string> Cases() => IcebergScanTests.CasesOf(IcebergCorpus.OrcTableNames.Where((_, i) => i % 2 == 0));

    [Theory]
    [MemberData(nameof(Cases))]
    public void FilteredReadsAreTheRowsTheEngineKeeps(string table, string @case) => IcebergScanTests.FilteredReadsAreTheRowsTheEngineKeeps(table, @case);
}

[RunsLong]
public sealed class IcebergOrcFilteredReadTestsB
{
    public static TheoryData<string, string> Cases() => IcebergScanTests.CasesOf(IcebergCorpus.OrcTableNames.Where((_, i) => i % 2 == 1));

    [Theory]
    [MemberData(nameof(Cases))]
    public void FilteredReadsAreTheRowsTheEngineKeeps(string table, string @case) => IcebergScanTests.FilteredReadsAreTheRowsTheEngineKeeps(table, @case);
}
