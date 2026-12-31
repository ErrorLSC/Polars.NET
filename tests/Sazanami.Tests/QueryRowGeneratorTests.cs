using System.Collections.Immutable;
using Kaminari.Sazanami.Generators;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Sazanami.Tests;

/// <summary>
/// Which types the generator of queries' rows registers, and that what it writes compiles; that the rows are right the queries of Kaminari.Aot.Tests tell. The queries are
/// stand-ins of Kaminari's here, which this project does not have.
/// </summary>
public sealed class QueryRowGeneratorTests
{
    private const string Kaminari = """
        namespace Kaminari
        {
            public abstract class Query<T> : IQueryable<T>
            {
                public abstract Type ElementType { get; }
                public abstract System.Linq.Expressions.Expression Expression { get; }
                public abstract IQueryProvider Provider { get; }
                public abstract IEnumerator<T> GetEnumerator();
                System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
            }

            public abstract class Query
            {
                public static Query<T> ScanRows<T>(IEnumerable<T> rows) => null!;
                public abstract Query<T> As<T>();
            }
        }

        namespace Kaminari.Linq
        {
            public static class QueryExtensions
            {
                public static Query<T> AsQuery<T>(this IEnumerable<T> rows) => null!;
            }
        }

        namespace Kaminari.Generated
        {
            using Kaminari.Sazanami.Data.Generated;

            public static class QueryTypes
            {
                public static void Element<T>() { }
                public static void Lambda<T>() { }
                public static void Group<TKey, TElement>(RowValue<TKey> key, RowValue<TElement> element, Func<RowReader, TKey> read) { }
            }
        }
        """;

    private const string Rows = "using Kaminari.Linq; public record Row(int Id, string Name, DayOfWeek Day, int[] Counts); static class Q { static IQueryable<Row> R() => new Row[0].AsQuery(); ";

    [Theory]
    [InlineData("R().Select(r => new { r.Id, r.Name })", "row { Id: int, Name: string }")]
    [InlineData("R().Select(r => new { r.Id, Of = new { r.Name } })", "row { Id: int, Of: { Name: string } }")]
    [InlineData("R().Select(r => new { r.Id, All = new[] { new { r.Name } } })", "row { Id: int, All: { Name: string }[] }")]
    [InlineData("R().Select(r => new { r.Id, All = r.Counts.Select(c => new { c, r.Name }).ToList() })", "row { Id: int, All: System.Collections.Generic.List`1<{ c: int, Name: string }> }")]
    [InlineData("R().Select(r => new { r.Id, All = r.Counts.Select(c => new { c }) })", "row { Id: int, All: System.Collections.Generic.IEnumerable`1<{ c: int }> }")]
    [InlineData("R().Select(r => new { @class = r.Id })", "row { class: int }")]
    [InlineData("R().Select(r => new ValueTuple<int, string>(r.Id, r.Name))", "row (int, string)")]
    [InlineData("R().Select(r => ValueTuple.Create(new { r.Id, Of = (int?)r.Id }, r.Name, (int?)r.Id))", "row ({ Id: int, Of: System.Nullable`1<int> }, string, System.Nullable`1<int>)")]
    [InlineData("R().Select(r => new { P = ValueTuple.Create(new { r.Id }, r.Day) })", "row { P: ({ Id: int }, global::System.DayOfWeek) }")]
    [InlineData("R().Select(r => new KeyValuePair<int, string>(r.Id, r.Name))", "row System.Collections.Generic.KeyValuePair`2<int, string>")]
    [InlineData("R().Join(new[] { new { K = 1 } }, r => r.Id, k => k.K, (r, k) => r.Name)", "row { K: int }")]
    [InlineData("R().Select(r => r.Day)", "value global::System.DayOfWeek")]
    [InlineData("R().Select(r => r.Counts)", "value int[]")]
    [InlineData("R().GroupBy(r => r.Id)", "groups System.Linq.IGrouping`2<int, global::Row>")]
    [InlineData("R().GroupBy(r => new { r.Id, r.Name })", "groups System.Linq.IGrouping`2<{ Id: int, Name: string }, global::Row>")]
    [InlineData("R().GroupBy(r => (int?)r.Id)", "groups System.Linq.IGrouping`2<System.Nullable`1<int>, global::Row>")]
    [InlineData("R().Zip(R().Select(r => r.Id))", "zip (global::Row, int)")]
    [InlineData("R().Select(r => new { r.Id }).First()", "row { Id: int }")]
    [InlineData("from r in R() where r.Id > 1 select new { r.Name }", "row { Name: string }")]
    [InlineData("R().Select(r => r.Id).Chunk(3)", "element int")]
    [InlineData("Kaminari.Query.ScanRows(new[] { new { A = 1 } })", "row { A: int }")]
    [InlineData("((Kaminari.Query)null!).As<(int, string)>()", "row (int, string)")]
    public void ATypeAQueryGives_IsRegistered(string query, string key) => Assert.Contains($"// {key}", Run($"{Rows} static object X() => {query}; }}"));

    /// <summary>What generated code cannot name, and what is known only to the caller, is left to reflection, without a word.</summary>
    [Theory]
    [InlineData("static object X() => R().Select(r => new Hidden(r.Id)); record Hidden(int Id);", "Hidden")]
    [InlineData("static object X() => R().Select(r => new { r.Id, H = new Hidden(r.Id) }); record Hidden(int Id);", "Hidden")]
    [InlineData("static object X<T>(IQueryable<T> rows) => rows.Select(r => new { r }).Take(3);", "{ r:")]
    [InlineData("static object X() => R().Select(r => new { r.Name }).Where(r => r.Name != null).Select(r => r.Name);", "row {")]
    public void ATypeItCannotReach_OrNobodyReads_IsNot(string code, string absent) => Assert.DoesNotContain(absent, Run($"{Rows} {code} }}"));

    [Fact]
    public void WithoutKaminari_NothingIsGenerated() =>
        Assert.Equal("", Run("static class Q { static object X() => new int[3].AsQueryable().Select(i => new { i }); }", kaminari: false));

    private const string Methods = """
        public interface IRule { double By(double a); }
        public class Rule : IRule { public double By(double a) => a; public virtual int Twice(int a) => a; }
        public delegate string Label(string a);
        public record Part(int Of, double Share);
        public class Even { public bool Is(int a) => a % 2 == 0; }
        public class Own : Rule { public override int Twice(int a) => 2 * a; }
        public readonly struct Limit { public int Cut(int a) => a; }
        public static class Of
        {
            public static double One(double a) => a;
            public static readonly Func<double, double> Rate = One;
            public static readonly Func<double, double>[] Rates = { One, One };
            public static readonly Label Named = a => a;
            private delegate int Unnamed(int a);
            private static readonly Unnamed Kept = a => a;
            public static object Z(IQueryable<Row> r) => r.Select(x => Kept(x.Id));
            public static readonly Func<int, bool> IsOdd = a => a % 2 == 1;
            public static bool IsEven(int a) => a % 2 == 0;
            public static string? Two(string a, int? b) => a;
            public static T Same<T>(T a) => a;
            public static int @checked(DayOfWeek a, decimal b) => 1;
            public static int Added(this int a, TimeSpan b) => a;
            public static int ByRef(in int a) => a;
            public static int Sum(int[] a) => 1;
            public static int Several(IEnumerable<string> a, List<double?> b) => 1;
            public static int Set(HashSet<int> a) => 1;
            public static double Taken(Part[] a) => 1;
            public static IEnumerable<Part> Cut(int a) { yield return new(a, 1); }
            public static int Sum(params object[] a) => 1;
            private static int Hidden(int a) => a;
            public static int Table(Dictionary<string, int> of, string a) => of[a];
            public static readonly Rule Now = new();
            public static object X(IQueryable<Row> r) => r.Select(x => Hidden(x.Id));
            public static object Y(IEnumerable<Row> r) => r.Select(x => One(x.Id)).ToList();
        }

        """;

    [Theory]
    [InlineData("R().Select(r => Of.One(r.Id))", "call global::Of.One(double)")]
    [InlineData("R().Where(r => r.Id > 1 && Of.Two(r.Name, r.Id) == null)", "call global::Of.Two(string, int?)")]
    [InlineData("R().Select(r => Of.Same(r.Name))", "call global::Of.Same<string>(string)")]
    [InlineData("R().Select(r => Of.@checked(r.Day, 2))", "call global::Of.checked(global::System.DayOfWeek, decimal)")]
    [InlineData("R().Select(r => r.Id.Added(TimeSpan.Zero))", "call global::Of.Added(int, global::System.TimeSpan)")]
    [InlineData("from r in R() let b = Of.One(r.Id) where b > 1 select b", "call global::Of.One(double)")]
    [InlineData("(System.Linq.Expressions.Expression<Func<Row, double>>)(r => Of.One(r.Id))", "call global::Of.One(double)")]
    [InlineData("R().Select(r => Math.BitIncrement((double)r.Id))", "call global::System.Math.BitIncrement(double)")]
    [InlineData("R().Select(r => r.Name.IsNormalized())", "call string.IsNormalized()")]
    [InlineData("R().Select(r => StringComparer.Ordinal.Compare(r.Name, \"a\"))", "call global::System.StringComparer.Compare(string, string)")]
    [InlineData("R().Select(r => Of.Now.By(r.Id))", "call global::Rule.By(double)")]
    [InlineData("R().Select(r => ((IRule)Of.Now).By(r.Id))", "call global::IRule.By(double)")]
    [InlineData("R().Select(r => new Own().Twice(r.Id))", "call global::Rule.Twice(int)")]
    [InlineData("R().Select(r => default(Limit).Cut(r.Id))", "call global::Limit.Cut(int)")]
    [InlineData("R().Select(r => Of.Table(new Dictionary<string, int>(), r.Name))", "call global::Of.Table(global::System.Collections.Generic.Dictionary<string, int>, string)")]
    [InlineData("R().Select(r => Of.Sum(r.Counts))", "call global::Of.Sum(int[])")]
    [InlineData("R().GroupBy(r => r.Day).Select(g => Of.Several(g.Select(r => r.Name), g.Select(r => (double?)r.Id).ToList()))", "call global::Of.Several(global::System.Collections.Generic.IEnumerable<string>, global::System.Collections.Generic.List<double?>)")]
    [InlineData("R().GroupBy(r => r.Day).Select(g => Of.Taken(g.Select(r => new Part(r.Id, 2)).ToArray()))", "call global::Of.Taken(global::Part[])")]
    [InlineData("R().GroupBy(r => r.Day).Select(g => Of.Taken(g.Select(r => new Part(r.Id, 2)).ToArray()))", "row global::Part")]
    [InlineData("R().SelectMany(r => Of.Cut(r.Id), (r, p) => new { r.Id, p.Of })", "call global::Of.Cut(int)")]
    [InlineData("R().SelectMany(r => Of.Cut(r.Id), (r, p) => new { r.Id, p.Of })", "row global::Part")]
    [InlineData("R().Select(r => Of.Rate(r.Id))", "call global::System.Func<double, double>.Invoke(double)")]
    [InlineData("R().Select(r => Of.Rate.Invoke(r.Id))", "call global::System.Func<double, double>.Invoke(double)")]
    [InlineData("R().Select(r => Of.Rates[1](r.Id))", "call global::System.Func<double, double>.Invoke(double)")]
    [InlineData("R().Select(r => Of.Named(r.Name))", "call global::Label.Invoke(string)")]
    [InlineData("R().Select(r => r.Counts.Count(Of.IsOdd))", "call global::System.Func<int, bool>.Invoke(int)")]
    [InlineData("R().Select(r => r.Counts.Count(Of.IsEven))", "call global::Of.IsEven(int)")]
    [InlineData("R().Select(r => r.Counts.Count(new Even().Is))", "call global::System.Func<int, bool>.Invoke(int)")]
    public void AMethodAQueryCalls_IsRegistered(string query, string key) => Assert.Contains($"// {key}", Run($"{Rows} static object X() => {query}; }} {Methods}"));

    /// <summary>Not one in a lambda that is a delegate, one code cannot name, nor one whose values are none of the engine's.</summary>
    [Theory]
    [InlineData("new Row[0].Select(r => Of.One(r.Id)).ToList()")]
    [InlineData("Of.One(2)")]
    [InlineData("R().Select(r => Of.Sum(r.Id, r.Name))")]
    [InlineData("R().Select(r => Of.Set(r.Counts.ToHashSet()))")]
    [InlineData("R().Select(r => new List<int>().Contains(r.Id))")]
    [InlineData("R().Select(r => r.Counts.Count())")]
    [InlineData("Of.X(R())")]
    [InlineData("Of.Rate(2)")]
    [InlineData("new int[3].Count(Of.IsOdd)")]
    public void AnyOtherMethod_IsNot(string code) => Assert.DoesNotContain("// call", Run($"{Rows} static object X() => {code}; }} {Methods}"));

    [Fact]
    public void AnEditElsewhere_GeneratesNothingAgain()
    {
        CSharpCompilation compilation = Compile($"{Rows} static object X() => R().Select(r => new {{ r.Id }}); }}", kaminari: true);
        GeneratorDriver driver = CSharpGeneratorDriver.Create([new QueryRowGenerator().AsSourceGenerator()],
            driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true));
        driver = driver.RunGenerators(compilation);
        driver = driver.RunGenerators(compilation.AddSyntaxTrees(CSharpSyntaxTree.ParseText("public class Other;")));
        IncrementalGeneratorRunStep[] outputs = [.. driver.GetRunResult().Results[0].TrackedOutputSteps.SelectMany(static s => s.Value)];
        Assert.NotEmpty(outputs);
        Assert.All(outputs.SelectMany(static s => s.Outputs), static o => Assert.Equal(IncrementalStepRunReason.Cached, o.Reason));
    }

    private static CSharpCompilation Compile(string code, bool kaminari)
    {
        const string usings = "using System; using System.Collections.Generic; using System.Linq;\n";
        string[] assemblies = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator);
        CSharpParseOptions options = new(LanguageVersion.CSharp12);
        return CSharpCompilation.Create("Rows",
            [CSharpSyntaxTree.ParseText(usings + code, options, "Rows.cs"), .. kaminari ? [CSharpSyntaxTree.ParseText(usings + Kaminari, options, "Kaminari.cs")] : (SyntaxTree[])[]],
            assemblies.Select(static a => MetadataReference.CreateFromFile(a)),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
    }

    /// <summary>The file generated for <paramref name="code"/>, which compiles; empty for none.</summary>
    private static string Run(string code, bool kaminari = true)
    {
        GeneratorDriver driver = CSharpGeneratorDriver.Create([new QueryRowGenerator().AsSourceGenerator()], parseOptions: new CSharpParseOptions(LanguageVersion.CSharp12))
            .RunGeneratorsAndUpdateCompilation(Compile(code, kaminari), out Compilation updated, out ImmutableArray<Diagnostic> reported);
        Assert.Empty(reported);
        Assert.Empty(updated.GetDiagnostics().Where(static d => d.Severity == DiagnosticSeverity.Error));
        return driver.GetRunResult().GeneratedTrees is [var file] ? file.ToString() : "";
    }
}
