using System.Diagnostics;
using System.Reflection;
using System.Text.RegularExpressions;

namespace Kaminari.Aot.Tests;

/// <summary>Kaminari.Aot.App published once with Native AOT (about a minute; needs the platform's C toolchain).</summary>
public sealed class PublishedApp : IAsyncLifetime
{
    private readonly DirectoryInfo _scratch = Directory.CreateTempSubdirectory("kaminari-aot-");

    private string Program => Path.Combine(_scratch.FullName, "app", OperatingSystem.IsWindows() ? "Kaminari.Aot.App.exe" : "Kaminari.Aot.App");

    /// <summary>What publishing wrote.</summary>
    public string Log { get; private set; } = "";

    public async Task InitializeAsync()
    {
        // (Of a program that is up to date the native compiler would not run, and say nothing.)
        DirectoryInfo made = new(Path.Combine(Path.GetDirectoryName(Metadata("AotApp"))!, "obj", "Release"));
        if (made.Exists)
        {
            foreach (DirectoryInfo native in made.GetDirectories("native", SearchOption.AllDirectories)) native.Delete(recursive: true);
        }
        var (published, log) = await Run("dotnet", ["publish", Metadata("AotApp"), "-c", "Release", "-o", Path.Combine(_scratch.FullName, "app"), "--nologo", "-nodeReuse:false"]);
        Assert.True(published == 0, log);
        Log = log;
    }

    public Task DisposeAsync()
    {
        _scratch.Delete(recursive: true);
        return Task.CompletedTask;
    }

    /// <summary>A new directory for one test's files.</summary>
    public string NewDirectory() => _scratch.CreateSubdirectory(Guid.NewGuid().ToString("N")).FullName;

    public Task<(int ExitCode, string Output)> Run(params string[] arguments) => Run(Program, arguments);

    public static string Metadata(string key) =>
        typeof(PublishedApp).Assembly.GetCustomAttributes<AssemblyMetadataAttribute>().Single(a => a.Key == key).Value!;

    private static async Task<(int ExitCode, string Output)> Run(string program, string[] arguments)
    {
        using Process process = Process.Start(new ProcessStartInfo(program, arguments) { RedirectStandardOutput = true, RedirectStandardError = true })!;
        Task<string> output = process.StandardOutput.ReadToEndAsync(), errors = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync();
        return (process.ExitCode, await output + await errors);
    }
}

public sealed partial class NativeAotTests(PublishedApp app) : IClassFixture<PublishedApp>
{
    [GeneratedRegex(@"warning IL\d+: (?:<StartupCode\$)?Kaminari[.-](\w+).*")]
    private static partial Regex Warnings { get; }

    /// <summary>Who publishes a program is not warned of our assemblies: what their reflection does is tested, by the tests beside this one.</summary>
    [Fact]
    public void Publishing_WarnsOfNoneOfOurAssemblies()
    {
        ILookup<bool, string> warnings = Warnings.Matches(app.Log).ToLookup(static m => m.Groups[1].Value == "Tests", static m => m.Value.Trim());
        Assert.NotEmpty(warnings[true]); // (The compiler ran, and spoke of the queries themselves: C# makes an anonymous type in a tree by a method .NET warns of.)
        Assert.True(!warnings[false].Any(), string.Join('\n', warnings[false].Distinct()));
    }

    [Fact]
    public async Task FrameRowTypes_WorkWithoutDynamicCode()
    {
        var (failures, lines) = await app.Run(app.NewDirectory());
        Assert.True(failures == 0, lines);
        Assert.Contains("ok no dynamic code", lines);
    }

    /// <summary>The 99 TPC-DS texts give the plans they give under the JIT, and refused texts the same messages.</summary>
    [Fact]
    public async Task SqlTexts_CompileToTheJitsPlans()
    {
        string tables = PublishedApp.Metadata("SqlTables"), queries = PublishedApp.Metadata("SqlQueries"), output = app.NewDirectory();
        var (exit, lines) = await app.Run("plans", tables, queries, output);
        Assert.True(exit == 0, lines);
        (string Name, string Text)[] expected = [.. SqlPlans.All(tables, queries)];
        Assert.True(expected.Length > 99);
        Assert.All(expected, plan =>
        {
            Assert.DoesNotContain("NOT REFUSED", plan.Text);
            Assert.Equal(plan.Text, File.ReadAllText(Path.Combine(output, plan.Name)));
        });
    }

    /// <summary>Every LINQ query of Kaminari.Tests gives the rows it gives under the JIT, or is refused as there.</summary>
    [Fact]
    public async Task LinqQueries_GiveTheJitsRows()
    {
        var (exit, output) = await app.Run("shapes");
        Assert.True(exit == 0, output);
        Dictionary<string, string> actual = output.Split('\n').Where(static line => line.Contains('\t')).Select(static line => line.Split('\t', 2)).ToDictionary(static l => l[0], static l => l[1]);
        (string Name, string Text)[] expected = [.. ShapeRuns.All()];
        Assert.True(expected.Length > 600);
        // (With the generated code here as there: that it reads what is there LINQ to Objects tells.)
        Assert.All(expected.Zip(ShapeRuns.OfObjects()), static both => Assert.True(both.First.Text == "REFUSED" || both.First.Text == both.Second.Text, $"{both.First.Name}: {Short(both.First.Text)}\n    and not: {Short(both.Second.Text)}"));
        string[] wrong = [.. expected.Where(e => actual.GetValueOrDefault(e.Name) != e.Text).Select(e => $"AOT {e.Name}: {Short(actual.GetValueOrDefault(e.Name))}\n    and not: {Short(e.Text)}")];
        Assert.True(wrong.Length == 0, $"{wrong.Length} queries differ:\n{string.Join('\n', wrong)}");

        static string Short(string? text) => text is null ? "nothing" : text.Length > 300 ? text[..300] : text;
    }

    /// <summary>SQL over a Parquet file, from the text to the rows on the managed engine, gives what it gives under the JIT.</summary>
    [Fact]
    public async Task SqlOverParquet_OnTheEngine_GivesTheJitsRows()
    {
        var (exit, rows) = await app.Run("engine", app.NewDirectory());
        Assert.True(exit == 0, rows);
        string expected = EngineQueries.Run(app.NewDirectory());
        Assert.Equal(expected, rows);
        // All queries run but one, which is refused, its part named.
        Assert.Equal(1, expected.Split("does not run this plan").Length - 1);
        Assert.Contains("Std 1(DISTINCT ", expected);
        Assert.Contains("\nNOTE 1\tüber\tnote: note 1 of note 1\tnote 1!\t", expected);
        Assert.Contains("\n2994\ttrue\tconstant text beyond a view\n", expected);
    }
}
