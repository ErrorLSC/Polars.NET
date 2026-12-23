using System.Diagnostics;
using System.Reflection;

namespace Kaminari.Aot.Tests;

/// <summary>Kaminari.Aot.App published once with Native AOT (about a minute; needs the platform's C toolchain).</summary>
public sealed class PublishedApp : IAsyncLifetime
{
    private readonly DirectoryInfo _scratch = Directory.CreateTempSubdirectory("kaminari-aot-");

    private string Program => Path.Combine(_scratch.FullName, "app", OperatingSystem.IsWindows() ? "Kaminari.Aot.App.exe" : "Kaminari.Aot.App");

    public async Task InitializeAsync()
    {
        var (published, log) = await Run("dotnet", ["publish", Metadata("AotApp"), "-c", "Release", "-o", Path.Combine(_scratch.FullName, "app"), "--nologo", "-nodeReuse:false"]);
        Assert.True(published == 0, log);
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

public sealed class NativeAotTests(PublishedApp app) : IClassFixture<PublishedApp>
{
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

    /// <summary>SQL over a Parquet file, from the text to the rows on the managed engine, gives what it gives under the JIT.</summary>
    [Fact]
    public async Task SqlOverParquet_OnTheEngine_GivesTheJitsRows()
    {
        var (exit, rows) = await app.Run("engine", app.NewDirectory());
        Assert.True(exit == 0, rows);
        string expected = EngineQueries.Run(app.NewDirectory());
        Assert.Equal(expected, rows);
        // All queries run but two, which are refused, each part named.
        Assert.Equal(2, expected.Split("does not run this plan").Length - 1);
        Assert.Contains("SumOrNull(DISTINCT ", expected);
        Assert.Contains("len_chars(col(\"Note\"))", expected);
        Assert.Contains("\nNOTE 1\tüber\tnote: note 1 of note 1\tnote 1!\t", expected);
        Assert.Contains("\n2994\ttrue\tconstant text beyond a view\n", expected);
    }
}
