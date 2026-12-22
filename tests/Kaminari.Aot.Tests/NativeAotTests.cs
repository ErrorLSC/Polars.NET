using System.Diagnostics;
using System.Reflection;

namespace Kaminari.Aot.Tests;

/// <summary>Publishes Kaminari.Aot.App with Native AOT (about a minute; needs the platform's C toolchain) and runs it.</summary>
public sealed class NativeAotTests
{
    [Fact]
    public async Task FrameRowTypes_WorkWithoutDynamicCode()
    {
        string project = typeof(NativeAotTests).Assembly.GetCustomAttributes<AssemblyMetadataAttribute>().Single(static a => a.Key == "AotApp").Value!;
        DirectoryInfo scratch = Directory.CreateTempSubdirectory("kaminari-aot-");
        try
        {
            string app = Path.Combine(scratch.FullName, "app"), data = scratch.CreateSubdirectory("data").FullName;
            var (published, log) = await Run("dotnet", ["publish", project, "-c", "Release", "-o", app, "--nologo", "-nodeReuse:false"]);
            Assert.True(published == 0, log);
            var (failures, lines) = await Run(Path.Combine(app, OperatingSystem.IsWindows() ? "Kaminari.Aot.App.exe" : "Kaminari.Aot.App"), [data]);
            Assert.True(failures == 0, lines);
            Assert.Contains("ok no dynamic code", lines);
        }
        finally
        {
            scratch.Delete(recursive: true);
        }
    }

    private static async Task<(int ExitCode, string Output)> Run(string program, string[] arguments)
    {
        using Process process = Process.Start(new ProcessStartInfo(program, arguments) { RedirectStandardOutput = true, RedirectStandardError = true })!;
        Task<string> output = process.StandardOutput.ReadToEndAsync(), errors = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync();
        return (process.ExitCode, await output + await errors);
    }
}
