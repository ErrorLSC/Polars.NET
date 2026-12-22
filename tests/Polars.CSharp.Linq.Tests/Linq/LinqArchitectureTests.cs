using System.Text.RegularExpressions;
using System.Xml.Linq;

namespace Polars.CSharp.Tests;

/// <summary>
/// Guards the layering of the compiler: Samidare is pure symbolic code that must not reference Polars.NET.Core
/// or the Polars backend, and Sazanami sits below it.
/// </summary>
public partial class LinqArchitectureTests
{
    private static readonly Regex ForbiddenInFrontend = new(
        @"\bPolars\.NET\.Core\b"
        + @"|^\s*(open|namespace)\s+Polars\."     // Samidare has its own namespaces
        + @"|\bPolarsWrapper\b"
        + @"|\b[A-Z]\w*Handle\b"                    // LazyFrameHandle, ExprHandle, DataFrameHandle, ...
        + @"|\bIDataFrameMaterializer\b"
        + @"|Backend\.Polars",
        RegexOptions.Multiline | RegexOptions.Compiled);

    // IR files carry their own vocabulary (LogicalTypes, JoinKind, RankMethod, ...) and must not use Polars enums.
    private static readonly Regex ForbiddenInIr = new(
        @"Polars\.NET\.Core\.Enums|\bPl[A-Z]\w*\b",
        RegexOptions.Compiled);

    // The frontend reads method-enum arguments by value and maps them to the IR vocabulary.
    private static readonly Regex ForbiddenVocabularyInFrontend = new(
        @"\bPl[A-Z]\w*\b",
        RegexOptions.Compiled);

    private static string FindRepoRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir != null && !File.Exists(Path.Combine(dir.FullName, "Polars.NET.slnx")))
            dir = dir.Parent;
        return dir?.FullName ?? throw new InvalidOperationException("Repository root (Polars.NET.slnx) not found.");
    }

    private static string SamidareDir => Path.Combine(FindRepoRoot(), "kernel", "Samidare");

    private static List<string> SamidareSources() =>
        XDocument.Load(Path.Combine(SamidareDir, "Samidare.fsproj"))
            .Descendants("Compile")
            .Select(e => e.Attribute("Include")!.Value.Replace('\\', '/'))
            .ToList();

    private static List<string> ProjectReferences(params string[] projectPath) =>
        XDocument.Load(Path.Combine([FindRepoRoot(), .. projectPath]))
            .Descendants("ProjectReference")
            .Select(e => Path.GetFileNameWithoutExtension(e.Attribute("Include")!.Value.Replace('\\', '/')))
            .ToList();

    private static string StripComments(string source)
    {
        var noBlock = Regex.Replace(source, @"\(\*[\s\S]*?\*\)", m => new string('\n', m.Value.Count(c => c == '\n')));
        return string.Join('\n', noBlock.Split('\n').Select(line =>
        {
            int idx = line.IndexOf("//", StringComparison.Ordinal);
            return idx >= 0 ? line[..idx] : line;
        }));
    }

    [Fact]
    [Trait("Architecture", "LinqLayering")]
    public void Projects_Follow_The_Dependency_Direction()
    {
        // The source generator and the code fixes are packed with Sazanami, not referenced by its assembly, and stand on
        // none of the projects.
        Assert.Equal(["Sazanami.Generators", "Sazanami.CodeFixes"], ProjectReferences("kernel", "Sazanami", "Sazanami.csproj"));
        Assert.Empty(ProjectReferences("kernel", "Sazanami.Generators", "Sazanami.Generators.csproj"));
        Assert.Empty(ProjectReferences("kernel", "Sazanami.CodeFixes", "Sazanami.CodeFixes.csproj"));
        Assert.Equal(["Sazanami"], ProjectReferences("kernel", "Samidare", "Samidare.fsproj"));
        // Core hosts the LINQ provider, the compiler's Polars backend: it reaches the compiler through its facade.
        Assert.Equal(["Sazanami", "Samidare", "Seseragi.Lakehouse", "Seseragi.Files"], ProjectReferences("kernel", "Polars.NET.Core", "Polars.NET.Core.csproj"));
        // File formats take row filters in the compiler's IR (pushdown), so they see Samidare too.
        Assert.Equal(["Sazanami", "Samidare"], ProjectReferences("kernel", "Seseragi", "Files", "Seseragi.Files.csproj"));
        // IO kernels (table formats and their catalogs): they implement Samidare's contracts, so they may see the
        // compiler, never the other way round.
        Assert.Equal(["Sazanami", "Seseragi.Files", "Samidare"], ProjectReferences("kernel", "Seseragi", "Lakehouse", "Seseragi.Lakehouse.csproj"));
    }

    // The object store clients stand on the BCL, the file system contracts and the shared HTTP transport
    // (Kaminari.Sazanami.Network) only, so they can leave the lakehouse project for an engine of their own without
    // being untangled first.
    // Sazanami.Buffers too: storage moves bytes in native memory (NativeBufferWriter, NativeByteBuffer), off the managed heap.
    // Seseragi.Files.IO too: the file store contracts and the write stream every store's uploads share (FileWriteStream),
    // which moved there from the lakehouse when the dataset writers came; nothing else of the file formats.
    // Sazanami.Concurrency too: DualMode, by which each storage call runs blocking or asynchronously from one implementation.
    // Sazanami.Text too: the UTF-8 text kernels answers are read with (a body's first line cut at a character), and
    // the span XML scanner of the stores' XML answers.
    // Sazanami.Json too: token answers and OAuth errors read by field (JsonFields), as the catalogs read theirs.
    [GeneratedRegex(
        @"^\s*using\s+(?!System\b|Kaminari\.Seseragi\.Lakehouse\.(Storage|Engine)\b|Kaminari\.Sazanami\.(Network|Buffers|Concurrency|Text|Json)\b|Kaminari\.Seseragi\.Files\.IO\b)[\w.]+\s*;"
        + @"|\bKaminari\.Samidare\b|\bKaminari\.Sazanami\.(?!Network\b|Buffers\b|Concurrency\b|Text\b|Json\b)\w+"
        + @"|\bKaminari\.Seseragi\.Lakehouse\.(?!Storage\b|Engine\b)\w+"
        + @"|\bKaminari\.Seseragi\.Files\.(?!IO\b)\w+")]
    private static partial Regex ForbiddenInStorage();

    [Fact]
    [Trait("Architecture", "LinqLayering")]
    public void Storage_Stands_On_The_Bcl_And_The_File_System_Contracts_Only()
    {
        var root = Path.Combine(FindRepoRoot(), "kernel", "Seseragi", "Lakehouse", "Storage");
        var violations = Directory.EnumerateFiles(root, "*.cs", SearchOption.AllDirectories)
            .SelectMany(path => StripComments(File.ReadAllText(path)).Split('\n').Select((line, i) => (path, line, number: i + 1)))
            .Where(x => ForbiddenInStorage().IsMatch(x.line))
            .Select(x => $"{Path.GetRelativePath(root, x.path)}:{x.number}: {x.line.Trim()}")
            .ToList();

        Assert.True(violations.Count == 0, "Storage may use only System.*, Lakehouse.Engine, Sazanami.Network, Sazanami.Buffers, Sazanami.Concurrency, Sazanami.Text, Sazanami.Json and Seseragi.Files.IO:\n" + string.Join('\n', violations));
    }

    // The product's own names are no mention of the backend: its settings' environment variables (POLARS_NET_…).
    [GeneratedRegex(@"\bPOLARS_NET_\w*")]
    private static partial Regex ProductNames();

    [Theory]
    [Trait("Architecture", "LinqLayering")]
    [InlineData("Samidare")]
    [InlineData("Sazanami")]
    [InlineData("Seseragi")]
    public void Backend_Neutral_Projects_Do_Not_Mention_The_Backend(string project)
    {
        var root = Path.Combine(FindRepoRoot(), "kernel", project);
        var mentions = Directory.EnumerateFiles(root, "*", SearchOption.AllDirectories)
            .Where(path => path.EndsWith(".cs", StringComparison.Ordinal) || path.EndsWith(".fs", StringComparison.Ordinal))
            .Where(path => !path.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal)
                        && !path.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.Ordinal))
            .SelectMany(path => File.ReadLines(path).Select((line, i) => (path, line, number: i + 1)))
            .Where(x => ProductNames().Replace(x.line, "").Contains("polars", StringComparison.OrdinalIgnoreCase))
            .Select(x => $"{Path.GetRelativePath(root, x.path)}:{x.number}: {x.line.Trim()}")
            .ToList();

        Assert.True(mentions.Count == 0, $"{project} must stay backend-neutral:\n" + string.Join('\n', mentions));
    }

    [Fact]
    [Trait("Architecture", "LinqLayering")]
    public void Samidare_Does_Not_Reference_Polars_Or_Native_Handles()
    {
        var violations = new List<string>();

        foreach (var file in SamidareSources())
        {
            var lines = StripComments(File.ReadAllText(Path.Combine(SamidareDir, file))).Split('\n');
            for (int i = 0; i < lines.Length; i++)
            {
                var match = ForbiddenInFrontend.Match(lines[i]);
                if (match.Success)
                    violations.Add($"{file}:{i + 1}: '{match.Value.Trim()}'  ->  {lines[i].Trim()}");
            }
        }

        Assert.True(violations.Count == 0,
            "Samidare must not reference Polars.NET.Core, PolarsWrapper, native handles or Backend.Polars:\n" + string.Join('\n', violations));
    }

    [Fact]
    [Trait("Architecture", "LinqLayering")]
    public void Samidare_Uses_Its_Own_Vocabulary_Instead_Of_Polars_Enums()
    {
        var violations = new List<string>();

        foreach (var file in SamidareSources())
        {
            var rule = file.StartsWith("IR/", StringComparison.Ordinal) ? ForbiddenInIr : ForbiddenVocabularyInFrontend;
            var lines = StripComments(File.ReadAllText(Path.Combine(SamidareDir, file))).Split('\n');
            for (int i = 0; i < lines.Length; i++)
            {
                var match = rule.Match(lines[i]);
                if (match.Success)
                    violations.Add($"{file}:{i + 1}: '{match.Value}'  ->  {lines[i].Trim()}");
            }
        }

        Assert.True(violations.Count == 0,
            "IR must use its own vocabulary (LogicalType, JoinKind, RankMethod, ...); Polars enums are mapped in Backend/Polars/PolarsVocabulary.fs:\n"
            + string.Join('\n', violations));
    }
}
