using System.Collections.Immutable;
using System.Globalization;
using Kaminari.Sazanami.CodeFixes;
using Kaminari.Sazanami.Generators;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CodeActions;
using Microsoft.CodeAnalysis.CodeFixes;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Sazanami.Tests;

/// <summary>KFR003: rows of an unmarked type in a project built for Native AOT, and the fix that marks it.</summary>
public sealed class UnmarkedRowTests
{
    /// <summary>An API as the libraries': a type parameter of a method, of a type, of an extension.</summary>
    private const string Api = """
        using System;
        using System.Collections.Generic;
        using System.Linq;
        using Kaminari.Sazanami.Data.Generated;
        namespace Lib
        {
            public class Frame
            {
                public static Frame From<[RowType] T>(IEnumerable<T> rows) => new();
                public List<T> Rows<[RowType] T>() => [];
                public Frame Map<[RowType] TIn, [RowType] TOut>(Func<TIn, TOut> map) => this;
                public T Value<T>() => default!;
            }
            public class Reader<[RowType] T> { public static Reader<T> Open() => new(); }
            public static class Extensions { public static T[] ToRows<[RowType] T>(this Frame frame) => []; }
        }
        """;

    // One set for all the tests: loading them is most of the time of one.
    private static readonly ImmutableArray<MetadataReference> References =
        [.. ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator).Select(static a => MetadataReference.CreateFromFile(a))];

    private const string Order = "public record Order(int Id);\n";

    [Theory]
    [InlineData("new Frame().Rows<Order>();", "Rows<Order>")]
    [InlineData("Frame.From([new Order(1)]);", "From")]
    [InlineData("Reader<Order>.Open();", "Open")]
    [InlineData("new Reader<Order>();", "Reader<Order>")]
    [InlineData("Reader<Order> r = new();", "new()")]
    [InlineData("new Frame().ToRows<Order>();", "ToRows<Order>")]
    [InlineData("new Frame()?.Rows<Order>();", "Rows<Order>")]
    [InlineData("Func<List<Order>> f = new Frame().Rows<Order>;", "Rows<Order>")]
    [InlineData("new Frame().Map((Order o) => o);", "Map")] // once, though it is both
    [InlineData("new Kaminari.Sazanami.Data.Building.ArrowRowBuilder<Order>();", "Kaminari.Sazanami.Data.Building.ArrowRowBuilder<Order>")]
    public async Task EachWayToGiveTheType_IsOneWarning(string statement, string at)
    {
        Document document = Project($"class C {{ void M() {{ {statement} }} }}\n{Order}");
        Diagnostic diagnostic = Assert.Single(await Warnings(document.Project));
        Assert.Equal(("KFR003", DiagnosticSeverity.Warning), (diagnostic.Id, diagnostic.Severity));
        Assert.Contains("Rows of 'Order'", diagnostic.GetMessage(CultureInfo.InvariantCulture));
        Assert.EndsWith("Mark it [FrameRow].", diagnostic.GetMessage(CultureInfo.InvariantCulture));
        Assert.Equal(at, (await document.GetTextAsync()).ToString(diagnostic.Location.SourceSpan));
    }

    [Theory]
    [InlineData("new Frame().Rows<int>();")]
    [InlineData("new Frame().Rows<DateOnly?>();")]
    [InlineData("new Frame().Rows<string>();")]
    [InlineData("new Frame().Rows<DayOfWeek>();")]
    [InlineData("new Frame().Rows<List<int>>();")]
    [InlineData("new Frame().Rows<Marked>();")]
    [InlineData("new Frame().Rows<MarkedStruct?>();")]
    [InlineData("new Frame().Value<Order>();")]
    [InlineData("new Frame().Rows<T>();")]
    public async Task ValuesMarkedTypesAndTypeParameters_AreNot(string statement) => Assert.Empty(await Warnings(Project(
        $"class C {{ void M<T>() {{ {statement} }} }}\n[Kaminari.Sazanami.FrameRow] public record Marked(int Id);\n[Kaminari.Sazanami.FrameRow] public record struct MarkedStruct(int Id);\n{Order}").Project));

    /// <summary>What the fix cannot mark says what else to do, and offers no fix.</summary>
    [Theory]
    [InlineData("Frame.From([new { A = 1 }]);", "Use a record marked [FrameRow] in its place")]
    [InlineData("new Frame().Rows<(int A, int B)>();", "Use a record marked [FrameRow] in its place")]
    [InlineData("new Frame().Rows<Version>();", "Mark it in System.")]
    [InlineData("new Frame().Rows<Hidden>();", "Make it (and the types it is nested in) internal or public.")]
    [InlineData("new Frame().Rows<Box<int>>();", "it is generic")]
    public async Task WhatCannotBeMarked_SaysWhatToDo(string statement, string advice)
    {
        Document document = Project($"class C {{ private record Hidden(int A); void M() {{ {statement} }} }}\npublic record Box<T>(T Value);");
        Diagnostic diagnostic = Assert.Single(await Warnings(document.Project));
        Assert.Contains(advice, diagnostic.GetMessage(CultureInfo.InvariantCulture));
        Assert.Empty(await Fixes(document, diagnostic));
    }

    [Fact]
    public async Task WithoutAot_ThereIsNoWarning() =>
        Assert.Empty(await Warnings(Project($"class C {{ void M() => new Frame().Rows<Order>(); }}\n{Order}").Project, aot: false));

    [Fact]
    public async Task TheFix_MarksTheDeclaration_InItsFile()
    {
        Document document = Project("class C { void M() => new Frame().Rows<Shop.Order>(); }", """
            using System;

            namespace Shop;

            /// <summary>An order.</summary>
            [Serializable]
            public record Order(int Id);
            """);
        CodeAction fix = Assert.Single(await Fixes(document, Assert.Single(await Warnings(document.Project))));
        Solution solution = await Apply(fix);
        Assert.Equal("""
            using System;
            using Kaminari.Sazanami;

            namespace Shop;

            /// <summary>An order.</summary>
            [Serializable]
            [FrameRow]
            public record Order(int Id);
            """, await Text(solution, "Types.cs"));
        Assert.Empty(await Warnings(solution.Projects.Single()));
    }

    /// <summary>A file without usings gets one; where the name is another type's, the attribute is named in full.</summary>
    [Theory]
    [InlineData("public record Order(int Id);", "using Kaminari.Sazanami;\n\n[FrameRow]\npublic record Order(int Id);")]
    [InlineData("using Zebra;\n\npublic record Order(int Id);\nnamespace Zebra { }", "using Kaminari.Sazanami;\nusing Zebra;\n\n[FrameRow]\npublic record Order(int Id);\nnamespace Zebra { }")]
    [InlineData("public record Order(int Id);\nclass FrameRowAttribute;", "[global::Kaminari.Sazanami.FrameRow]\npublic record Order(int Id);\nclass FrameRowAttribute;")]
    public async Task TheFix_BringsTheName(string types, string marked)
    {
        Document document = Project("class C { void M() => new Frame().Rows<Order>(); }", types);
        Solution solution = await Apply(Assert.Single(await Fixes(document, Assert.Single(await Warnings(document.Project)))));
        Assert.Equal(marked, await Text(solution, "Types.cs"));
        Assert.Empty(await Warnings(solution.Projects.Single()));
    }

    /// <summary>Many calls naming a type mark it once; the using that is there is not added again.</summary>
    [Theory]
    [InlineData(FixAllScope.Document)]
    [InlineData(FixAllScope.Project)]
    [InlineData(FixAllScope.Solution)]
    public async Task FixAll_MarksEachTypeOnce(FixAllScope scope)
    {
        Document document = Project("class C { void M() { new Frame().Rows<Order>(); new Frame().Rows<Order>(); Frame.From(new Line[1]); } }", """
            using Kaminari.Sazanami;

            public record Order(int Id);

            // A line.
            public struct Line { public int A { get; set; } }
            """);
        ImmutableArray<Diagnostic> warnings = await Warnings(document.Project);
        Assert.Equal(3, warnings.Length);
        MarkFrameRowFix provider = new();
        CodeAction? all = await provider.GetFixAllProvider().GetFixAsync(
            new FixAllContext(document, provider, scope, "Mark the type [FrameRow]", provider.FixableDiagnosticIds, new Known(warnings), CancellationToken.None));
        Solution solution = await Apply(all!);
        Assert.Equal("""
            using Kaminari.Sazanami;

            [FrameRow]
            public record Order(int Id);

            // A line.
            [FrameRow]
            public struct Line { public int A { get; set; } }
            """, await Text(solution, "Types.cs"));
        Assert.Empty(await Warnings(solution.Projects.Single()));
    }

    private sealed class Known(ImmutableArray<Diagnostic> diagnostics) : FixAllContext.DiagnosticProvider
    {
        public override Task<IEnumerable<Diagnostic>> GetAllDiagnosticsAsync(Project project, CancellationToken stop) => Task.FromResult<IEnumerable<Diagnostic>>(diagnostics);

        public override Task<IEnumerable<Diagnostic>> GetDocumentDiagnosticsAsync(Document document, CancellationToken stop) => Task.FromResult<IEnumerable<Diagnostic>>(diagnostics);

        public override Task<IEnumerable<Diagnostic>> GetProjectDiagnosticsAsync(Project project, CancellationToken stop) => Task.FromResult<IEnumerable<Diagnostic>>([]);
    }

    private static Document Project(string calls, string types = "")
    {
        Project project = new AdhocWorkspace().AddProject("Rows", LanguageNames.CSharp)
            .WithMetadataReferences(References)
            .WithCompilationOptions(new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary))
            .WithParseOptions(new CSharpParseOptions(LanguageVersion.CSharp12))
            .AddDocument("Api.cs", Api).Project
            .AddDocument("Types.cs", types).Project;
        return project.AddDocument("Calls.cs", $"using System; using System.Collections.Generic; using Lib;\n{calls}");
    }

    private static async Task<ImmutableArray<Diagnostic>> Warnings(Project project, bool aot = true)
    {
        Compilation compilation = (await project.GetCompilationAsync())!;
        Assert.Empty(compilation.GetDiagnostics().Where(static d => d.Severity == DiagnosticSeverity.Error));
        CompilationWithAnalyzers analyzed = compilation.WithAnalyzers([new UnmarkedRowAnalyzer()], new AnalyzerOptions([], new Options(aot)));
        return await analyzed.GetAnalyzerDiagnosticsAsync();
    }

    private static async Task<List<CodeAction>> Fixes(Document document, Diagnostic diagnostic)
    {
        List<CodeAction> fixes = [];
        await new MarkFrameRowFix().RegisterCodeFixesAsync(new CodeFixContext(document, diagnostic, (fix, _) => fixes.Add(fix), CancellationToken.None));
        return fixes;
    }

    private static async Task<Solution> Apply(CodeAction fix) =>
        Assert.IsType<ApplyChangesOperation>(Assert.Single(await fix.GetOperationsAsync(CancellationToken.None))).ChangedSolution;

    private static async Task<string> Text(Solution solution, string file) =>
        (await solution.Projects.Single().Documents.Single(d => d.Name == file).GetTextAsync()).ToString().ReplaceLineEndings("\n");

    /// <summary>What the SDK shows analyzers of a project with or without PublishAot.</summary>
    private sealed class Options(bool aot) : AnalyzerConfigOptionsProvider
    {
        public override AnalyzerConfigOptions GlobalOptions { get; } = new Values(aot);

        public override AnalyzerConfigOptions GetOptions(SyntaxTree tree) => GlobalOptions;

        public override AnalyzerConfigOptions GetOptions(AdditionalText file) => GlobalOptions;

        private sealed class Values(bool aot) : AnalyzerConfigOptions
        {
            public override bool TryGetValue(string key, out string value)
            {
                value = aot ? "true" : "false";
                return key == "build_property.EnableAotAnalyzer";
            }
        }
    }
}
