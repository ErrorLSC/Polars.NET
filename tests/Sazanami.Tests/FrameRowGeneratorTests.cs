using System.Collections.Immutable;
using System.Globalization;
using Kaminari.Sazanami.Generators;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Sazanami.Tests;

/// <summary>The generator of [FrameRow] by itself: what it refuses, how it says so, and that it runs again only for what changed.</summary>
public sealed class FrameRowGeneratorTests
{
    [Theory]
    [InlineData("[FrameRow] public record R<T>(T A);", "KFR001", "'R<T>'", "it is generic")]
    [InlineData("public class O<T> { [FrameRow] public record R(int A); }", "KFR001", "'O<T>.R'", "it is generic")]
    [InlineData("public class O { [FrameRow] private record R(int A); }", "KFR001", "'O.R'", "internal or public")]
    [InlineData("[FrameRow] file record R(int A);", "KFR001", "'R'", "internal or public")]
    [InlineData("[FrameRow] public abstract record R(int A);", "KFR001", "'R'", "abstract")]
    [InlineData("[FrameRow] public static class R { public static int A => 1; }", "KFR001", "'R'", "no instances")]
    [InlineData("[FrameRow] public ref struct R { public int A { get; set; } }", "KFR001", "'R'", "no instances")]
    [InlineData("[FrameRow] public class R : List<int>;", "KFR001", "'R'", "collection")]
    [InlineData("[FrameRow] public class R { int A { get; set; } }", "KFR001", "'R'", "no public property or field")]
    [InlineData("[FrameRow] public record R((int, int) Pair);", "KFR002", "'R.Pair' of type '(int, int)'", "record with named members")]
    [InlineData("[FrameRow] public record R(List<Tuple<int>> Pairs);", "KFR002", "'R.Pairs' of type 'System.Collections.Generic.List<System.Tuple<int>>'", "tuples")]
    [InlineData("[FrameRow] public record R(Microsoft.FSharp.Core.FSharpOption<int> A);", "KFR002", "'R.A'", "T? for an option")]
    [InlineData("[FrameRow] public record R(int A, R? Next);", "KFR002", "'R.Next' of type 'R?'", "contains itself")]
    [InlineData("[FrameRow] public record R(Child One); public record Child(List<Child> More);", "KFR002", "'Child.More'", "contains itself")]
    [InlineData("[FrameRow] public record R(int[,] Grid);", "KFR002", "'R.Grid' of type 'int[*,*]'", "array of arrays")]
    [InlineData("[FrameRow] public record R(IGrouping<int, string> Group);", "KFR002", "'R.Group'", "a group")]
    [InlineData("[FrameRow] public class R { public Span<int> A => default; }", "KFR002", "'R.A'", "Make it an array")]
    [InlineData("[FrameRow] public class R { int a; public ref int A => ref a; }", "KFR002", "'R.A'", "a reference")]
    [InlineData("[FrameRow] public class R { public Box<int> B { get; set; } } public class Box<T> { public T V { private get; set; } }", "KFR002", "'Box<int>.V'", "getter internal or public")]
    [InlineData("[FrameRow] public class R { public Box<int> B { get; set; } } public class Box<T> { public T V { get; init; } }", "KFR002", "'Box<int>.V'", "Make the setter public")]
    [InlineData("[FrameRow] public class R { public Box<int> B { get; set; } } public class Box<T> { public T V { get; } private Box(T v) => V = v; }", "KFR002", "'Box<int>..ctor'", "public constructor")]
    [InlineData("[FrameRow] public class R { public int A { get; } public R(ref int a) => A = a; }", "KFR002", "'R.a'", "a reference")]
    [InlineData("public class B { public int A { get; set; } } [FrameRow] public class R : B { public new string A { get; set; } }", "KFR002", "'R.A'", "Rename one")]
    [InlineData("[FrameRow] public record R([property: Kaminari.Sazanami.Geo.Geometry, Kaminari.Sazanami.Geo.Geography] Kaminari.Sazanami.Geo.Wkb A);", "KFR002", "'R.A'", "Remove one")]
    public void WhatCannotBeGenerated_IsAnErrorNamingItAndTheFix(string code, string id, string subject, string advice)
    {
        (ImmutableArray<Diagnostic> diagnostics, ImmutableArray<SyntaxTree> files) = Run(code);
        Diagnostic diagnostic = Assert.Single(diagnostics);
        Assert.Equal((id, DiagnosticSeverity.Error), (diagnostic.Id, diagnostic.Severity));
        string message = diagnostic.GetMessage(CultureInfo.InvariantCulture);
        Assert.Contains(subject, message);
        Assert.Contains(advice, message);
        Assert.Equal("Rows.cs", diagnostic.Location.GetLineSpan().Path);
        Assert.Empty(files);
    }

    /// <summary>Each file has its own Register; types of one name in two namespaces do not meet.</summary>
    [Fact]
    public void TypesOfOneName_AndKeywords_Compile()
    {
        (ImmutableArray<Diagnostic> diagnostics, ImmutableArray<SyntaxTree> files) = Run("""
            namespace N1 { [FrameRow] public record @class(int @int, N2.@class @event); }
            namespace N2 { [FrameRow] public record @class(string @string); }
            """);
        Assert.Empty(diagnostics);
        Assert.Equal(2, files.Length);
    }

    /// <summary>The compiler names an unknown type itself: no second error, and no file that would add more.</summary>
    [Fact]
    public void UnknownTypes_AreLeftToTheCompiler()
    {
        (ImmutableArray<Diagnostic> diagnostics, ImmutableArray<SyntaxTree> files) = Run("[FrameRow] public record R(Missing A);", compiles: false);
        Assert.Empty(diagnostics);
        Assert.Empty(files);
    }

    [Fact]
    public void AnEditElsewhere_GeneratesNothingAgain()
    {
        CSharpCompilation compilation = Compile("[FrameRow] public record R(int A);");
        GeneratorDriver driver = CSharpGeneratorDriver.Create([new FrameRowGenerator().AsSourceGenerator()],
            driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true));
        driver = driver.RunGenerators(compilation);
        driver = driver.RunGenerators(compilation.AddSyntaxTrees(CSharpSyntaxTree.ParseText("public class Other;")));
        IncrementalGeneratorRunStep[] outputs = [.. driver.GetRunResult().Results[0].TrackedOutputSteps.SelectMany(static s => s.Value)];
        Assert.NotEmpty(outputs);
        Assert.All(outputs.SelectMany(static s => s.Outputs), static o => Assert.Equal(IncrementalStepRunReason.Cached, o.Reason));
    }

    private static CSharpCompilation Compile(string code)
    {
        string usings = "using System; using System.Collections.Generic; using System.Linq; using Kaminari.Sazanami;\n";
        string[] assemblies = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator);
        return CSharpCompilation.Create("Rows",
            [CSharpSyntaxTree.ParseText(usings + code, new CSharpParseOptions(LanguageVersion.CSharp12), "Rows.cs")],
            assemblies.Select(static a => MetadataReference.CreateFromFile(a)),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
    }

    /// <summary>What the generator reports and writes for <paramref name="code"/>; its files compile as C# 12, the language of .NET 8.</summary>
    private static (ImmutableArray<Diagnostic> Diagnostics, ImmutableArray<SyntaxTree> Files) Run(string code, bool compiles = true)
    {
        CSharpCompilation compilation = Compile(code);
        GeneratorDriver driver = CSharpGeneratorDriver.Create([new FrameRowGenerator().AsSourceGenerator()], parseOptions: new CSharpParseOptions(LanguageVersion.CSharp12))
            .RunGeneratorsAndUpdateCompilation(compilation, out Compilation updated, out _);
        if (compiles) Assert.Empty(updated.GetDiagnostics().Where(static d => d.Severity == DiagnosticSeverity.Error));
        GeneratorDriverRunResult result = driver.GetRunResult();
        return (result.Diagnostics, result.GeneratedTrees);
    }
}
