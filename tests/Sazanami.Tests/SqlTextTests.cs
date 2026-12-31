using System.Collections.Immutable;
using System.Globalization;
using Kaminari.Sazanami.Generators;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Sazanami.Tests;

/// <summary>KSQ001: an interpolated text whose values reach a query as text.</summary>
public sealed class SqlTextTests
{
    private const string Api = """
        using System;
        using System.Runtime.CompilerServices;
        using Kaminari.Sql;
        namespace Kaminari.Sql
        {
            [InterpolatedStringHandler]
            public struct Handler
            {
                public Handler(int literal, int holes) { }
                public void AppendLiteral(string s) { }
                public void AppendFormatted<T>(T value) { }
            }
            public class SqlCatalog
            {
                public void Query(string sql, params (string, object?)[] parameters) { }
                public void Query(Handler sql, params (string, object?)[] parameters) { }
                public void Add(string name, string other) { }
            }
            public static class SqlExtensions
            {
                public static void Sql(this Version frame, string sql, params (string, object?)[] parameters) { }
                public static void Sql(this Version frame, Handler sql, params (string, object?)[] parameters) { }
            }
        }
        class C
        {
            const string T = "t";
            void M(SqlCatalog c, Version f, int x, string s, bool b)
            {
                STATEMENT;
            }
        }
        """;

    private static readonly ImmutableArray<MetadataReference> References =
        [.. ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator).Select(static a => MetadataReference.CreateFromFile(a))];

    private static async Task<ImmutableArray<Diagnostic>> Errors(string statement)
    {
        CSharpCompilation compilation = CSharpCompilation.Create("Sql", [CSharpSyntaxTree.ParseText(Api.Replace("STATEMENT", statement))], References, new(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));
        Assert.Empty(compilation.GetDiagnostics().Where(static d => d.Severity == DiagnosticSeverity.Error));
        return await compilation.WithAnalyzers([new SqlTextAnalyzer()]).GetAnalyzerDiagnosticsAsync();
    }

    [Theory]
    [InlineData("""c.Query($"a {x} " + "b")""")]
    [InlineData("""c.Query("a" + ($"b {x}" + "c"))""")]
    [InlineData("""c.Query($"a {T} {x}" + s, ("p", 1))""")]
    [InlineData("""c.Query(b ? $"a {x}" : "b")""")]
    [InlineData("""c.Query(b switch { true => "a", _ => $"{x}" })""")]
    [InlineData("""c.Query((string)$"a {x}")""")]
    [InlineData("""f.Sql($"a {x} " + "b")""")]
    public async Task ValuesInAText_AreAnError(string statement)
    {
        Diagnostic told = Assert.Single(await Errors(statement));
        Assert.Equal(("KSQ001", DiagnosticSeverity.Error), (told.Id, told.Severity));
        Assert.StartsWith("The value {x} is written into the SQL as text", told.GetMessage(CultureInfo.InvariantCulture));
    }

    [Theory]
    [InlineData("""c.Query($"a {x}")""")]
    [InlineData("""c.Query($"a {x}" + $"b {x}", ("p", 1))""")]
    [InlineData("""c.Query($"a {T}" + "b")""")]
    [InlineData("""c.Query("a" + s)""")]
    [InlineData("""f.Sql($"a {x}")""")]
    [InlineData("""c.Add($"a {x}", "b")""")]
    public async Task ParametersAndTexts_AreNot(string statement) => Assert.Empty(await Errors(statement));
}
