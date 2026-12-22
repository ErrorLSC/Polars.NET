using System.Collections.Immutable;
using System.Text;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Text;

namespace Kaminari.Sazanami.Generators;

/// <summary>
/// Generates, for each type marked <c>[FrameRow]</c>, a file holding its model (the facts of its members and the typed
/// calls reading and writing them) and the module initializer that registers it. The rules (names, nulls, errors, Arrow
/// types) stay in Kaminari.Sazanami, one copy for generated and reflected types.
/// </summary>
[Generator(LanguageNames.CSharp)]
public sealed class FrameRowGenerator : IIncrementalGenerator
{
    internal const string AttributeName = "Kaminari.Sazanami.FrameRowAttribute";

    public void Initialize(IncrementalGeneratorInitializationContext context)
    {
        IncrementalValuesProvider<GeneratedRow> rows = context.SyntaxProvider.ForAttributeWithMetadataName(
            AttributeName,
            static (node, _) => node is TypeDeclarationSyntax,
            static (match, stop) => RowEmitter.Emit((INamedTypeSymbol)match.TargetSymbol, match.SemanticModel.Compilation, stop));

        // Strings and records of values from here on: an edit elsewhere in the project ends at the comparison.
        context.RegisterSourceOutput(rows.SelectMany(static (row, _) => row.Diagnostics), static (output, refusal) => output.ReportDiagnostic(refusal.ToDiagnostic()));
        context.RegisterSourceOutput(rows.Where(static row => row.Source.Length > 0).Select(static (row, _) => (row.Name, row.Source)),
            static (output, row) => output.AddSource($"{row.Name}.FrameRow.g.cs", SourceText.From(row.Source, Encoding.UTF8)));
    }
}

/// <summary>What one marked type gives: its file (empty when it was refused), and why it was refused.</summary>
internal sealed record GeneratedRow(string Name, string Source, ImmutableArray<DiagnosticInfo> Diagnostics);
