using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Kaminari.Sazanami.Generators;

/// <summary>
/// Refuses SQL whose values are written into it where they look like parameters: <c>catalog.Query($"... {x}" + "...")</c>, <c>frame.Sql(..)</c>, which C# takes for a plain
/// text as one part of it is one. A text put together in a variable first is not followed.
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class SqlTextAnalyzer : DiagnosticAnalyzer
{
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } = ImmutableArray.Create(Diagnostics.TextOfValues);

    public override void Initialize(AnalysisContext context)
    {
        context.EnableConcurrentExecution();
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.RegisterCompilationStartAction(static start =>
        {
            if (start.Compilation.GetTypeByMetadataName("Kaminari.Sql.SqlCatalog") is not { } catalog) return;
            INamedTypeSymbol? frames = start.Compilation.GetTypeByMetadataName("Kaminari.Sql.SqlExtensions");
            start.RegisterOperationAction(operation => Analyze(operation, catalog, frames), OperationKind.Invocation);
        });
    }

    private static void Analyze(OperationAnalysisContext context, INamedTypeSymbol catalog, INamedTypeSymbol? frames)
    {
        IInvocationOperation call = (IInvocationOperation)context.Operation;
        INamedTypeSymbol? takesSql = call.TargetMethod.Name switch { "Query" => catalog, "Sql" => frames, _ => null };
        if (takesSql is null || !SymbolEqualityComparer.Default.Equals(call.TargetMethod.ContainingType, takesSql)) return;
        foreach (IArgumentOperation argument in call.Arguments)
        {
            if (argument.Parameter is not { Type.SpecialType: SpecialType.System_String }) continue;
            if (ValueWritten(argument.Value) is { } hole) context.ReportDiagnostic(Diagnostic.Create(Diagnostics.TextOfValues, hole.Syntax.GetLocation(), hole.Expression.Syntax.ToString()));
        }
    }

    /// <summary>The first hole of a text that holds what is known at run time only.</summary>
    private static IInterpolationOperation? ValueWritten(IOperation? text) => text switch
    {
        IInterpolatedStringOperation written => written.Parts.OfType<IInterpolationOperation>().FirstOrDefault(static p => !p.Expression.ConstantValue.HasValue),
        IBinaryOperation { OperatorKind: BinaryOperatorKind.Add } sum => ValueWritten(sum.LeftOperand) ?? ValueWritten(sum.RightOperand),
        IConversionOperation conversion => ValueWritten(conversion.Operand),
        IParenthesizedOperation inner => ValueWritten(inner.Operand),
        IConditionalOperation either => ValueWritten(either.WhenTrue) ?? ValueWritten(either.WhenFalse),
        ICoalesceOperation either => ValueWritten(either.Value) ?? ValueWritten(either.WhenNull),
        ISwitchExpressionOperation several => several.Arms.Select(static a => ValueWritten(a.Value)).FirstOrDefault(static h => h is not null),
        _ => null,
    };
}
