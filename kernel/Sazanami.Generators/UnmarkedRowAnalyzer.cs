using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Kaminari.Sazanami.Generators;

/// <summary>
/// Warns, in a project built for Native AOT, of rows of a type not marked <c>[FrameRow]</c>: a type given to a type
/// parameter marked <c>[RowType]</c>, by a call or a new object. A type parameter of the code's own is not followed.
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class UnmarkedRowAnalyzer : DiagnosticAnalyzer
{
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } = ImmutableArray.Create(Diagnostics.Unmarked);

    public override void Initialize(AnalysisContext context)
    {
        context.EnableConcurrentExecution();
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.RegisterCompilationStartAction(static start =>
        {
            // The SDK's own switch: on with PublishAot and IsAotCompatible, and shown to analyzers.
            if (!start.Options.AnalyzerConfigOptionsProvider.GlobalOptions.TryGetValue("build_property.EnableAotAnalyzer", out string? aot) || !bool.TryParse(aot, out bool on) || !on) return;
            if (start.Compilation.GetTypeByMetadataName("Kaminari.Sazanami.Data.Generated.RowTypeAttribute") is not { } rowType
                || start.Compilation.GetTypeByMetadataName(FrameRowGenerator.AttributeName) is not { } frameRow) return;
            start.RegisterOperationAction(operation => Analyze(operation, rowType, frameRow), OperationKind.Invocation, OperationKind.ObjectCreation, OperationKind.MethodReference);
        });
    }

    private static void Analyze(OperationAnalysisContext context, INamedTypeSymbol rowType, INamedTypeSymbol frameRow)
    {
        IMethodSymbol? method = context.Operation switch
        {
            IInvocationOperation call => call.TargetMethod,
            IObjectCreationOperation creation => creation.Constructor,
            IMethodReferenceOperation reference => reference.Method,
            _ => null,
        };
        if (method is null) return;
        HashSet<ITypeSymbol> seen = new(SymbolEqualityComparer.Default);
        Report(method.OriginalDefinition.TypeParameters, method.TypeArguments);
        for (INamedTypeSymbol? type = method.ContainingType; type is not null; type = type.ContainingType) Report(type.OriginalDefinition.TypeParameters, type.TypeArguments);

        void Report(ImmutableArray<ITypeParameterSymbol> parameters, ImmutableArray<ITypeSymbol> arguments)
        {
            for (int i = 0; i < parameters.Length; i++)
            {
                if (!Has(parameters[i], rowType)) continue;
                ITypeSymbol row = arguments[i] is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T, TypeArguments: [var core] } ? core : arguments[i];
                if (!seen.Add(row) || Advice(row, context.Compilation, frameRow, context.CancellationToken) is not var (advice, declaration)) continue;
                context.ReportDiagnostic(Diagnostic.Create(Diagnostics.Unmarked, Name(context.Operation.Syntax).GetLocation(),
                    declaration is null ? [] : [declaration], row.ToDisplayString(SymbolDisplayFormat.CSharpErrorMessageFormat), advice));
            }
        }
    }

    /// <summary>What to do about rows of a type, and the declaration to mark where that is it; null when there is nothing to do.</summary>
    private static (string Advice, Location? Declaration)? Advice(ITypeSymbol row, Compilation compilation, INamedTypeSymbol frameRow, CancellationToken stop)
    {
        // One value a row (a number, a text, a list), or a type parameter whose type is not known here.
        if (row is not INamedTypeSymbol { TypeKind: TypeKind.Class or TypeKind.Struct, SpecialType: SpecialType.None } type || RowTypes.IsScalar(type) || Has(type, frameRow)) return null;
        if (type.IsAnonymousType || RowTypes.IsTuple(type) || RowTypes.IsFSharp(type)) return ("Use a record marked [FrameRow] in its place", null);
        if (RowTypes.Implemented(type, "System.Collections.Generic.IEnumerable`1").Length > 0) return null;
        if (!SymbolEqualityComparer.Default.Equals(type.ContainingAssembly, compilation.Assembly))
            return ($"Mark it in {type.ContainingAssembly.Name}, or use a record of your own, marked [FrameRow]", null);
        if (RowEmitter.WhyNotMarked(type, compilation, stop) is { } reason) return ($"The mark needs a change of the type: {reason}", null);
        return ("Mark it [FrameRow]", type.DeclaringSyntaxReferences[0].GetSyntax(stop) is BaseTypeDeclarationSyntax declaration ? declaration.Identifier.GetLocation() : null);
    }

    private static bool Has(ISymbol symbol, INamedTypeSymbol attribute) =>
        symbol.GetAttributes().Any(a => SymbolEqualityComparer.Default.Equals(a.AttributeClass, attribute));

    /// <summary>The name called, not the whole chain of calls before it.</summary>
    private static SyntaxNode Name(SyntaxNode syntax) => syntax switch
    {
        InvocationExpressionSyntax { Expression: var called } => Name(called),
        MemberAccessExpressionSyntax access => access.Name,
        MemberBindingExpressionSyntax binding => binding.Name,
        ObjectCreationExpressionSyntax creation => creation.Type,
        _ => syntax,
    };
}
