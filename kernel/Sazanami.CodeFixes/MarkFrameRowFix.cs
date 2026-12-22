using System.Collections.Immutable;
using System.Composition;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CodeActions;
using Microsoft.CodeAnalysis.CodeFixes;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Editing;

namespace Kaminari.Sazanami.CodeFixes;

/// <summary>Marks the type a KFR003 names <c>[FrameRow]</c>, where it is declared, with the using it needs.</summary>
[ExportCodeFixProvider(LanguageNames.CSharp, Name = nameof(MarkFrameRowFix)), Shared]
public sealed class MarkFrameRowFix : CodeFixProvider
{
    private const string Unmarked = "KFR003", Title = "Mark the type [FrameRow]";

    public override ImmutableArray<string> FixableDiagnosticIds { get; } = ImmutableArray.Create(Unmarked);

    public override FixAllProvider GetFixAllProvider() => All.Instance;

    public override Task RegisterCodeFixesAsync(CodeFixContext context)
    {
        foreach (Diagnostic diagnostic in context.Diagnostics)
            if (diagnostic.AdditionalLocations.Count > 0)
                context.RegisterCodeFix(CodeAction.Create(Title, stop => Mark(context.Document.Project.Solution, [diagnostic], stop), Title), diagnostic);
        return Task.CompletedTask;
    }

    /// <summary>Each type named by <paramref name="diagnostics"/> marked once, however many calls name it.</summary>
    private static async Task<Solution> Mark(Solution solution, IEnumerable<Diagnostic> diagnostics, CancellationToken stop)
    {
        SolutionEditor solutionEditor = new(solution);
        HashSet<DocumentId> imported = [];
        foreach (Location at in diagnostics.Where(static d => d.AdditionalLocations.Count > 0).Select(static d => d.AdditionalLocations[0]).Distinct())
        {
            if (solution.GetDocument(at.SourceTree) is not { } document) continue;
            DocumentEditor editor = await solutionEditor.GetDocumentEditorAsync(document.Id, stop).ConfigureAwait(false);
            if (editor.OriginalRoot.FindNode(at.SourceSpan).FirstAncestorOrSelf<TypeDeclarationSyntax>() is not { } type
                || editor.SemanticModel.Compilation.GetTypeByMetadataName("Kaminari.Sazanami.FrameRowAttribute") is not { } attribute) continue;
            // The names seen at the type: the attribute, by a using here or a global one; nothing; or another type of that name.
            ImmutableArray<ISymbol> seen = editor.SemanticModel.LookupNamespacesAndTypes(type.SpanStart, name: attribute.Name);
            bool visible = seen.Length == 1 && SymbolEqualityComparer.Default.Equals(seen[0], attribute);
            editor.AddAttribute(type, editor.Generator.Attribute(SyntaxFactory.ParseName(visible || seen.IsEmpty ? "FrameRow" : "global::Kaminari.Sazanami.FrameRow")));
            if (seen.IsEmpty && imported.Add(document.Id)) editor.ReplaceNode(editor.OriginalRoot, static (root, _) => Import((CompilationUnitSyntax)root));
        }
        return solutionEditor.GetChangedSolution();
    }

    /// <summary>Adds the using of the attribute: after those that sort before it, those of System first.</summary>
    private static CompilationUnitSyntax Import(CompilationUnitSyntax file)
    {
        const string Space = "Kaminari.Sazanami";
        UsingDirectiveSyntax added = SyntaxFactory.UsingDirective(SyntaxFactory.ParseName(Space)).NormalizeWhitespace().WithTrailingTrivia(SyntaxFactory.ElasticCarriageReturnLineFeed);
        int at = file.Usings.TakeWhile(static u => u.Name?.ToString() is { } name && u is { Alias: null, StaticKeyword.RawKind: 0 }
            && (name == "System" || name.StartsWith("System.", StringComparison.Ordinal) || string.CompareOrdinal(name, Space) < 0)).Count();
        if (file.Usings.Count == 0) added = added.WithTrailingTrivia(SyntaxFactory.ElasticCarriageReturnLineFeed, SyntaxFactory.ElasticCarriageReturnLineFeed);
        return file.WithUsings(file.Usings.Insert(at, added));
    }

    /// <summary>All at once: the batch fixer of Roslyn would mark a type once per call.</summary>
    private sealed class All : FixAllProvider
    {
        public static readonly All Instance = new();

        public override async Task<CodeAction?> GetFixAsync(FixAllContext context)
        {
            Project[] projects = context.Scope == FixAllScope.Solution ? [.. context.Solution.Projects] : [context.Project];
            List<Diagnostic> diagnostics = [];
            foreach (Project project in projects)
            {
                diagnostics.AddRange(context is { Scope: FixAllScope.Document, Document: { } document }
                    ? await context.GetDocumentDiagnosticsAsync(document).ConfigureAwait(false)
                    : await context.GetAllDiagnosticsAsync(project).ConfigureAwait(false));
            }
            return CodeAction.Create(Title, stop => Mark(context.Solution, diagnostics, stop), Title);
        }
    }
}
