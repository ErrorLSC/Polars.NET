using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Text;

namespace Kaminari.Sazanami.Generators;

/// <summary>What the generator refuses, and the analyzer asks for. The refusals are errors, not warnings: a marked type read by reflection after all would fail only later, under AOT.</summary>
internal static class Diagnostics
{
    private const string Category = "Kaminari.FrameRow";

    /// <summary>The marked type itself: {0} the type, {1} why and what to do.</summary>
    public static readonly DiagnosticDescriptor Type = new("KFR001", "The type cannot be a [FrameRow]",
        "'{0}' cannot be a [FrameRow]: {1}", Category, DiagnosticSeverity.Error, isEnabledByDefault: true);

    /// <summary>A member, of the marked type or of a type within it: {0} the member, {1} its type, {2} why and what to do.</summary>
    public static readonly DiagnosticDescriptor Member = new("KFR002", "A member of a [FrameRow] type is not supported",
        "The member '{0}' of type '{1}' is not supported in a [FrameRow]: {2}", Category, DiagnosticSeverity.Error, isEnabledByDefault: true);

    /// <summary>Rows of a type without the mark, in a project built for Native AOT: {0} the type, {1} what to do.</summary>
    public static readonly DiagnosticDescriptor Unmarked = new("KFR003", "Rows of a type not marked [FrameRow] under Native AOT",
        "Rows of '{0}' are read and written by reflection, which can fail under Native AOT. {1}.", Category, DiagnosticSeverity.Warning, isEnabledByDefault: true);

    /// <summary>An interpolated text that reaches a query of SQL as plain text: {0} the first of its holes.</summary>
    public static readonly DiagnosticDescriptor TextOfValues = new("KSQ001", "The values of an interpolated SQL text are written into it",
        "The value {{{0}}} is written into the SQL as text, not given as a parameter: an interpolated text is one only where all of it is ($\"...\" or $\"...\" + $\"...\"). Put a $ before each part, or give the value by name: Query(\"... @name\", (\"name\", value)).",
        "Kaminari.Sql", DiagnosticSeverity.Error, isEnabledByDefault: true);
}

/// <summary>A diagnostic as values alone, which compare equal from one run of the generator to the next.</summary>
internal sealed record DiagnosticInfo(bool OfMember, string Path, TextSpan Span, LinePositionSpan Lines, string Subject, string MemberType, string Reason)
{
    public static DiagnosticInfo OfType(Location at, string type, string reason) => Create(false, at, type, "", reason);

    public static DiagnosticInfo Create(bool ofMember, Location at, string subject, string memberType, string reason) =>
        new(ofMember, at.SourceTree?.FilePath ?? "", at.SourceSpan, at.GetLineSpan().Span, subject, memberType, reason);

    public Diagnostic ToDiagnostic()
    {
        Location at = Location.Create(Path, Span, Lines);
        return OfMember ? Diagnostic.Create(Diagnostics.Member, at, Subject, MemberType, Reason) : Diagnostic.Create(Diagnostics.Type, at, Subject, Reason);
    }
}
