using Microsoft.CodeAnalysis;

namespace Kaminari.Sazanami.Generators;

/// <summary>What the compiler knows of a type, asked as the runtime asks reflection (RowLayout, ClrTypeHelper): the two must agree.</summary>
internal static class RowTypes
{
    /// <summary>The scalars of RowLayout that have no <see cref="SpecialType"/>.</summary>
    private static readonly HashSet<string> NamedScalars =
    [
        "System.Half", "System.DateTimeOffset", "System.TimeSpan", "System.TimeOnly", "System.DateOnly", "System.Guid", "System.Int128", "System.UInt128",
        "System.Numerics.BigInteger", "Kaminari.Sazanami.Variants.Variant", "Kaminari.Sazanami.Geo.Wkb",
    ];

    public static bool IsScalar(ITypeSymbol type) => type switch
    {
        { SpecialType: >= SpecialType.System_Boolean and <= SpecialType.System_String or SpecialType.System_DateTime } => true,
        IArrayTypeSymbol { Rank: 1, ElementType.SpecialType: SpecialType.System_Byte } => true,
        INamedTypeSymbol { Arity: 0 } => NamedScalars.Contains(FullName(type)),
        _ => false,
    };

    /// <summary>The namespace and metadata name of a type that is not nested (<c>System.Tuple`2</c>).</summary>
    public static string FullName(ITypeSymbol type) =>
        type is { ContainingType: null, ContainingNamespace: { IsGlobalNamespace: false } space } ? $"{space.ToDisplayString()}.{type.MetadataName}" : type.MetadataName;

    public static bool IsFSharp(ITypeSymbol type) =>
        type.ContainingNamespace?.ToDisplayString().StartsWith("Microsoft.FSharp.", StringComparison.Ordinal) == true
        || type.GetAttributes().Any(static a => a.AttributeClass is { Name: "CompilationMappingAttribute" } attribute && attribute.ContainingNamespace.ToDisplayString() == "Microsoft.FSharp.Core");

    public static bool IsTuple(ITypeSymbol type) =>
        type.IsTupleType || FullName(type) is var name && (name.StartsWith("System.Tuple`", StringComparison.Ordinal) || name.StartsWith("System.ValueTuple", StringComparison.Ordinal));

    /// <summary>The interfaces a type implements that are <paramref name="definition"/>, the type itself among them.</summary>
    public static INamedTypeSymbol[] Implemented(ITypeSymbol type, string definition) =>
        [.. type.AllInterfaces.Concat(type is INamedTypeSymbol { TypeKind: TypeKind.Interface } self ? [self] : []).Where(i => FullName(i) == definition)];

    public static bool IsDictionary(ITypeSymbol type) =>
        Implemented(type, "System.Collections.Generic.IDictionary`2").Length > 0 || Implemented(type, "System.Collections.Generic.IReadOnlyDictionary`2").Length > 0;

    /// <summary>A type and its bases, up to those of every type.</summary>
    public static IEnumerable<INamedTypeSymbol> Hierarchy(ITypeSymbol type)
    {
        for (INamedTypeSymbol? at = type as INamedTypeSymbol; at is { SpecialType: not (SpecialType.System_Object or SpecialType.System_ValueType) }; at = at.BaseType)
            yield return at;
    }

    /// <summary>Whether a type is generic, or nested in one that is.</summary>
    public static bool IsGeneric(INamedTypeSymbol type) => type.IsGenericType || type.ContainingType is { } outer && IsGeneric(outer);
}
