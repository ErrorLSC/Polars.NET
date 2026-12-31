using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Kaminari.Sazanami.Generators;

/// <summary>
/// The methods that queries call on their rows, and the functions given to a catalog of SQL: for each a struct whose call the engine's loop has in it, instead of a delegate for each row. The methods a query is said to run
/// are those of the caller's own code and libraries, and .NET's own (some of which the engine has operators for, and does not call), with parameters and a result of one value each, of several, or of objects of such values, or the same for every row (what a method is called on is one; so is a delegate, whose <c>Invoke</c> is such a method); what this leaves out is called through a delegate, or refused without dynamic code.
/// </summary>
internal static class UserCalls
{
    private const string Api = "global::Kaminari.Sazanami.Data.Udf";

    private static readonly SymbolDisplayFormat Full = SymbolDisplayFormat.FullyQualifiedFormat;

    /// <summary>What registers the method <paramref name="call"/> is of; null where that is no such method, or the call stands in no expression tree.</summary>
    public static GeneratedType? Of(InvocationExpressionSyntax call, IMethodSymbol called, INamedTypeSymbol query, SemanticModel model, CancellationToken stop)
    {
        // (An extension method as the static one it is.)
        IMethodSymbol method = called.ReducedFrom is { } extension ? extension.IsGenericMethod ? extension.Construct([.. called.TypeArguments]) : extension : called;
        while (method.OverriddenMethod is { } overridden) method = overridden;
        if (!IsWritten(method, query, model)) return null;
        // (What is no single value is given as the same for every row, or not at all.)
        if (call.ArgumentList.Arguments.Select(static a => a.Expression).Append((call.Expression as MemberAccessExpressionSyntax)?.Expression).Any(e => e is not null && !IsValueOrType(e) && ReadsRow(e))) return null;
        return IsInTree(call, model, stop) ? Written(method) : null;

        bool IsValueOrType(ExpressionSyntax e) => model.GetTypeInfo(e, stop) is var info && (info.ConvertedType ?? info.Type) is not { } type || IsValue(type) || ItemOf(type) is not null || model.GetSymbolInfo(e, stop).Symbol is ITypeSymbol or INamespaceSymbol;

        bool ReadsRow(ExpressionSyntax e) => e.DescendantNodesAndSelf().OfType<IdentifierNameSyntax>().Any(name => model.GetSymbolInfo(name, stop).Symbol is IRangeVariableSymbol or IParameterSymbol { ContainingSymbol: IMethodSymbol { MethodKind: MethodKind.AnonymousFunction } });
    }

    /// <summary>What registers the functions given to <paramref name="step"/>, a method of a list's items, that are no lambdas: <c>x.Tags.Count(isOurs)</c>, or a method's name.</summary>
    public static IEnumerable<GeneratedType> OfItems(InvocationExpressionSyntax step, INamedTypeSymbol query, SemanticModel model, CancellationToken stop)
    {
        foreach (ArgumentSyntax argument in step.ArgumentList.Arguments)
        {
            if (argument.Expression is AnonymousFunctionExpressionSyntax || model.GetTypeInfo(argument.Expression, stop).ConvertedType is not INamedTypeSymbol { DelegateInvokeMethod: { } invoke }) continue;
            // (A static method is called by its name, one of an object through the delegate.)
            IMethodSymbol method = model.GetSymbolInfo(argument.Expression, stop).Symbol is IMethodSymbol { IsStatic: true } named ? named : invoke;
            if (IsWritten(method, query, model) && IsInTree(step, model, stop)) yield return Written(method);
        }
    }

    /// <summary>What registers the step given to <c>Window.Scan(seed, step, ...)</c>, a method's name or another delegate; null for a lambda, which is compiled at run time.</summary>
    public static IMethodSymbol? OfScan(InvocationExpressionSyntax scan, INamedTypeSymbol query, SemanticModel model, CancellationToken stop)
    {
        SeparatedSyntaxList<ArgumentSyntax> arguments = scan.ArgumentList.Arguments;
        if ((arguments.FirstOrDefault(static a => a.NameColon?.Name.Identifier.ValueText == "step") ?? arguments.ElementAtOrDefault(1))?.Expression is not { } step || step is AnonymousFunctionExpressionSyntax) return null;
        if (model.GetTypeInfo(step, stop).ConvertedType is not INamedTypeSymbol { DelegateInvokeMethod: { } invoke }) return null;
        // (One the generated code cannot name is called through the delegate, which it may be able to.)
        IMethodSymbol method = model.GetSymbolInfo(step, stop).Symbol is IMethodSymbol { IsStatic: true, MethodKind: MethodKind.Ordinary } named && IsWritten(named, query, model) ? named : invoke;
        return IsScan(method) && IsWritten(method, query, model) && IsInTree(scan, model, stop) ? method : null;
    }

    /// <summary>The method to be called of the function given to a catalog, <c>catalog.AddFunction("band", Planning.Band)</c>: the static method named, else the <c>Invoke</c> of the delegate it is made into.</summary>
    public static IMethodSymbol? OfFunction(InvocationExpressionSyntax add, INamedTypeSymbol query, SemanticModel model, CancellationToken stop)
    {
        SeparatedSyntaxList<ArgumentSyntax> arguments = add.ArgumentList.Arguments;
        if ((arguments.FirstOrDefault(static a => a.NameColon?.Name.Identifier.ValueText == "function") ?? arguments.ElementAtOrDefault(1))?.Expression is not { } given) return null;
        while (given is ParenthesizedExpressionSyntax { Expression: var within }) given = within;
        // (Of a method's name that is made a Delegate the compiler tells the one method there is as a candidate.)
        SymbolInfo info = model.GetSymbolInfo(given, stop);
        IMethodSymbol? called = (info.Symbol ?? (info.CandidateSymbols.Length == 1 ? info.CandidateSymbols[0] : null)) as IMethodSymbol;
        if (called is { IsStatic: true, MethodKind: MethodKind.Ordinary, ReducedFrom: null } && IsWritten(called, query, model)) return called;
        IMethodSymbol? invoke = model.GetTypeInfo(given, stop).Type is INamedTypeSymbol { DelegateInvokeMethod: { } own } ? own
            : called is { ReturnsVoid: false, Parameters.Length: > 0 and <= 16 } && called.Parameters.All(static p => p.RefKind == RefKind.None) && model.Compilation.ObjectType.ContainingAssembly.GetTypeByMetadataName($"System.Func`{called.Parameters.Length + 1}") is { } func
                ? func.Construct([.. called.Parameters.Select(static p => p.Type), called.ReturnType]).DelegateInvokeMethod : null;
        return invoke is not null && IsWritten(invoke, query, model) ? invoke : null;
    }

    /// <summary>Whether generated code calls a method, or the <c>Invoke</c> of a type of delegates.</summary>
    private static bool IsWritten(IMethodSymbol method, INamedTypeSymbol query, SemanticModel model)
    {
        if (method.MethodKind is not (MethodKind.Ordinary or MethodKind.DelegateInvoke) || method.Parameters.Length == 0 && method.IsStatic || method.ContainingType is not { } declaring || !IsCalled(declaring, query)) return false;
        if (method.Parameters.Skip(IsScan(method) ? 1 : 0).Any(static p => p.RefKind != RefKind.None || p.Type.IsRefLikeType || !IsValue(p.Type) && p.Type is not (INamedTypeSymbol or IArrayTypeSymbol)) || declaring.IsRefLikeType || !IsValue(method.ReturnType) && !IsRecord(method.ReturnType) && ItemOf(method.ReturnType) is null) return false;
        return model.Compilation.IsSymbolAccessibleWithin(method, model.Compilation.Assembly) && IsNamed(declaring, model.Compilation) && Signature(method).Append(method.ReturnType).All(t => IsNamed(t, model.Compilation));
    }

    /// <summary>Whether a method goes from row to row with a state: its first parameter, by reference, a single value or a struct of those, as UserFunctions.IsScan and IsState know them.</summary>
    private static bool IsScan(IMethodSymbol method) => method.Parameters is [{ RefKind: RefKind.Ref, Type: var state }, ..] && (IsValue(state) || state.IsValueType && IsRecord(state));

    private static ITypeSymbol[] Signature(IMethodSymbol method) => [.. method.TypeArguments, .. method.Parameters.Select(static p => p.Type)];

    /// <summary>What registers the calls of <paramref name="method"/>.</summary>
    public static GeneratedType Written(IMethodSymbol method)
    {
        INamedTypeSymbol declaring = method.ContainingType;
        string result = Name(method.ReturnType), type = Name(declaring), name = SyntaxFacts.GetKeywordKind(method.Name) == SyntaxKind.None ? method.Name : $"@{method.Name}";
        string arguments = method.TypeArguments.Length == 0 ? "" : $"<{string.Join(", ", method.TypeArguments.Select(Name))}>";
        ITypeSymbol[] given = [.. method.IsStatic ? [] : (ITypeSymbol[])[declaring], .. method.Parameters.Select(static p => p.Type)];
        string[] parameters = [.. given.Select(Name)];
        string on = method.IsStatic ? type : "_0[row]";
        bool scans = IsScan(method);
        int stateAt = scans ? method.IsStatic ? 0 : 1 : -1;
        // (The state by reference, as the method's signature has it.)
        string of = string.Join(", ", Signature(method).Select((t, i) => $"typeof({Name(t)}){(scans && i == method.TypeArguments.Length ? ".MakeByRefType()" : "")}"));
        string values = string.Join(", ", given.Select((t, i) => i == stateAt ? Result(t) : Value(t)));
        string statements = $"""
                    {Api}.UserFunctions.Register(typeof({type}), "{method.Name}", new global::System.Type[] {"{"} {of} {"}"},
                        {Api}.UserFunction.{(scans ? "OfScan" : "Of")}<Call, {result}>(new {Api}.UserValue[] {"{"} {values} {"}"}, {Result(method.ReturnType)}{(scans ? $", {stateAt}" : "")}));

            """;
        string call = scans ? $$"""
                private struct Call : {{Api}}.IUserScan<{{result}}>
                {
            {{string.Concat(parameters.Select(static (p, i) => $"        private {Api}.UserColumn<{p}> _{i};\n"))}}        private {{parameters[stateAt]}} _state;

                    public void Read({{Api}}.UserInputs inputs)
                    {
            {{string.Concat(parameters.Select(static (p, i) => $"            _{i} = inputs.Column<{p}>({i});\n"))}}        }

                    public void Begin(int row) => _state = _{{stateAt}}[row];

                    [global::System.Runtime.CompilerServices.MethodImpl(global::System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
                    public {{result}} Invoke(int row) => {{on}}.{{name}}{{arguments}}({{string.Join(", ", parameters.Select((_, i) => i == stateAt ? "ref _state" : $"_{i}[row]").Skip(method.IsStatic ? 0 : 1))}});
                }

            """ : $$"""
                private readonly struct Call : {{Api}}.IUserCall<Call, {{result}}>
                {
            {{string.Concat(parameters.Select(static (p, i) => $"        private readonly {Api}.UserColumn<{p}> _{i};\n"))}}
                    private Call({{Api}}.UserInputs inputs)
                    {
            {{string.Concat(parameters.Select(static (p, i) => $"            _{i} = inputs.Column<{p}>({i});\n"))}}        }

                    public static Call Open({{Api}}.UserInputs inputs) => new Call(inputs);

                    [global::System.Runtime.CompilerServices.MethodImpl(global::System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
                    public {{result}} Invoke(int row) => {{on}}.{{name}}{{arguments}}({{string.Join(", ", parameters.Select(static (_, i) => $"_{i}[row]").Skip(method.IsStatic ? 0 : 1))}});
                }

            """;
        return new($"call {type}.{method.Name}{arguments}({string.Join(", ", parameters.Skip(method.IsStatic ? 0 : 1))})", statements, call);
    }

    /// <summary>Whether a call is written in a lambda that becomes an expression tree, or in a query expression over a query.</summary>
    private static bool IsInTree(SyntaxNode call, SemanticModel model, CancellationToken stop) => call.Ancestors().Any(node => node switch
    {
        LambdaExpressionSyntax => model.GetTypeInfo(node, stop).ConvertedType is INamedTypeSymbol { TypeArguments.Length: 1 } to && RowTypes.FullName(to) == "System.Linq.Expressions.Expression`1",
        QueryExpressionSyntax => model.GetTypeInfo(node, stop).Type is { } type && RowTypes.Implemented(type, "System.Linq.IQueryable`1").Length > 0,
        _ => false,
    });

    /// <summary>Whether a type is not one of LINQ's, a collection of .NET's, F#'s or ours: the methods of those the query compiler knows by their names, or refuses.</summary>
    private static bool IsCalled(INamedTypeSymbol declaring, INamedTypeSymbol query) => declaring.ContainingAssembly is var assembly
        && !(SymbolEqualityComparer.Default.Equals(assembly, query.ContainingAssembly) && declaring.ContainingNamespace.ToDisplayString() is "Kaminari" or "Kaminari.Linq" or "Kaminari.Linq.Windows" or "Kaminari.Sql")
        && assembly.Name is not ("FSharp.Core" or "Kaminari.Sazanami" or "Kaminari.Samidare")
        && !(IsNets(assembly.Name) && declaring.ContainingNamespace.ToDisplayString() is "System.Linq" or "System.Collections" or "System.Collections.Generic" or "System.Collections.Immutable" or "System.Collections.Frozen");

    private static bool IsNets(string assembly) => assembly is "System" or "mscorlib" or "netstandard" || assembly.StartsWith("System.", StringComparison.Ordinal);

    /// <summary>Whether generated code can write the name of a type.</summary>
    private static bool IsNamed(ITypeSymbol type, Compilation compilation) => type is IArrayTypeSymbol array ? IsNamed(array.ElementType, compilation) : type is INamedTypeSymbol { IsAnonymousType: false, IsFileLocal: false, TypeKind: not TypeKind.Error } named
        && named.TypeArguments.All(t => IsNamed(t, compilation)) && (named.ContainingType is null || IsNamed(named.ContainingType, compilation)) && compilation.IsSymbolAccessibleWithin(named, compilation.Assembly);

    // The types UserValue.StoredAs knows.
    private static bool IsValue(ITypeSymbol type) => Core(type) is { } core && IsOne(core) || IsOne(type);

    private static bool IsOne(ITypeSymbol type) => type.TypeKind == TypeKind.Enum
        || type.SpecialType is SpecialType.System_Boolean or SpecialType.System_Char or SpecialType.System_String or SpecialType.System_Decimal or SpecialType.System_Single or SpecialType.System_Double
            or SpecialType.System_SByte or SpecialType.System_Byte or SpecialType.System_Int16 or SpecialType.System_UInt16 or SpecialType.System_Int32 or SpecialType.System_UInt32
            or SpecialType.System_Int64 or SpecialType.System_UInt64 or SpecialType.System_DateTime
        || RowTypes.FullName(type) is "System.Half" or "System.DateTimeOffset" or "System.DateOnly" or "System.TimeOnly" or "System.TimeSpan" or "System.Guid";

    /// <summary>The type of the values that a parameter of several takes, as UserFunctions.ItemOf knows them.</summary>
    private static ITypeSymbol? ItemOf(ITypeSymbol type) => type switch
    {
        IArrayTypeSymbol { Rank: 1 } array => array.ElementType,
        INamedTypeSymbol { TypeArguments: [var item] } named when RowTypes.FullName(named) is "System.Collections.Generic.List`1" or "System.Collections.Generic.IEnumerable`1" or "System.Collections.Generic.IReadOnlyList`1"
            or "System.Collections.Generic.IReadOnlyCollection`1" or "System.Collections.Generic.IList`1" or "System.Collections.Generic.ICollection`1" => item,
        _ => null,
    } is { } of && (IsValue(of) || IsRecord(of)) ? of : null;

    /// <summary>Whether a type is an object of single values, as UserFunctions.IsRecord knows them.</summary>
    private static bool IsRecord(ITypeSymbol type)
    {
        if (type is not INamedTypeSymbol { TypeKind: TypeKind.Class or TypeKind.Struct, SpecialType: SpecialType.None, IsAbstract: false } || IsValue(type) || RowTypes.Implemented(type, "System.Collections.Generic.IEnumerable`1").Length > 0) return false;
        List<ITypeSymbol> properties = [], fields = [];
        for (ITypeSymbol? of = type; of is { SpecialType: SpecialType.None }; of = of.BaseType)
        {
            properties.AddRange(of.GetMembers().OfType<IPropertySymbol>().Where(static p => p is { IsStatic: false, IsIndexer: false, DeclaredAccessibility: Accessibility.Public, GetMethod.DeclaredAccessibility: Accessibility.Public }).Select(static p => p.Type));
            fields.AddRange(of.GetMembers().OfType<IFieldSymbol>().Where(static f => f is { IsStatic: false, DeclaredAccessibility: Accessibility.Public }).Select(static f => f.Type));
        }
        List<ITypeSymbol> members = properties.Count > 0 ? properties : fields;
        return members.Count > 0 && members.All(IsValue);
    }

    /// <summary>The objects that values of a method called so are read into, or that it gives, which have code of their own as the rows of a query do.</summary>
    public static IEnumerable<ITypeSymbol> Records(IMethodSymbol called) =>
        called.Parameters.Select(static p => p.RefKind == RefKind.Ref ? p.Type : ItemOf(p.Type)).Append(ItemOf(called.ReturnType) ?? called.ReturnType).OfType<ITypeSymbol>().Where(IsRecord);

    private static ITypeSymbol? Core(ITypeSymbol type) => type is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T, TypeArguments: [var core] } ? core : null;

    private static string Value(ITypeSymbol type) => Core(type) is { } core && IsOne(core) ? $"{Api}.UserValue.OrNull<{Name(core)}>()" : IsOne(type) ? $"{Api}.UserValue.Of<{Name(type)}>()"
        : ItemOf(type) is { } item ? $"{Api}.UserValue.Items<{Name(type)}, {Name(item)}>({Result(item)})" : $"{Api}.UserValue.Given<{Name(type)}>()";

    // (An object of its own is a parameter the same for every row; as one of several, or a result, one of values.)
    private static string Result(ITypeSymbol type) => IsRecord(type) ? $"{Api}.UserValue.Row<{Name(type)}>()" : Value(type);

    private static string Name(ITypeSymbol type) => type.ToDisplayString(Full);
}
