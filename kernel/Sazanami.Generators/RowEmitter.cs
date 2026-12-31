using System.Collections.Immutable;
using System.Text;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Kaminari.Sazanami.Generators;

/// <summary>Writes the file of one marked type, following its members into the types within.</summary>
internal sealed class RowEmitter
{
    private const string Api = "global::Kaminari.Sazanami.Data.Generated";

    private readonly INamedTypeSymbol _root;
    private readonly Compilation _compilation;
    private readonly CancellationToken _stop;
    private readonly List<DiagnosticInfo> _refusals = [];
    private readonly Dictionary<ITypeSymbol, string> _values = new(SymbolEqualityComparer.Default);
    private readonly HashSet<ITypeSymbol> _open = new(SymbolEqualityComparer.Default);
    private readonly StringBuilder _locals = new();
    private readonly StringBuilder _accessors = new();
    private int _accessorCount;
    private bool _incomplete;

    // Of the types queries give, which nobody marked: anonymous ones, tuples and closed generic ones too, and what cannot be is left to reflection without a word.
    private readonly bool _ofQuery;

    private RowEmitter(INamedTypeSymbol root, Compilation compilation, CancellationToken stop, bool ofQuery = false) => (_root, _compilation, _stop, _ofQuery) = (root, compilation, stop, ofQuery);

    /// <summary>A member written or read: a property, a field, or a constructor's parameter.</summary>
    private readonly record struct Member(ISymbol Symbol, ITypeSymbol Type);

    public static GeneratedRow Emit(INamedTypeSymbol type, Compilation compilation, CancellationToken stop)
    {
        RowEmitter emitter = new(type, compilation, stop);
        string source = emitter.File();
        return new(type.ToDisplayString().Replace("@", ""), // a file name: no escaped keywords
            emitter._refusals.Count > 0 || emitter._incomplete ? "" : source, emitter._refusals.ToImmutableArray());
    }

    /// <summary>The statements that register the rows of a type a query gives, and the accessors they need; null where they are read by reflection.</summary>
    public static (string Statements, string Accessors)? OfQueryRows(INamedTypeSymbol type, Compilation compilation, CancellationToken stop)
    {
        RowEmitter emitter = new(type, compilation, stop, ofQuery: true);
        if (!type.IsAnonymousType && !IsPlainTuple(type) && emitter.Refusal(type) is not null) return null;
        emitter._open.Add(type);
        string model = emitter.Model(type, "        ");
        return emitter.IsGivenUp ? null : ($$"""
                    {{Api}}.FrameRows.Register(static () =>
                    {
            {{emitter._locals}}            return {{model}};
                    });

            """, emitter._accessors.ToString());
    }

    /// <summary>The same with how one value of a type is read and written: <paramref name="use"/> says it of the names of those of <paramref name="types"/>.</summary>
    public static (string Statements, string Accessors)? OfQueryValues(ITypeSymbol[] types, Compilation compilation, CancellationToken stop, Func<string[], string> use)
    {
        RowEmitter emitter = new(compilation.GetSpecialType(SpecialType.System_Object), compilation, stop, ofQuery: true);
        string[] values = [.. types.Select(t => emitter.Value(t, new Member(t, t)))];
        return emitter.IsGivenUp ? null : ($"        {{\n{emitter._locals}            {use(values)}\n        }}\n", emitter._accessors.ToString());
    }

    private bool IsGivenUp => _incomplete;

    /// <summary>A tuple whose items are its fields (one of more than seven holds the others in another).</summary>
    private static bool IsPlainTuple(ITypeSymbol type) => type is INamedTypeSymbol { IsTupleType: true, TupleElements.Length: > 1 and < 8 };

    /// <summary>Whether code can write the name of a type: not where an anonymous one is in it.</summary>
    public static bool HasName(ITypeSymbol type) => type switch
    {
        { IsAnonymousType: true } => false,
        IArrayTypeSymbol array => HasName(array.ElementType),
        INamedTypeSymbol named => named.TypeArguments.All(HasName) && (named.ContainingType is null || HasName(named.ContainingType)),
        _ => true,
    };

    /// <summary>Whether a type is what ValueCounts() gives of values whose type has no name: made by a call, as that takes the type from them.</summary>
    public static bool IsUnnamedCount(ITypeSymbol type) => !HasName(type) && RowTypes.FullName(type) == "Kaminari.ValueCount`1";

    private const string Counted = "global::Kaminari.Generated.QueryTypes.Counted";

    /// <summary>An expression of a type, never run: what the compiler takes a type without a name from.</summary>
    private string Sample(ITypeSymbol type, Member member) => type switch
    {
        _ when HasName(type) => $"default({Name(type)})",
        { IsAnonymousType: true } => $"new {{ {string.Join(", ", Columns(type).Select(m => $"{Identifier(m.Symbol.Name)} = {Sample(m.Type, m)}"))} }}",
        INamedTypeSymbol tuple when IsPlainTuple(type) => $"global::System.ValueTuple.Create({string.Join(", ", tuple.TupleElements.Select(e => Sample(e.Type, member)))})",
        INamedTypeSymbol { TypeArguments: [var value] } when IsUnnamedCount(type) => $"{Counted}({Sample(value, member)}, 0L)",
        IArrayTypeSymbol { Rank: 1 } array => $"new[] {{ {Sample(array.ElementType, member)} }}",
        INamedTypeSymbol { TypeArguments: [var item] } when RowTypes.FullName(type) == "System.Collections.Generic.List`1" => $"{Api}.FrameRows.ListOf({Sample(item, member)})",
        INamedTypeSymbol { TypeArguments: [var item] } when RowTypes.FullName(type) == "System.Collections.Generic.IEnumerable`1" => $"{Api}.FrameRows.SequenceOf({Sample(item, member)})",
        _ => Refuse(member.Symbol, type, "a type without a name is in it."),
    };

    private string File()
    {
        if (Refusal(_root) is { } reason)
        {
            RefuseRoot(reason);
            return "";
        }
        _open.Add(_root);
        string model = Model(_root, "        ");
        string name = Name(_root);
        return $$"""
            // <auto-generated/>
            #nullable disable
            #pragma warning disable

            file static class FrameRowCode
            {
                [global::System.Runtime.CompilerServices.ModuleInitializer]
                internal static void Register() => {{Api}}.FrameRows.Register<{{name}}>(Model);

                private static {{Api}}.RowModel<{{name}}> Model()
                {
            {{_locals}}        return {{model}};
                }
            {{_accessors}}}

            """.Replace("\r\n", "\n");
    }

    /// <summary>Why a type could not be marked as it is; null when it can (its members are looked at once it is).</summary>
    public static string? WhyNotMarked(INamedTypeSymbol type, Compilation compilation, CancellationToken stop) => new RowEmitter(type, compilation, stop).Refusal(type)?.TrimEnd('.');

    /// <summary>Why the marked type cannot be one, and what to do; null when it can.</summary>
    private string? Refusal(INamedTypeSymbol type) => type switch
    {
        _ when !_ofQuery && RowTypes.IsGeneric(type) => "it is generic, and its code is generated for one type. Mark a type without type parameters, or remove [FrameRow]: an unmarked type is read and written by reflection.",
        { IsStatic: true } or { IsRefLikeType: true } => "it has no instances that can be kept in a list of rows. Mark a record, class or struct.",
        { IsAbstract: true } => "it is abstract. Mark the types derived from it.",
        _ when !IsReachable(type) => "generated code cannot reach it. Make it (and the types it is nested in) internal or public.",
        _ when RowTypes.Implemented(type, "System.Collections.Generic.IEnumerable`1").Length > 0 => "it is a collection, which is one column, not a row of its members. Remove [FrameRow].",
        _ when Columns(type).Count == 0 => "it has no public property or field, so no column. Give it one, or remove [FrameRow].",
        _ => null,
    };

    /// <summary>The members written, as RowLayout.Members finds them: the readable public properties, the type's own before its bases', else the public fields.</summary>
    private List<Member> Columns(ITypeSymbol type)
    {
        if (IsPlainTuple(type)) return [.. ((INamedTypeSymbol)type).TupleElements.Select(static f => new Member(f.CorrespondingTupleField ?? f, f.Type))];
        List<Member> members = [];
        Dictionary<string, IPropertySymbol> seen = [];
        foreach (IPropertySymbol property in RowTypes.Hierarchy(type).SelectMany(static t => t.GetMembers()).OfType<IPropertySymbol>())
        {
            if (property is not { IsStatic: false, DeclaredAccessibility: Accessibility.Public, Parameters.Length: 0 }) continue;
            if (seen.TryGetValue(property.Name, out IPropertySymbol? derived))
            {
                if (!derived.IsOverride && !SymbolEqualityComparer.Default.Equals(derived.Type, property.Type))
                    Refuse(derived, derived.Type, $"it hides a property of another type, '{property.ToDisplayString()}', and both would be columns of one name. Rename one.");
                continue;
            }
            seen.Add(property.Name, property);
            bool inherited = !SymbolEqualityComparer.Default.Equals(property.ContainingType, type);
            if (property.GetMethod is { } getter && !(inherited && getter.DeclaredAccessibility == Accessibility.Private)) members.Add(new(property, property.Type));
        }
        if (members.Count > 0) return members;
        return
        [
            .. RowTypes.Hierarchy(type).SelectMany(static t => t.GetMembers()).OfType<IFieldSymbol>()
                .Where(static f => f is { IsStatic: false, DeclaredAccessibility: Accessibility.Public }).Select(static f => new Member(f, f.Type)),
        ];
    }

    /// <summary>The constructor rows are read through, as ArrowRowMapper finds it: the one of the most parameters, a record's copy constructor aside; null when none has any.</summary>
    private static IMethodSymbol? PrimaryConstructor(INamedTypeSymbol type) =>
        type.InstanceConstructors
            .Where(c => c.Parameters.Length > 0 && !(c.Parameters.Length == 1 && SymbolEqualityComparer.Default.Equals(c.Parameters[0].Type, type)))
            .OrderByDescending(static c => c.Parameters.Length)
            .FirstOrDefault();

    /// <summary>The members a type without such a constructor is read into: its properties with a setter, whatever its access, then its public fields.</summary>
    private static List<Member> Settable(ITypeSymbol type)
    {
        List<Member> members = [];
        HashSet<string> seen = [];
        foreach (ISymbol member in RowTypes.Hierarchy(type).SelectMany(static t => t.GetMembers()))
        {
            if (member is not IPropertySymbol { IsStatic: false, Parameters.Length: 0 } property || property.ExplicitInterfaceImplementations.Length > 0 || !seen.Add(property.Name)) continue;
            bool inherited = !SymbolEqualityComparer.Default.Equals(property.ContainingType, type);
            if (property.SetMethod is { } setter && !(inherited && setter.DeclaredAccessibility == Accessibility.Private)) members.Add(new(property, property.Type));
        }
        members.AddRange(RowTypes.Hierarchy(type).SelectMany(static t => t.GetMembers()).OfType<IFieldSymbol>()
            .Where(static f => f is { IsStatic: false, IsReadOnly: false, DeclaredAccessibility: Accessibility.Public }).Select(static f => new Member(f, f.Type)));
        return members;
    }

    /// <summary>The expression of the model of a row type; <paramref name="indent"/> is that of the statement it is in.</summary>
    private string Model(INamedTypeSymbol type, string indent)
    {
        List<Member> columns = Columns(type);
        if (type.IsAnonymousType || IsPlainTuple(type) || IsUnnamedCount(type)) return Unnamed(type, columns, indent);
        IMethodSymbol? constructor = PrimaryConstructor(type);
        List<Member> members = constructor is null ? Settable(type) : [.. constructor.Parameters.Select(static p => new Member(p, p.Type))];
        string writes = string.Concat(columns.Select((c, i) => $"{indent}        if (writer.Has({i})) writer.Write<{Name(c.Type)}>({i}, {Read(c)});\n"));
        string external = RowTypes.Hierarchy(type).Any(t => !SymbolEqualityComparer.Default.Equals(t.ContainingAssembly, _compilation.Assembly)) ? $"{indent}    External = true,\n" : "";
        return $$"""
            new {{Api}}.RowModel<{{Name(type)}}>
            {{indent}}{
            {{indent}}    Columns =
            {{indent}}    [
            {{Facts(columns, indent)}}{{indent}}    ],
            {{indent}}    Write = static (row, writer) =>
            {{indent}}    {
            {{writes}}{{indent}}    },
            {{indent}}    Members =
            {{indent}}    [
            {{Facts(members, indent)}}{{indent}}    ],
            {{indent}}    Read = static reader =>
            {{indent}}    {
            {{(constructor is null ? Set(type, members, indent) : Construct(type, constructor, members, indent))}}{{indent}}    },
            {{external}}{{indent}}}
            """;
    }

    /// <summary>The model of an anonymous type, whose lambdas take it from a sample, of a count of such values, or of a tuple: made of all of its members.</summary>
    private string Unnamed(INamedTypeSymbol type, List<Member> members, string indent)
    {
        string facts = Facts(members, indent);
        string writes = string.Concat(members.Select((m, i) => $"{indent}        if (writer.Has({i})) writer.Write({i}, row.{Identifier(m.Symbol.Name)});\n"));
        string[] reads = [.. members.Select((m, i) => HasName(m.Type) ? Get(m, i) : $"reader.Get({i}, {Value(m)})")];
        string row = type.IsAnonymousType ? $"new {{ {string.Join(", ", members.Zip(reads, static (m, read) => $"{Identifier(m.Symbol.Name)} = {read}"))} }}"
            : IsUnnamedCount(type) ? $"{Counted}({string.Join(", ", reads)})"
            : $"{(HasName(type) ? $"new {Constructed(type)}" : "global::System.ValueTuple.Create")}({string.Join(", ", reads)})";
        string sample = type.IsAnonymousType || !HasName(type) ? Sample(type, new Member(type, type)) : $"default({Constructed(type)})";
        return $$"""
            {{Api}}.FrameRows.Model(
            {{indent}}    () => {{sample}},
            {{indent}}    [
            {{facts}}{{indent}}    ],
            {{indent}}    (row, writer) =>
            {{indent}}    {
            {{writes}}{{indent}}    },
            {{indent}}    reader => {{row}})
            """;
    }

    /// <summary>A tuple by the name of its type, without those of its items: <c>ValueTuple&lt;int, string&gt;</c>.</summary>
    private static string Constructed(INamedTypeSymbol tuple) => $"global::System.ValueTuple<{string.Join(", ", tuple.TupleElements.Select(static e => Name(e.Type)))}>";

    private string Facts(List<Member> members, string indent) =>
        string.Concat(members.Select(m => $"{indent}        new({Literal(m.Symbol.Name)}, {Value(m)}){Initializer(m)},\n"));

    /// <summary>The value of the member at <paramref name="i"/>, read from its column.</summary>
    private static string Get(Member member, int i) =>
        member.Type is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T, TypeArguments: [var core] }
            ? $"reader.GetNullable<{Name(core)}>({i})"
            : $"reader.Get<{Name(member.Type)}>({i})";

    /// <summary>The statements of a row made by its constructor.</summary>
    private string Construct(INamedTypeSymbol type, IMethodSymbol constructor, List<Member> parameters, string indent) =>
        $"{indent}        return {New(type, constructor)}({string.Join(", ", parameters.Select(Get))});\n";

    /// <summary>The statements of a row made empty, then set from the members that have a column: the others keep the value the type gives them.</summary>
    private string Set(INamedTypeSymbol type, List<Member> members, string indent)
    {
        IMethodSymbol? constructor = type.InstanceConstructors.FirstOrDefault(static c => c.Parameters.Length == 0 && !c.IsImplicitlyDeclared || c is { Parameters.Length: 0, ContainingType.IsValueType: false });
        // A struct without a constructor of its own: zeroed, which new() would refuse where a member is required.
        string row = constructor is null ? $"default({Name(type)})" : $"{New(type, constructor)}()";
        StringBuilder statements = new($"{indent}        var row = {row};\n");
        for (int i = 0; i < members.Count; i++) statements.Append($"{indent}        if (reader.Has({i})) {Assign(members[i], Get(members[i], i))};\n");
        return statements.Append($"{indent}        return row;\n").ToString();
    }

    /// <summary>What to call to make a <paramref name="type"/>: <c>new</c>, or an accessor where the constructor cannot be named, or leaves required members to an initializer.</summary>
    private string New(INamedTypeSymbol type, IMethodSymbol constructor)
    {
        bool required = RowTypes.Hierarchy(type).SelectMany(static t => t.GetMembers()).Any(static m => m is IPropertySymbol { IsRequired: true } or IFieldSymbol { IsRequired: true })
            && !constructor.GetAttributes().Any(static a => a.AttributeClass?.Name == "SetsRequiredMembersAttribute");
        if (!required && IsUsable(constructor) && IsReachable(constructor)) return $"new {Name(type)}";
        if (RowTypes.IsGeneric(type))
        {
            Refuse(constructor, type, "its constructor is not accessible, or leaves required members unset, and it is a generic type, where generated code has no way around that. Give it a public constructor of all its members.");
            return "";
        }
        string parameters = string.Join(", ", constructor.Parameters.Select(static (p, i) => $"{Name(p.Type)} p{i}"));
        return Accessor("New", "Constructor", null, Name(type), parameters);
    }

    /// <summary>The statement giving a member of <c>row</c> a value: an assignment, or an accessor where there can be none.</summary>
    private string Assign(Member member, string value)
    {
        if (member.Symbol is not IPropertySymbol { SetMethod: { } setter } property || IsUsable(property) && !setter.IsInitOnly && IsReachable(setter))
            return $"row.{Identifier(member.Symbol.Name)} = {value}";
        INamedTypeSymbol owner = property.ContainingType;
        if (RowTypes.IsGeneric(owner)) return Refuse(property, property.Type, $"its setter is init-only or not accessible, and it is a member of a generic type ('{Show(owner)}'), where generated code has no way around that. Make the setter public, or give the type a constructor of its members.");
        string by = owner.IsValueType ? "ref " : "";
        return $"{Accessor("Set", "Method", setter.Name, "void", $"{by}{Name(owner)} row, {Name(property.Type)} value")}({by}row, {value})";
    }

    /// <summary>Declares an accessor of a member that code cannot name.</summary>
    /// <returns>Its name.</returns>
    private string Accessor(string prefix, string kind, string? member, string returns, string parameters)
    {
        string name = $"{prefix}{++_accessorCount}", target = member is null ? "" : $", Name = {Literal(member)}";
        _accessors.Append($"""

                [global::System.Runtime.CompilerServices.UnsafeAccessor(global::System.Runtime.CompilerServices.UnsafeAccessorKind.{kind}{target})]
                private static extern {returns} {name}({parameters});

            """);
        return name;
    }

    /// <summary>The expression of how the values of <paramref name="member"/> are laid out.</summary>
    private string Value(Member member)
    {
        if (member.Symbol is IPropertySymbol { ReturnsByRef: true } or IPropertySymbol { ReturnsByRefReadonly: true } or IFieldSymbol { IsFixedSizeBuffer: true } or IFieldSymbol { RefKind: not RefKind.None } or IParameterSymbol { RefKind: not RefKind.None })
            return Refuse(member.Symbol, member.Type, "it is a reference or a fixed buffer, not a value. Give the value itself.");
        return Value(member.Type, member);
    }

    /// <summary>The same for a <paramref name="type"/> within the member's: a local variable, one per type however many members are of it.</summary>
    private string Value(ITypeSymbol type, Member member)
    {
        if (_values.TryGetValue(type, out string? known)) return known;
        string expression = Describe(type, member);
        if (expression.Length == 0) return "";
        string local = $"value{_values.Count + 1}";
        _locals.Append($"        var {local} = {Api}.FrameRows.{expression};\n");
        return _values[type] = local;
    }

    /// <summary>The call describing a type, decided in the order of RowLayout.Build; empty when it is refused.</summary>
    private string Describe(ITypeSymbol type, Member member)
    {
        _stop.ThrowIfCancellationRequested();
        string name = Name(type);
        if (type.TypeKind == TypeKind.Error)
        {
            _incomplete = true; // the compiler reports it
            return "";
        }
        if (type is { IsRefLikeType: true } or { TypeKind: TypeKind.Pointer or TypeKind.FunctionPointer })
            return Refuse(member.Symbol, member.Type, "a pointer or ref struct cannot be a value of a column. Make it an array.");
        if (!IsReachable(type)) return Refuse(member.Symbol, member.Type, $"generated code cannot reach '{Show(type)}'. Make it (and the types it is nested in) internal or public.");
        if (type is INamedTypeSymbol { EnumUnderlyingType: { } underlying }) return $"Enum<{name}, {Name(underlying)}>()";
        if (RowTypes.IsFSharp(type)) return Refuse(member.Symbol, member.Type, "F# types are read and written by reflection alone. Use the C# type (T? for an option, List<T> for a list), or remove [FrameRow].");
        if (RowTypes.IsTuple(type) && !(_ofQuery && IsPlainTuple(type))) return Refuse(member.Symbol, member.Type, "tuples are read and written by reflection alone. Use a record with named members.");

        if (RowTypes.IsScalar(type)) return $"Scalar<{name}>()";
        if (type is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T, TypeArguments: [var core] })
            return $"Nullable<{Name(core)}>({Value(core, member)})";

        if (type is IArrayTypeSymbol array)
        {
            return array.Rank == 1 && !HasName(type) ? Like(array.ElementType)
                : array.Rank == 1
                ? $"List<{name}, {Name(array.ElementType)}>({Value(array.ElementType, member)})"
                : Refuse(member.Symbol, member.Type, "an array of several dimensions has no column type. Use an array of arrays.");
        }
        if (RowTypes.Implemented(type, "System.Linq.IGrouping`2").Length > 0) return Refuse(member.Symbol, member.Type, "a group is read and written by reflection alone. Use a record of its key and items.");
        switch (RowTypes.Implemented(type, "System.Collections.Generic.IEnumerable`1"))
        {
            case [{ TypeArguments: [var item] }]:
                if (item is INamedTypeSymbol { TypeArguments: [var key, var value] } && RowTypes.FullName(item) == "System.Collections.Generic.KeyValuePair`2" && RowTypes.IsDictionary(type))
                    return $"Map<{name}, {Name(key)}, {Name(value)}>({Value(key, member)}, {Value(value, member)})";
                return HasName(type) ? $"List<{name}, {Name(item)}>({Value(item, member)})" : Like(item);
            case { Length: > 1 }:
                return Refuse(member.Symbol, member.Type, "it is a collection of more than one type of item. Use a collection of one.");
        }

        if (type is { SpecialType: SpecialType.System_Object } or { TypeKind: TypeKind.Interface or TypeKind.Dynamic } or { IsAbstract: true } || Columns(type).Count == 0)
            return $"Text<{name}>()";
        if (type is INamedTypeSymbol { IsAnonymousType: false } named && !IsPlainTuple(type) && !HasName(named)) return Refuse(member.Symbol, member.Type, "a type without a name is in it.");
        if (!_open.Add(type)) return Refuse(member.Symbol, member.Type, $"'{Show(type)}' contains itself, and a column has a fixed depth. Leave the member out, or remove [FrameRow].");
        string model = Model((INamedTypeSymbol)type, "        ");
        _open.Remove(type);
        return HasName(type) ? $"Row<{name}>({model})" : $"Row({model})";

        string Like(ITypeSymbol item) => $"ListLike(() => {Sample(type, member)}, {Value(item, member)})";
    }

    /// <summary>The facts of a member beside its name and type.</summary>
    private string Initializer(Member member)
    {
        List<string> facts = [];
        if (JsonName(member.Symbol) is { } json) facts.Add($"JsonName = {Literal(json)}");
        // A parameter stands for the first property of its name, whatever the case: one of the very name and no other finds no more columns.
        if (member.Symbol is IParameterSymbol { ContainingType: { } type }
            && RowTypes.Hierarchy(type).SelectMany(static t => t.GetMembers()).OfType<IPropertySymbol>().FirstOrDefault(p =>
                p is { IsStatic: false, DeclaredAccessibility: Accessibility.Public } && string.Equals(p.Name, member.Symbol.Name, StringComparison.OrdinalIgnoreCase)) is { } property
            && (JsonName(property) is not null || property.Name != member.Symbol.Name))
        {
            facts.Add($"Property = {Literal(property.Name)}");
            if (JsonName(property) is { } propertyJson) facts.Add($"PropertyJsonName = {Literal(propertyJson)}");
        }
        AttributeData[] geo = [.. Attributes(member.Symbol, "Kaminari.Sazanami.Geo.GeometryAttribute"), .. Attributes(member.Symbol, "Kaminari.Sazanami.Geo.GeographyAttribute")];
        if (geo.Length > 1) return Refuse(member.Symbol, member.Type, "it is marked [Geometry] and [Geography], and a column is one or the other. Remove one.");
        if (geo is [{ AttributeClass: { } marked } mark])
        {
            string arguments = string.Join(", ", mark.ConstructorArguments.Select(static a => a.ToCSharpString()));
            string properties = string.Join(", ", mark.NamedArguments.Select(static a => $"{a.Key} = {a.Value.ToCSharpString()}"));
            facts.Add($"Geo = new {Name(marked)}({arguments}){(properties.Length > 0 ? $" {{ {properties} }}" : "")}");
        }
        return facts.Count == 0 ? "" : $" {{ {string.Join(", ", facts)} }}";
    }

    /// <summary>The name a member's <c>[JsonPropertyName]</c> gives, or null.</summary>
    private static string? JsonName(ISymbol member) =>
        Attributes(member, "System.Text.Json.Serialization.JsonPropertyNameAttribute") is [{ ConstructorArguments: [{ Value: string { Length: > 0 } name }] }] ? name : null;

    /// <summary>A member's attribute of a type, or as reflection has it, that of the property it overrides.</summary>
    private static AttributeData[] Attributes(ISymbol member, string type)
    {
        for (ISymbol? at = member; at is not null; at = (at as IPropertySymbol)?.OverriddenProperty)
            if (at.GetAttributes().FirstOrDefault(a => a.AttributeClass is { } attribute && RowTypes.FullName(attribute) == type) is { } found) return [found];
        return [];
    }

    /// <summary>The expression of the value of a member of <c>row</c>: the member, or an accessor where it cannot be named.</summary>
    private string Read(Member member)
    {
        if (member.Symbol is not IPropertySymbol { GetMethod: { } getter } property || IsUsable(property) && IsReachable(getter)) return $"row.{Identifier(member.Symbol.Name)}";
        INamedTypeSymbol owner = property.ContainingType;
        if (RowTypes.IsGeneric(owner)) return Refuse(property, property.Type, $"its getter is not accessible, and it is a member of a generic type ('{Show(owner)}'), where generated code has no way around that. Make the getter internal or public.");
        string by = owner.IsValueType ? "ref " : "";
        return $"{Accessor("Get", "Method", getter.Name, Name(property.Type), $"{by}{Name(owner)} row")}({by}row)";
    }

    /// <summary>Whether code may name a member: not one whose use is an error by [Obsolete].</summary>
    private static bool IsUsable(ISymbol member) =>
        !member.GetAttributes().Any(static a => a is { AttributeClass.Name: "ObsoleteAttribute", ConstructorArguments: [_, { Value: true }] });

    private bool IsReachable(ISymbol symbol)
    {
        for (ISymbol? at = symbol; at is ITypeSymbol; at = at.ContainingType)
            if (at is INamedTypeSymbol { IsFileLocal: true }) return false;
        return _compilation.IsSymbolAccessibleWithin(symbol, _compilation.Assembly);
    }

    private void RefuseRoot(string reason) => _refusals.Add(DiagnosticInfo.OfType(Here(_root), Show(_root), reason));

    /// <summary>Refuses a member, at its declaration or, for one of another assembly, at the marked type.</summary>
    /// <returns>An empty expression: the file is not used.</returns>
    private string Refuse(ISymbol member, ITypeSymbol type, string reason)
    {
        if (_ofQuery)
        {
            _incomplete = true;
            return "";
        }
        DiagnosticInfo refusal = DiagnosticInfo.Create(true, Here(member), $"{Show(member.ContainingType)}.{member.Name}", Show(type), reason);
        // Once for a positional property and its parameter.
        if (!_refusals.Any(r => (r.Subject, r.Reason) == (refusal.Subject, refusal.Reason))) _refusals.Add(refusal);
        return "";
    }

    private Location Here(ISymbol symbol) => symbol.Locations.FirstOrDefault(static l => l.IsInSource) ?? _root.Locations[0];

    private static string Show(ITypeSymbol type) => type.ToDisplayString(SymbolDisplayFormat.CSharpErrorMessageFormat);

    /// <summary>A type as generated code names it: in full, <c>dynamic</c> as the object it is.</summary>
    private static string Name(ITypeSymbol type) =>
        type.TypeKind == TypeKind.Dynamic ? "object" : type.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);

    private static string Identifier(string name) => SyntaxFacts.GetKeywordKind(name) == SyntaxKind.None ? name : $"@{name}";

    private static string Literal(string text) => SymbolDisplay.FormatLiteral(text, quote: true);
}
