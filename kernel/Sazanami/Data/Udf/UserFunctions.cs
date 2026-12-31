using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Data.Building;

namespace Kaminari.Sazanami.Data.Udf;

/// <summary>The methods of .NET code an engine calls: those generated code has registered, and any other through a delegate.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public static class UserFunctions
{
    /// <summary>The most parameters of a method that is called through a delegate.</summary>
    private const int MostOfDelegates = 8;

    private static readonly ConcurrentDictionary<(Type Declaring, string Name), (Type[] Signature, UserFunction Function)[]> Registered = [];
    private static readonly ConditionalWeakTable<MethodInfo, UserFunction> Delegated = [];

    /// <summary>Registers the generated code of a method. Not for use in code of your own.</summary>
    /// <param name="declaring">The type that declares it.</param>
    /// <param name="name">Its name.</param>
    /// <param name="signature">The types of its parameters; of a generic one its type arguments first.</param>
    /// <param name="function">How it is called.</param>
    public static void Register(Type declaring, string name, Type[] signature, UserFunction function) =>
        Registered.AddOrUpdate((declaring, name), [(signature, function)], (_, others) => [.. others, (signature, function)]);

    /// <summary>Whether a method is called on its first parameter: it is not static.</summary>
    internal static bool IsOnFirst(MethodInfo method) => !method.IsStatic;

    /// <summary>The method that calls what <paramref name="function"/> does: its own, where that is static and has generated code, else the <c>Invoke</c> of its type, which is called on it.</summary>
    [UnconditionalSuppressMessage("Trimming", "IL2075", Justification = "The Invoke of a type of delegates is never trimmed.")]
    internal static MethodInfo Called(Delegate function) =>
        function.Target is null && function.GetInvocationList().Length == 1 && function.Method is { IsStatic: true } method && Generated(method, method.GetParameters()) is not null ? method : function.GetType().GetMethod("Invoke")!;

    /// <summary>How <paramref name="method"/> is called, or null and why it is not.</summary>
    /// <param name="method">The method. What one that is not static is called on is its first parameter.</param>
    /// <param name="isGiven">Of each parameter whether it is one value for every row, which may be of any type.</param>
    /// <param name="refusal">Why it is not called.</param>
    /// <param name="written">Of the <c>Invoke</c> of a delegate the method behind it, whose parameters have the names the caller knows.</param>
    internal static UserFunction? Find(MethodInfo method, ReadOnlySpan<bool> isGiven, out string refusal, MethodInfo? written = null)
    {
        refusal = "";
        method = method.GetBaseDefinition();
        ParameterInfo[] own = method.GetParameters();
        // (A static method behind a delegate may have one more, which the delegate holds.)
        IEnumerable<ParameterInfo> named = written?.GetParameters() is { } its && its.Length >= own.Length ? its.TakeLast(own.Length) : own;
        (Type Type, string Name)[] parameters = [.. method.IsStatic ? [] : ((Type, string)[])[(method.DeclaringType!, "this")], .. own.Zip(named, static (p, n) => (p.ParameterType, n.Name ?? p.Name ?? ""))];
        if (parameters.Length == 0) refusal = "it has no parameters";
        for (int p = 0; p < parameters.Length && refusal.Length == 0; p++)
        {
            var (type, name) = parameters[p];
            if (type.IsByRef) refusal = $"its parameter '{name}' is passed by reference";
            else if (type.IsByRefLike || type.IsPointer) refusal = $"its parameter '{name}' is a {Shown(type)}, which lies on the stack";
            else if (isGiven[p] || IsValue(type) || ItemOf(type) is not null && (p > 0 || method.IsStatic)) continue;
            else if (p == 0 && !method.IsStatic) refusal = $"it is called on a {Shown(type)} of each row, which the engine does not make: write a static method, and pass it the columns it reads";
            else refusal = $"its parameter '{name}' is a {Shown(type)}, no single value ({Values}), nor several of them or of objects of them (an array, a List or an interface of those), and not the same for every row";
        }
        if (refusal.Length == 0 && !IsValue(method.ReturnType) && !IsRecord(method.ReturnType) && ItemOf(method.ReturnType) is null) refusal = $"it gives a {Shown(method.ReturnType)}, no single value ({Values}), no object of those, nor several of them";
        if (refusal.Length > 0) return null;
        if (Generated(method, own) is { } generated) return generated;
        const string None = "no code was generated for it: that is made of what a C# query calls or AddFunction is given, where the project's code can name it (make a method, and the types it is of, internal or public)";
        // (A delegate is called itself: it is no parameter then.)
        bool isInvoke = method.DeclaringType!.IsSubclassOf(typeof(Delegate));
        int given = isInvoke ? own.Length : parameters.Length;
        if (!RuntimeFeature.IsDynamicCodeSupported) refusal = $"this app runs without dynamic code (Native AOT), and {None}";
        else if (given > MostOfDelegates) refusal = $"it has {given} parameters, and {None}; any other has at most {MostOfDelegates}";
        else return Delegated.GetValue(method, isInvoke ? OfInvoke : OfDelegate);
        return null;
    }

    private const string Values = "a number, bool, string, char, DateTime, DateTimeOffset, DateOnly, TimeOnly, TimeSpan, Guid or an enum, or one of them or null";

    private static bool IsValue(Type type) => UserValue.StoredAs(Nullable.GetUnderlyingType(type) ?? type) is not null;

    /// <summary>Whether a type is an object of single values: a record, a class or a struct with members of those alone.</summary>
    [UnconditionalSuppressMessage("Trimming", "IL2070", Justification = "Without dynamic code the types that are called with have generated code, which keeps their members.")]
    [UnconditionalSuppressMessage("Trimming", "IL2067", Justification = "As above.")]
    internal static bool IsRecord(Type type) => Records.GetValue(type, static type => Type.GetTypeCode(type) != TypeCode.Object || type.IsPrimitive || IsValue(type) || Nullable.GetUnderlyingType(type) is not null || type.IsAssignableTo(typeof(System.Collections.IEnumerable)) || type.IsAssignableTo(typeof(Delegate))
        ? NotOne : RowLayout.Members(type) is { Length: > 0 } members && members.All(static m => IsValue(m is PropertyInfo p ? p.PropertyType : ((FieldInfo)m).FieldType)) ? One : NotOne) == One;

    private static readonly ConditionalWeakTable<Type, object> Records = [];
    private static readonly object One = new(), NotOne = new();

    /// <summary>The type of the values that a parameter of several takes: of an array, a List, or an interface an array has. Null for another type.</summary>
    internal static Type? ItemOf(Type type) =>
        (type.IsSZArray ? type.GetElementType() : type.IsGenericType && s_severals.Contains(type.GetGenericTypeDefinition()) ? type.GetGenericArguments()[0] : null) is { } item && (IsValue(item) || IsRecord(item)) ? item : null;

    private static readonly FrozenSet<Type> s_severals = FrozenSet.ToFrozenSet([typeof(List<>), typeof(IEnumerable<>), typeof(IReadOnlyList<>), typeof(IReadOnlyCollection<>), typeof(IList<>), typeof(ICollection<>)]);

    private static string Shown(Type type) => Marshalling.ClrTypeHelper.NameOf(type);

    private static UserFunction? Generated(MethodInfo method, ParameterInfo[] parameters)
    {
        if (method.DeclaringType is not { } declaring || !Registered.TryGetValue((declaring, method.Name), out var known)) return null;
        Type[] signature = [.. method.GetGenericArguments(), .. parameters.Select(static p => p.ParameterType)];
        return known.FirstOrDefault(k => k.Signature.AsSpan().SequenceEqual(signature)).Function;
    }

    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Called where there is dynamic code alone.")]
    private static UserFunction OfDelegate(MethodInfo method)
    {
        Type[] types = [.. method.IsStatic ? [] : (Type[])[method.DeclaringType!], .. method.GetParameters().Select(static p => p.ParameterType), method.ReturnType];
        return Made(types, [.. types[..^1].Select(static t => Value(t))], CreateDelegate(Expression.GetFuncType(types)));

        // (A delegate takes a struct by reference: one made of a lambda takes its value.)
        Delegate CreateDelegate(Type type)
        {
            if (method.IsStatic || !method.DeclaringType!.IsValueType) return method.CreateDelegate(type);
            ParameterExpression[] given = [.. types[..^1].Select(static t => Expression.Parameter(t))];
            return Expression.Lambda(type, Expression.Call(given[0], method, given[1..]), given).Compile();
        }
    }

    /// <summary>The calls of delegates of a type, whose <paramref name="invoke"/> this is: of the one given for its first parameter, itself.</summary>
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Called where there is dynamic code alone.")]
    private static UserFunction OfInvoke(MethodInfo invoke)
    {
        Type[] types = [.. invoke.GetParameters().Select(static p => p.ParameterType), invoke.ReturnType];
        Type of = invoke.DeclaringType!, func = Expression.GetFuncType(types);
        UserValue[] values = [.. types[..^1].Select(static t => Value(t))];
        return new InvokeFunction([Value(of), .. values], Value(types[^1], isGiven: false), given => Made(types, values, given is null || of == func ? given : invoke.CreateDelegate(func, given)));
    }

    /// <summary>The calls of <paramref name="target"/>, a <c>Func</c> of <paramref name="types"/>.</summary>
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Called where there is dynamic code alone.")]
    [UnconditionalSuppressMessage("Trimming", "IL2055", Justification = "The types these are made over have no members that are asked for by reflection.")]
    private static UserFunction Made(Type[] types, UserValue[] parameters, Delegate? target)
    {
        Type call = (types.Length - 1) switch
        {
            1 => typeof(DelegateCall<,>),
            2 => typeof(DelegateCall<,,>),
            3 => typeof(DelegateCall<,,,>),
            4 => typeof(DelegateCall<,,,,>),
            5 => typeof(DelegateCall<,,,,,>),
            6 => typeof(DelegateCall<,,,,,,>),
            7 => typeof(DelegateCall<,,,,,,,>),
            _ => typeof(DelegateCall<,,,,,,,,>),
        };
        return (UserFunction)Activator.CreateInstance(typeof(UserFunction<,>).MakeGenericType(call.MakeGenericType(types), types[^1]), [parameters, Value(types[^1], isGiven: false), target])!;
    }

    [UnconditionalSuppressMessage("Trimming", "IL2070", Justification = "Called where there is dynamic code alone.")]
    [UnconditionalSuppressMessage("Trimming", "IL2055", Justification = "As above.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Called where there is dynamic code alone.")]
    private static UserValue Value(Type type, bool isGiven = true) => (UserValue)Activator.CreateInstance(
        (Nullable.GetUnderlyingType(type) is { } core && IsValue(core) ? typeof(OptionalValue<>).MakeGenericType(core)
        : ItemOf(type) is { } item ? typeof(ItemsValue<,>).MakeGenericType(type, item)
        : !isGiven && IsRecord(type) ? typeof(RecordValue<>).MakeGenericType(type)
        : IsValue(type) ? typeof(ScalarValue<>).MakeGenericType(type) : typeof(GivenValue<>).MakeGenericType(type)), ItemOf(type) is { } of ? [Value(of, isGiven: false)] : [])!;
}
