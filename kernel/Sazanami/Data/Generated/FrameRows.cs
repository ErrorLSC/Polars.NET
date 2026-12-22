using System.Collections.Concurrent;
using System.ComponentModel;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Data.Building;

namespace Kaminari.Sazanami.Data.Generated;

/// <summary>
/// What the code generated for a type marked <see cref="FrameRowAttribute"/> calls: the types it registers, and how each
/// type of value is written. Not for use in code of your own.
/// </summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public static class FrameRows
{
    private static readonly ConcurrentDictionary<Type, Registration> Registrations = new();

    /// <summary>Registers the generated code of <typeparamref name="T"/>; <paramref name="model"/> runs when the type is first used.</summary>
    public static void Register<T>(Func<RowModel<T>> model) => Registrations[typeof(T)] = new Registration<T>(model);

    /// <summary>A value with a layout of its own: a number, a text, a date, a <see cref="Guid"/>, ...</summary>
    /// <exception cref="ArgumentException"><typeparamref name="T"/> has none.</exception>
    public static RowValue<T> Scalar<T>() =>
        RowLayout.IsScalar(typeof(T)) ? new(RowLayout.Resolve(typeof(T))) : throw new ArgumentException($"{typeof(T)} is not a scalar.");

    /// <summary>An enum over <typeparamref name="TUnderlying"/>.</summary>
    public static RowValue<T> Enum<T, TUnderlying>() where T : struct, Enum where TUnderlying : unmanaged => new(RowLayout.EnumNode<T, TUnderlying>());

    /// <summary>A value or null.</summary>
    public static RowValue<T?> Nullable<T>(RowValue<T> value) where T : struct => new(RowLayout.NullableNode<T>(value.Node));

    /// <summary>A collection of items.</summary>
    public static RowValue<TList> List<TList, TItem>(RowValue<TItem> item) => new(RowLayout.ListNode<TList, TItem>(item.Node));

    /// <summary>A dictionary.</summary>
    public static RowValue<TMap> Map<TMap, TKey, TValue>(RowValue<TKey> key, RowValue<TValue> value) where TKey : notnull =>
        new(RowLayout.MapNode<TMap, TKey, TValue>(key.Node, value.Node));

    /// <summary>A record, class or struct within a row.</summary>
    public static RowValue<T> Row<T>(RowModel<T> row) => new(RowLayout.StructNode(row.LayOut(), row.Write));

    /// <summary>A value of no layout, written as its <see cref="object.ToString"/>.</summary>
    public static RowValue<T> Text<T>() => new(RowLayout.TextNode<T>());

    /// <summary>The generated code of <paramref name="type"/>, or null when it has none.</summary>
    internal static Registration? Find(Type type)
    {
        if (Registrations.TryGetValue(type, out Registration? found)) return found;
        if (!type.IsDefined(typeof(FrameRowAttribute), inherit: false)) return null;
        // Marked, and no code of its assembly has run yet (a type's own metadata runs none): its initializer registers it.
        RuntimeHelpers.RunModuleConstructor(type.Module.ModuleHandle);
        return Registrations.GetValueOrDefault(type);
    }
}

/// <summary>The generated code of one type, made when first asked for.</summary>
internal abstract class Registration
{
    /// <summary>The type's layout as a value: a struct.</summary>
    public abstract RowNode Node { get; }
}

/// <inheritdoc/>
internal sealed class Registration<T>(Func<RowModel<T>> model) : Registration
{
    private readonly Lazy<RowModel<T>> _model = new(model);

    public RowModel<T> Model => _model.Value;

    public override RowNode Node => RowLayout.StructNode(Model.LayOut(), Model.Write);
}
