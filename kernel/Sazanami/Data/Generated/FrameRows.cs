using System.Collections.Concurrent;
using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Sazanami.Geo;
using Kaminari.Sazanami.Variants;

namespace Kaminari.Sazanami.Data.Generated;

/// <summary>
/// What the code generated for a type marked <see cref="FrameRowAttribute"/> calls: the types it registers, and how each
/// type of value is written and read. Not for use in code of your own.
/// </summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public static class FrameRows
{
    private static readonly ConcurrentDictionary<Type, Registration> Registrations = new();

    /// <summary>Registers the generated code of <typeparamref name="T"/>; <paramref name="model"/> runs when the type is first used.</summary>
    public static void Register<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods | DynamicallyAccessedMemberTypes.PublicProperties | DynamicallyAccessedMemberTypes.PublicFields | DynamicallyAccessedMemberTypes.PublicConstructors)] T>(Func<RowModel<T>> model) => Registrations[typeof(T)] = new Registration<T>(model);

    /// <summary>Registers how rows that are one value each are read, of a type that takes a null (a collection).</summary>
    public static void RegisterValue<T>(RowValue<T> value) => ScalarRows.Add(new OneValue<T>(value, static reader => reader.Get<T>(0)));

    /// <summary>The same of a value type (an enum), and of it or null.</summary>
    public static void RegisterValueOrNull<T>(RowValue<T> value) where T : struct
    {
        ScalarRows.Add(new OneValue<T>(value, static reader => reader.Get<T>(0)));
        ScalarRows.Add(new OneValue<T?>(Nullable(value), static reader => reader.GetNullable<T>(0)));
    }

    /// <summary>The model of a type code has no name for (an anonymous one), which <paramref name="sample"/> is of and never called for; every member must have its column, else a row is read by reflection.</summary>
    public static RowModel<T> Model<T>(Func<T> sample, RowMember[] members, Action<T, RowWriter> write, Func<RowReader, T> read) =>
        new() { Columns = members, Write = write, Members = members, Read = read, Whole = true };

    /// <summary>A collection whose type code has no name for, as that of a <paramref name="sample"/>.</summary>
    public static RowValue<TList> ListLike<TList, TItem>(Func<TList> sample, RowValue<TItem> item) => List<TList, TItem>(item);

    /// <summary>A list of a type code has no name for, as a sample: never called.</summary>
    public static List<T> ListOf<T>(T item) => [item];

    /// <summary>A sequence of one, as a sample: never called.</summary>
    public static IEnumerable<T> SequenceOf<T>(T item) => [item];

    /// <summary>A value with a layout of its own: a number, a text, a date, a <see cref="Guid"/>, ...</summary>
    /// <exception cref="ArgumentException"><typeparamref name="T"/> has none.</exception>
    public static RowValue<T> Scalar<T>() => RowLayout.IsScalar(typeof(T))
        ? new(static () => RowLayout.Resolve(typeof(T)), Open<T>)
        : throw new ArgumentException($"{typeof(T)} is not a scalar.");

    /// <summary>An enum over <typeparamref name="TUnderlying"/>.</summary>
    public static RowValue<T> Enum<T, TUnderlying>() where T : struct, Enum where TUnderlying : unmanaged =>
        new(static () => RowLayout.EnumNode<T, TUnderlying>(), static (field, _) => new EnumAccessor<T>(field));

    /// <summary>A value or null.</summary>
    public static RowValue<T?> Nullable<T>(RowValue<T> value) where T : struct =>
        new(() => RowLayout.NullableNode<T>(value.Node), value.Open, value.AsMember);

    /// <summary>A collection of items.</summary>
    public static RowValue<TList> List<TList, TItem>(RowValue<TItem> item)
    {
        return new(() => RowLayout.ListNode<TList, TItem>(item.Node), Items, Member);

        // The items of a List<T> are read into it.
        static ColumnAccessor Member(ColumnAccessor column) =>
            typeof(TList) == typeof(List<TItem>) && column is ListAccessor<TItem> lists ? lists.AsLists() : ConvertingAccessor<TList>.Of(column);

        ColumnAccessor Items(Field field, bool foldNulls) => field.DataType switch
        {
            // The items of an array or a List<T>; a collection of another kind is read as reflection reads it.
            ListType or LargeListType or FixedSizeListType when typeof(TList).IsArray || typeof(TList).IsGenericType && typeof(TList).GetGenericArguments() is [var only] && only == typeof(TItem) =>
                new ListAccessor<TItem>(typeof(TList), field.DataType, foldNulls, item.Open) { Column = field.Name },
            StructType when typeof(TList).IsArray || typeof(TList).IsGenericType && ColumnAccessorFactory.IsListOfFields(typeof(TList).GetGenericTypeDefinition()) =>
                new StructToListAccessor<TItem>(typeof(TList), field.DataType, foldNulls, item.Open) { Column = field.Name },
            _ => Open<TList>(field, foldNulls),
        };
    }

    /// <summary>A dictionary.</summary>
    public static RowValue<TMap> Map<TMap, TKey, TValue>(RowValue<TKey> key, RowValue<TValue> value) where TKey : notnull =>
        new(() => RowLayout.MapNode<TMap, TKey, TValue>(key.Node, value.Node),
            (field, foldNulls) => MapAccessorTypes.TryGetKeyValue(typeof(TMap), out _, out _) && MapAccessorTypes.Entries(field.DataType) is not null
                ? new MapAccessor<TKey, TValue>(typeof(TMap), field.DataType, foldNulls, key.Open, value.Open) { Column = field.Name }
                : Open<TMap>(field, foldNulls));

    /// <summary>A record, class or struct within a row.</summary>
    public static RowValue<T> Row<T>(RowModel<T> row) =>
        new(() => RowLayout.StructNode(row.LayOut(), row.Write),
            // Where there is no object, the struct itself is null: one of nulls alone is an object.
            (field, foldNulls) => field.DataType is StructType fields
                ? new StructAccessor<T>(row.Mapper(new Schema(fields.Fields, null), foldNulls ? NullFolding.Nested : NullFolding.None))
                : Open<T>(field, foldNulls));

    /// <summary>A value of no layout, written as its <see cref="object.ToString"/>.</summary>
    public static RowValue<T> Text<T>() => new(static () => RowLayout.TextNode<T>(), Open<T>);

    /// <summary>The accessor of a column whatever its type, a column of nulls alone without reflection.</summary>
    private static ColumnAccessor Open<T>(Field field, bool foldNulls) =>
        field.DataType is NullType && typeof(T) != typeof(Variant) && typeof(T) != typeof(Wkb) ? new NullAccessor<T>() : ColumnAccessorFactory.Create(field, typeof(T), foldNulls);

    /// <summary>
    /// Whether <paramref name="failure"/> of a type without generated code comes of there being no dynamic code (Native AOT):
    /// an <see cref="InvalidOperationException"/> is about the columns, which no mark mends.
    /// </summary>
    internal static bool NeedsMark(Exception failure) => !RuntimeFeature.IsDynamicCodeSupported && failure is not InvalidOperationException;

    /// <summary>The refusal of such a type, naming the mark that gives it generated code.</summary>
    internal static NotSupportedException Unmarked(Type type, string done, Exception failure) =>
        new($"Rows of type {type.Name} cannot be {done} by reflection here: this app runs without dynamic code (Native AOT). "
            + "Mark the type [FrameRow] (namespace Kaminari.Sazanami) to have its code generated at compile time; "
            + "in place of an anonymous type, a tuple or a collection, use a record of your own, so marked.", failure);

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
