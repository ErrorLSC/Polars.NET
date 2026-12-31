using System.Collections;
using System.Collections.Concurrent;
using System.ComponentModel;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using Kaminari.Inazuma;
using Kaminari.Linq;
using Kaminari.Sazanami.Data.Generated;

namespace Kaminari.Generated;

/// <summary>
/// What generated code tells of the types queries are over, for an app without dynamic code (Native AOT): there the code of a generic type over a value type exists only
/// where the compiler saw it used. With dynamic code nothing is missing without it. Not for use in code of your own.
/// </summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public static class QueryTypes
{
    private static readonly ConcurrentDictionary<Type, ElementCode> Elements = [];
    private static readonly ConcurrentDictionary<Type, GroupCode> Groups = [];
    private static volatile bool _never = false;

    /// <summary>Queries over elements of <typeparamref name="T"/>, a value type.</summary>
    public static void Element<T>()
    {
        Elements[typeof(T)] = new ElementCode<T>();
        Lambda<Func<T, T>>();
        Lambda<Func<T, bool>>();
        Lambda<Func<object, T>>(); // (of any row or group that is an object)
        Lambda<Func<IGrouping<object, T>, object>>(); // (all rows as one group: Aggregate)
    }

    /// <summary>A count of a value whose type code has no name for (an anonymous one), which it takes from the value.</summary>
    public static ValueCount<T> Counted<T>(T value, long count) => new(value, count);

    /// <summary>Queries whose elements are groups of <typeparamref name="TElement"/> by <typeparamref name="TKey"/>.</summary>
    /// <param name="key">How a key is read and written.</param>
    /// <param name="element">How a row of a group is.</param>
    /// <param name="read">Reads the key, the first member.</param>
    public static void Group<TKey, TElement>(RowValue<TKey> key, RowValue<TElement> element, Func<RowReader, TKey> read)
    {
        Groups[typeof(IGrouping<TKey, TElement>)] = new GroupCode<TKey, TElement>();
        FrameRows.Register(() =>
        {
            RowMember[] members = [new(nameof(GroupRow<,>.Key), key), new(nameof(GroupRow<,>.Rows), FrameRows.List<TElement[], TElement>(element))];
            return new RowModel<GroupRow<TKey, TElement>>
            {
                Columns = members,
                Write = static (row, writer) =>
                {
                    if (writer.Has(0)) writer.Write(0, row.Key);
                    if (writer.Has(1)) writer.Write(1, row.Rows);
                },
                Members = members,
                Read = reader => new() { Key = read(reader), Rows = reader.Get<TElement[]>(1) ?? [] },
                Whole = true,
            };
        });
    }

    /// <summary>Trees of lambdas of the type <typeparamref name="TDelegate"/>, which the query compiler makes.</summary>
    public static void Lambda<TDelegate>()
    {
        // (Never called: the compiler then has its code.)
        if (_never) Expression.Lambda<TDelegate>(Expression.Empty());
    }

    internal static ElementCode? OfElement(Type element) => Elements.GetValueOrDefault(element);

    internal static GroupCode? OfGroups(Type grouping) => Groups.GetValueOrDefault(grouping);
}
