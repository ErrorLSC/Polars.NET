namespace Kaminari.Sazanami.Data.Mapping;

/// <summary>
/// What a query's last selection reads first as <paramref name="member"/> of an element an outer join may leave missing
/// (<c>k.Id</c>), and its type; false where it reads none. The query compiler knows (<c>QueryCompiler.TryFindMissingMemberRead</c>).
/// </summary>
internal delegate bool MissingMemberRead(string member, out string read, out Type type);

/// <summary>
/// A null that a member of the query's elements cannot hold, explained where the last selection reads it of an element an
/// outer join may leave missing (<c>select k.Id</c> after a left join): the row mapper can only name its column
/// (<c>Id_right</c>), and LINQ to Objects throws NullReferenceException there.
/// </summary>
internal static class MissingElementErrors
{
    /// <summary>The elements <paramref name="rows"/> gives, such a failure explained by what the query reads.</summary>
    public static IEnumerable<T> Explain<T>(Func<IEnumerable<T>> rows, MissingMemberRead find)
    {
        IEnumerator<T> elements;
        try
        {
            elements = rows().GetEnumerator();
        }
        catch (InvalidOperationException e) when (Explained(e, find) is { } explained)
        {
            throw explained;
        }
        using (elements)
        {
            while (true)
            {
                bool more;
                try
                {
                    more = elements.MoveNext();
                }
                catch (InvalidOperationException e) when (Explained(e, find) is { } explained)
                {
                    throw explained;
                }
                if (!more)
                    yield break;
                yield return elements.Current;
            }
        }
    }

    /// <summary>The failure <paramref name="e"/> explained so; null where it is another.</summary>
    public static InvalidOperationException? Explained(InvalidOperationException e, MissingMemberRead find)
    {
        if (!RowNull.TryRead(e, out string member, out long row) || !find(member, out string read, out Type type))
            return null;
        string owner = read[..read.IndexOf('.')];
        return new InvalidOperationException(
            $"`{read}` has no value at row {row}: `{owner}` is the element of an outer join, missing where nothing on its side matches "
            + $"(LINQ to Objects throws NullReferenceException there). Test it first (`{owner} == null ? {Fallback(type)} : {read}`), "
            + $"or read it as nullable (`({Name(type)}?){read}`).",
            e);

        static string Fallback(Type t) => t == typeof(bool) ? "false" : t.IsPrimitive || t == typeof(decimal) ? "0" : "default";

        static string Name(Type t) => t switch
        {
            _ when t == typeof(int) => "int",
            _ when t == typeof(long) => "long",
            _ when t == typeof(short) => "short",
            _ when t == typeof(byte) => "byte",
            _ when t == typeof(sbyte) => "sbyte",
            _ when t == typeof(uint) => "uint",
            _ when t == typeof(ulong) => "ulong",
            _ when t == typeof(ushort) => "ushort",
            _ when t == typeof(double) => "double",
            _ when t == typeof(float) => "float",
            _ when t == typeof(decimal) => "decimal",
            _ when t == typeof(bool) => "bool",
            _ when t == typeof(char) => "char",
            _ => t.Name,
        };
    }
}
