using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Generated;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Marshalling;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Seseragi.Files;

namespace Kaminari.Inazuma.Files;

/// <summary>A member of a row type, as a column of files is found and read for it.</summary>
/// <param name="Name">Its name, the table's column's.</param>
/// <param name="Written">The name its <c>[JsonPropertyName]</c> gives, which a column may have instead; else its own.</param>
/// <param name="Field">Its column, as rows in memory are laid out.</param>
/// <param name="Node">That layout.</param>
/// <param name="IsNeeded">Whether a row cannot be made without it; false for a property computed from others.</param>
/// <param name="IsRow">Whether it is no member but the row itself, a type that is one value: the only column is its.</param>
internal readonly record struct RowMember(string Name, string Written, Field Field, RowNode Node, bool IsNeeded, bool IsRow = false);

/// <summary>
/// The columns of files that the members of a row type are read from: found by the members' names, then ignoring case, then underscores too, and read in the files' own type
/// where it holds what the member's does (texts and decimals in the files' layout; times are then given in microseconds, <see cref="TableColumn.Given"/>), or where the member's is a narrower
/// whole number (given as that, each value checked), else in the member's where every value widens to it. A plan then computes in the types the members have, as the same query over rows in memory does.
/// </summary>
internal static class MemberColumns
{
    /// <summary>The members of <typeparamref name="T"/>; of a type that is one value, that value.</summary>
    public static RowMember[] Of<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>()
    {
        Schema schema = ArrowRowBuilder<T>.Schema;
        if (RowLayout.Members(typeof(T)) is null) return [new("value", "value", schema.FieldsList[0], ArrowRowBuilder<T>.Columns[0], IsNeeded: true, IsRow: true)];
        string[] read = ArrowRowMapper<T>.ColumnNames;
        return [.. schema.FieldsList.Select((f, i) => new RowMember(f.Name, WrittenName(f.Name), f, ArrowRowBuilder<T>.Columns[i], read.Contains(f.Name) || typeof(T).GetProperty(f.Name) is null))];

        static string WrittenName(string name) =>
            ((MemberInfo?)typeof(T).GetProperty(name) ?? typeof(T).GetField(name)) is { } member ? ClrTypeHelper.GetSerializedName(member) : name;
    }

    /// <summary>The members' types by both their names, for the partition columns (<see cref="DatasetOptions.MemberTypes"/>).</summary>
    public static Schema Types(RowMember[] members) =>
        new([.. members.Select(static m => m.Field), .. members.Where(static m => m.Written != m.Name).Select(static m => new Field(m.Written, m.Field.DataType, true))], null);

    /// <summary>
    /// The column of each member, null for one that has none: the one of its name, of its written name, or, where no other member takes it, the one of
    /// either ignoring case; at last the only one left that is either but for case and underscores (<c>sale_id</c> for <c>SaleId</c>).
    /// </summary>
    /// <exception cref="ArgumentException">The rows are one value each, and there is not one column.</exception>
    public static string?[] Find(Type rows, RowMember[] members, Schema dataset, string source)
    {
        if (members is [{ IsRow: true }])
        {
            return dataset.FieldsList is [var only]
                ? [only.Name]
                : throw new ArgumentException($"{rows.Name} is one value, and the {source} have {dataset.FieldsList.Count} columns ({string.Join(", ", dataset.FieldsList.Select(static f => f.Name))}). Read them as a record with a member for each column needed.");
        }
        HashSet<string> left = new(dataset.FieldsList.Select(static f => f.Name), StringComparer.Ordinal);
        var found = new string?[members.Length];
        for (int i = 0; i < members.Length; i++)
        {
            if (left.Remove(members[i].Name)) found[i] = members[i].Name;
            else if (left.Remove(members[i].Written)) found[i] = members[i].Written;
        }
        for (int i = 0; i < members.Length; i++)
        {
            found[i] ??= left.FirstOrDefault(c => string.Equals(c, members[i].Name, StringComparison.OrdinalIgnoreCase) || string.Equals(c, members[i].Written, StringComparison.OrdinalIgnoreCase));
            if (found[i] is { } column) left.Remove(column);
        }
        // (Which of several is meant, or for which of several members one is, nobody can tell: neither is then found.)
        string?[] alike = [.. members.Select((m, i) => found[i] is null && left.Where(c => IsAlike(m, c)).Take(2).ToArray() is [var only] ? only : null)];
        for (int i = 0; i < members.Length; i++)
        {
            if (alike[i] is { } column && alike.Count(c => c == column) == 1) found[i] = column;
        }
        return found;

        static bool IsAlike(RowMember member, string column) => ArrowNames.AreAlike(member.Name, column) || ArrowNames.AreAlike(member.Written, column);
    }

    /// <summary>The refusal of a type whose members <paramref name="lacking"/> have no column.</summary>
    public static ArgumentException Missing(Type rows, string[] lacking, Schema dataset, string source, string hint = "")
    {
        // One of several that differ in their underscores alone is most likely the one meant; else any serves as the example.
        var (member, column) = lacking.SelectMany(m => dataset.FieldsList.Where(f => ArrowNames.AreAlike(f.Name, m)).Select(f => (m, f.Name)))
            .FirstOrDefault((lacking[0], dataset.FieldsList is [var first, ..] ? first.Name : "name"));
        return new($"The {source} have no column for {string.Join(", ", lacking.Select(static m => $"'{m}'"))} of {rows.Name} (their columns: {string.Join(", ", dataset.FieldsList.Select(static f => f.Name))}). "
            + $"Name a member as its column, in any case and with or without its underscores, or say the column's name: [property: JsonPropertyName(\"{column}\")] before the parameter {member} of a record, [JsonPropertyName(\"{column}\")] on a property.{hint}");
    }

    /// <summary>
    /// The columns the members are read from, and the columns from files as they are then to be read; null where the files' own types serve.
    /// </summary>
    /// <param name="rows">The row type.</param>
    /// <param name="members">Its members (<see cref="Of{T}"/>).</param>
    /// <param name="dataset">The dataset's columns.</param>
    /// <param name="files">Those of them from files.</param>
    /// <param name="partitions">Those of them from paths.</param>
    /// <param name="options">How the dataset was opened; null for a table, which has all its columns and whose values are never approximated.</param>
    /// <param name="source">What the columns are of, for messages (<see cref="FilesAt"/>).</param>
    /// <exception cref="ArgumentException">A member has no column, or one whose values it cannot hold.</exception>
    public static (TableColumn[] Columns, Schema? Retyped) Match(Type rows, RowMember[] members, Schema dataset, Schema files, Schema? partitions, DatasetOptions? options, string source)
    {
        bool mayLack = options is { AllowMissingColumns: true } or { Schema: null, SchemaMode: DatasetSchemaMode.UnionByName };
        string?[] found = Find(rows, members, dataset, source);
        if (options is not { AllowMissingColumns: true } && members.Where((m, i) => found[i] is null && m.IsNeeded).Select(static m => m.Name).ToArray() is { Length: > 0 } lacking)
            throw Missing(rows, lacking, dataset, source, options is null ? "" : $" ({options.Name}.AllowMissingColumns reads a member without a column as nulls.)");
        List<TableColumn> columns = [];
        Field[] fields = [.. files.FieldsList];
        List<Field> added = [];
        List<string> unfit = [];
        bool retyped = false;
        for (int i = 0; i < members.Length; i++)
        {
            RowMember member = members[i];
            if (found[i] is not { } column)
            {
                if (!member.IsNeeded) continue;
                columns.Add(new(member.Name, member.Name));
                added.Add(new(member.Name, member.Field.DataType, true, member.Field.Metadata));
                continue;
            }
            Field field = dataset.GetFieldByName(column);
            IArrowType? read = ReadAs(field, member, new ArrowConversionRules(options is { AllowLossyCasts: true }, mayLack, Narrow: true));
            int place = partitions?.GetFieldIndex(column) >= 0 ? -1 : files.GetFieldIndex(column);
            // (The path of a file, the numbers of its rows and the values of its path come in the types they have.)
            if (read is null || place < 0 && !ReferenceEquals(read, field.DataType))
            {
                unfit.Add(Unfit(member, field, options));
                continue;
            }
            // A plan takes the times of members for ones in microseconds, as rows in memory hold them, and computes in the members' whole numbers.
            bool given = IsTurned(read, member) || read is TimestampType or DurationType && !ArrowTypes.SameType(read, member.Field.DataType) || ReferenceEquals(read, field.DataType) && IsNarrowed(read, member);
            columns.Add(new(member.Name, column, given ? member.Field.DataType : null));
            if (ReferenceEquals(read, field.DataType)) continue;
            fields[place] = ArrowFields.Retyped(fields[place], read);
            retyped = true;
        }
        if (unfit.Count > 0) throw new ArgumentException($"Columns of the {source} have values that the members of {rows.Name} read from them cannot all hold: {string.Join("; ", unfit)}.");
        return ([.. columns], retyped || added.Count > 0 ? new Schema([.. fields, .. added], files.Metadata) : null);
    }

    /// <summary>Files, as messages name what a type's columns are looked for in.</summary>
    public static string FilesAt(string path) => $"files at '{path}'";

    /// <summary>
    /// The columns of a query's rows as those of <paramref name="rows"/>, by the same rules: a projection for each member, of its column as it is, as the member's type where that holds
    /// all of its values, or, of whole numbers, checked one by one.
    /// </summary>
    /// <exception cref="ArgumentException">A member has no column, or one whose values it cannot hold.</exception>
    public static IEnumerable<Tuple<string, ScalarExpr>> Project(Type rows, RowMember[] members, Schema query)
    {
        const string source = "rows of the query";
        // (The items of a tuple have no names of their own: they are the columns by their places.)
        bool byPlace = rows.IsAssignableTo(typeof(ITuple));
        if (byPlace && members.Length != query.FieldsList.Count)
            throw new ArgumentException($"The tuple has {members.Length} items, which take the columns by their places, and the {source} have {query.FieldsList.Count} ({string.Join(", ", query.FieldsList.Select(static f => f.Name))}).");
        string?[] found = byPlace ? [.. query.FieldsList.Select(static f => f.Name)] : Find(rows, members, query, source);
        if (members.Where((m, i) => found[i] is null && m.IsNeeded).Select(static m => m.Name).ToArray() is { Length: > 0 } lacking) throw Missing(rows, lacking, query, source);
        List<Tuple<string, ScalarExpr>> columns = [];
        List<string> unfit = [];
        foreach (var (member, name) in members.Zip(found))
        {
            if (name is null) continue;
            Field given = query.GetFieldByName(name), field = given;
            ScalarExpr column = ScalarExpr.NewColumn(name);
            // (UUIDs inside lists, records and dictionaries, which are Guids there.)
            if (!member.Node.IsGuid && SqlUuids.toGuids(member.Node, LogicalType.NewArrow(field.DataType), column) is { IsValueSome: true, Value: var (turned, type) } && LogicalTypes.tryArrow(type) is { Value: var arrow })
            {
                column = turned;
                field = new Field(name, arrow, field.IsNullable);
            }
            // (A null and nothing else, SELECT NULL, is one of any type.)
            IArrowType? read = field.DataType is NullType ? member.Field.DataType : ReadAs(field, member, new ArrowConversionRules(Narrow: true));
            if (read is null) unfit.Add(Unfit(member, given, null));
            else if (IsTurned(read, member)) columns.Add(Tuple.Create(member.Name, ScalarExprOps.guidOfUuid(column)));
            else if (ReferenceEquals(read, field.DataType) && IsNarrowed(read, member)) columns.Add(Tuple.Create(member.Name, ScalarExprOps.checkedNarrow(LogicalType.NewArrow(member.Field.DataType), ScalarExpr.NewLiteral(LiteralValue.NewBool(true)), column)));
            else
            {
                IArrowType to = read is TimestampType or DurationType ? member.Field.DataType : read;
                columns.Add(Tuple.Create(member.Name, ArrowTypes.SameType(to, field.DataType) ? column : ScalarExpr.NewCast(column, LogicalType.NewArrow(to), true)));
            }
        }
        return unfit.Count == 0 ? columns : throw new ArgumentException($"Columns of the {source} have values that the members of {rows.Name} read from them cannot all hold: {string.Join("; ", unfit)}.");
    }

    private static string Unfit(RowMember member, Field column, DatasetOptions? options)
    {
        bool approximately = options is { AllowLossyCasts: false } && ArrowWidening.CanConvert(column.DataType, member.Field.DataType, new ArrowConversionRules(Lossy: true));
        string type = NameOf(column.DataType);
        return $"'{column.Name}' is {ArrowTypes.Describe(column.DataType)} and '{member.Name}' reads {ArrowTypes.Describe(member.Field.DataType)}, declare the member as {type} (or {type}?)"
            + (approximately ? $" or allow approximate values with {options!.Name}.AllowLossyCasts" : "");
    }

    // Whether a member is a Guid read from UUIDs, whose bytes lie big end first.
    private static bool IsTurned(IArrowType read, RowMember member) => member.Node.IsGuid && ArrowTypes.IsUuid(ValueTypes.ValueType(read));

    /// <summary>The C# name of the type a column's values are read as.</summary>
    public static string NameOf(IArrowType column)
    {
        Type type = ArrowTypeResolver.GetNetTypeFromArrowType(ValueTypes.ValueType(column));
        return Type.GetTypeCode(type) switch
        {
            TypeCode.SByte => "sbyte",
            TypeCode.Byte => "byte",
            TypeCode.Int16 => "short",
            TypeCode.UInt16 => "ushort",
            TypeCode.Int32 => "int",
            TypeCode.UInt32 => "uint",
            TypeCode.Int64 => "long",
            TypeCode.UInt64 => "ulong",
            TypeCode.Single => "float",
            TypeCode.Double => "double",
            TypeCode.Decimal => "decimal",
            TypeCode.Boolean => "bool",
            TypeCode.String => "string",
            _ => type.Name,
        };
    }

    // Whether a member is a whole number that does not hold every value of the column's.
    private static bool IsNarrowed(IArrowType column, RowMember member) =>
        member.Node.EnumType is null && (ValueTypes.ValueType(column), member.Field.DataType) is (IntegerType values, IntegerType to) && !ArrowTypes.SameType(values, to) && !ArrowWidening.CanConvert(values, to, default);

    // The type a column is read in for a member: its own (the same object) where that serves, else one it widens to; null where the member cannot hold its values.
    private static IArrowType? ReadAs(Field column, RowMember member, ArrowConversionRules rules)
    {
        IArrowType type = column.DataType, values = ValueTypes.ValueType(type);
        if (member.Node.IsGuid && ArrowTypes.IsUuid(values)) return type; // the table turns its bytes round
        // An enum is read from its names, or from its numbers.
        if (member.Node.EnumType is not null && values is IntegerType) return type;
        if (IsNarrowed(type, member)) return type; // the table converts them, for the readers' filters, statistics and orders to be the files'
        return Of(type, member.Field.DataType);

        IArrowType? Of(IArrowType from, IArrowType to)
        {
            if (Serves(from, to) || IsGivenAs(from, to)) return from;
            return Alike(from, to) is { } own ? own : ArrowWidening.CanConvert(from, to, rules) ? to : null;
        }

        // Times of any unit, and instants as times: the table converts them, for the readers' filters to be over the files' values.
        static bool IsGivenAs(IArrowType from, IArrowType to) => (from, to) switch
        {
            (TimestampType { Timezone: null or "" or "UTC" } x, TimestampType y) => !string.IsNullOrEmpty(x.Timezone) || string.IsNullOrEmpty(y.Timezone),
            (DurationType, DurationType) => true,
            _ => false,
        };

        // Decimals in the width the engine computes in, instants under the one zone it compares them in: the values as they are.
        static IArrowType? Alike(IArrowType from, IArrowType to) => (from, to) switch
        {
            (Decimal32Type or Decimal64Type or Decimal256Type, Decimal128Type) when ArrowTypes.DecimalParameters(from) is (<= 38 and var precision, var scale) => new Decimal128Type(precision, scale),
            (TimestampType { Timezone: not (null or "") } instant, TimestampType) => new TimestampType(instant.Unit, "UTC"),
            _ => null,
        };
    }

    /// <summary>Whether values of <paramref name="from"/> are what a member of <paramref name="to"/> holds, as they are.</summary>
    private static bool Serves(IArrowType from, IArrowType to) => (from, to) switch
    {
        (DictionaryType d, _) => Serves(d.ValueType, to),
        (_, DictionaryType d) => Serves(from, d.ValueType),
        (Decimal128Type, Decimal128Type) => true,
        // (Inside a record or a list too, where the table converts nothing.)
        (TimestampType { Timezone: "UTC", Unit: TimeUnit.Microsecond }, TimestampType { Timezone: null or "", Unit: TimeUnit.Microsecond }) => true,
        (ListType or LargeListType or FixedSizeListType, ListType or LargeListType) => Serves(ArrowWidening.ListElement(from), ArrowWidening.ListElement(to)),
        // (A struct with more fields than the member's type would tell apart rows that are equal as objects.)
        (StructType x, StructType y) => x.Fields.Count == y.Fields.Count && y.Fields.All(f => x.Fields.FirstOrDefault(o => o.Name == f.Name) is { } own && Serves(own.DataType, f.DataType)),
        (MapType x, MapType y) => Serves(x.KeyField.DataType, y.KeyField.DataType) && Serves(x.ValueField.DataType, y.ValueField.DataType),
        _ => ValueTypes.Same(ValueTypes.AsViews(from), ValueTypes.AsViews(to)),
    };
}
