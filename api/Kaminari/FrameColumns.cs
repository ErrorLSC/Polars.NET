using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Kaminari.Inazuma.Files;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Sazanami.Data.Generated;
using Kaminari.Seseragi.Files.Pruning;
using RowMember = Kaminari.Inazuma.Files.RowMember;

namespace Kaminari;

/// <summary>The columns of a frame as the members of its rows' type, in their order, out of those a query gives.</summary>
/// <param name="Schema">The frame's columns.</param>
/// <param name="Nodes">How each is laid out; null where the query's columns are not the type's members (it is then read as the query's rows are).</param>
/// <param name="Needed">The columns that must have no null.</param>
/// <param name="Places">Where each lies among the query's.</param>
/// <param name="AreValues">Whether the rows are one value each.</param>
internal sealed record FrameColumns(Schema Schema, RowNode[]? Nodes, int[] Needed, int[] Places, bool AreValues)
{
    /// <param name="given">The query's columns.</param>
    /// <param name="members">The members of the type of the rows.</param>
    /// <param name="value">The name of the column of rows that are one value each.</param>
    public static FrameColumns Of(Schema given, RowMember[] members, string value)
    {
        bool areValues = members is [{ IsRow: true }];
        (RowMember Member, int Place)[] found = areValues
            ? given.FieldsList.Count == 1 ? [(members[0] with { Name = value }, 0)] : []
            : [.. members.Select(m => (m, IndexOf(m.Name))).Where(static m => m.Item2 >= 0)];
        return found.Length == 0
            ? new(given, null, [], [.. Enumerable.Range(0, given.FieldsList.Count)], false)
            : new(
                new Schema([.. found.Select(m => Named(m.Member, given.FieldsList[m.Place]))], null),
                [.. found.Select(static m => m.Member.Node)],
                [.. found.Index().Where(static m => !m.Item.Member.Node.Nullable).Select(static m => m.Index)],
                [.. found.Select(static m => m.Place)],
                areValues);

        int IndexOf(string name)
        {
            for (int c = 0; c < given.FieldsList.Count; c++)
            {
                if (given.FieldsList[c].Name == name) return c;
            }
            return -1;
        }

        // (With the marks the member has beside its type, where the column is of that type.)
        static Field Named(RowMember member, Field field) =>
            new(member.Name, field.DataType, member.Node.Nullable, member.Field.HasMetadata && ArrowTypes.SameType(field.DataType, member.Field.DataType) ? member.Field.Metadata : field.Metadata);
    }

    /// <summary>The first whole number of <paramref name="rows"/> that a member of <typeparamref name="T"/> cannot hold, said with its column and row; null where none is found.</summary>
    /// <param name="rows">The rows the members were to be read from, held by the caller.</param>
    /// <param name="only">The column that is the whole of a row; null: each member has one.</param>
    /// <param name="cause">What the engine said.</param>
    public static OverflowException? Beyond<[RowType, DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(HeldRows rows, string? only, Exception cause)
    {
        RowMember[] members = MemberColumns.Of<T>();
        IReadOnlyList<Field> fields = rows.Schema.FieldsList;
        string?[] found = only is not null ? [only] : typeof(T).IsAssignableTo(typeof(ITuple)) ? [.. fields.Select(static f => f.Name)] : MemberColumns.Find(typeof(T), members, rows.Schema, "rows");
        if (found.Length != members.Length) return null;
        for (int batch = 0; batch < rows.Batches; batch++)
        {
            for (int m = 0; m < members.Length; m++)
            {
                if (found[m] is not { } column || members[m].Node.EnumType is not null || IntegerRange.Limits(members[m].Field.DataType) is not var (least, most)) continue;
                IArrowArray values = rows[batch].Column(rows.Schema.GetFieldIndex(column));
                if (!ArrowBounds.Reads(values.Data.DataType) || IsWithin(values.Data)) continue;
                // The half with the first of them, down to one row.
                int row = 0;
                for (int length = values.Length; length > 1;)
                {
                    int half = length / 2;
                    bool isFirst = !IsWithin(values.Data.Slice(row, half));
                    if (!isFirst) row += half;
                    length = isFirst ? half : length - half;
                }
                string type = MemberColumns.NameOf(members[m].Field.DataType);
                return new($"'{column}' holds {ArrowBounds.Of(values.Data.Slice(row, 1))!.Value.Min} at row {rows.Before(batch) + row}, beyond the range of {type}: read it as {MemberColumns.NameOf(values.Data.DataType)}.", cause);

                bool IsWithin(ArrayData part) => ArrowBounds.Of(part) is not var (min, max) || min >= least && max <= most;
            }
        }
        return null;
    }

    /// <summary>The frame's columns of a batch of the query's, which is taken over.</summary>
    public RecordBatch Shape(RecordBatch batch)
    {
        IArrowArray[] columns = [.. Places.Select(batch.Column)];
        for (int c = 0; c < batch.ColumnCount; c++)
        {
            if (!Places.Contains(c)) batch.Column(c).Dispose();
        }
        // (By the types the batch's columns have: strings lie there as views, with offsets or as a dictionary, whatever the query says.)
        return new(new Schema([.. columns.Select((column, c) => ArrowFields.Retyped(Schema.FieldsList[c], column.Data.DataType))], null), columns, batch.Length);
    }
}
