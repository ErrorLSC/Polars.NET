using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Data.Building;
using Kaminari.Seseragi.Files.Parquet;
using Microsoft.FSharp.Collections;

namespace Kaminari;

/// <summary>A query planned, whose rows are to be handed on as columns.</summary>
/// <param name="Plan">The plan, optimized.</param>
/// <param name="Sources">What its scans read, by slot.</param>
/// <param name="InOrder">The sources whose said order the plan leans on.</param>
/// <param name="Options">The engine's options; null for its own.</param>
/// <param name="Row">The type of the rows; null where they have none.</param>
/// <param name="Members">The members of the type of the rows; null where they have none.</param>
internal sealed record PlannedRows(LogicalPlan Plan, SourceBinding[] Sources, int[] InOrder, EngineOptions? Options, Type? Row, RowMember[]? Members);

/// <summary>A query bound for the engine with the columns a file is to have.</summary>
/// <param name="Query">The query.</param>
/// <param name="Schema">The file's columns: those of the query's batches, with the marks a writer knows them by.</param>
/// <param name="Order">The keys the rows come sorted by; none where no order is known.</param>
internal sealed record FileRows(CompiledQuery Query, Schema Schema, ParquetSortingColumn[] Order);

/// <summary>How the UUIDs of rows are given to a format: the Guids of a type's members, and the UUIDs of a query without one.</summary>
internal enum UuidForm
{
    /// <summary>16 bytes, big end first, marked as Arrow's UUIDs.</summary>
    Uuid,

    /// <summary>Text: the format has nothing else for them.</summary>
    Text,

    /// <summary>Guids as .NET keeps them, for a writer that knows them by its own mark; UUIDs of a query without a type of rows as text.</summary>
    AsHeld,
}

/// <summary>The columns of a file a query is written to: named as the members of its rows, or as they are written (<c>[JsonPropertyName]</c>), in their order;
/// that of rows that are one value each as the column they come from (<see cref="ValueNames"/>).</summary>
internal static class FileColumns
{
    private const string Extension = "ARROW:extension:name", ArrowUuid = "arrow.uuid";

    /// <summary>The members of <typeparamref name="T"/>, the type of a query's rows.</summary>
    /// <exception cref="NotSupportedException">It is laid out in no columns (it contains itself).</exception>
    [UnconditionalSuppressMessage("Trimming", "IL2091", Justification = "LINQ asks for queries over types it annotates in no way: their members are kept as those a run reads are (RowReader.Open).")]
    public static RowMember[] MembersOf<T>() => MemberColumns.Of<T>();

    /// <summary>The query bound with the columns of a file. Nothing is read here.</summary>
    /// <param name="rows">The query.</param>
    /// <param name="uuids">How the format takes UUIDs.</param>
    /// <param name="mark">The columns with the format's own marks, of a type of rows and its members' layout; null for those every format knows.</param>
    /// <exception cref="ArgumentException">Two members are written under one name.</exception>
    /// <exception cref="QueryRefusedException">The engine does not run a part of the query.</exception>
    public static FileRows Bind(PlannedRows rows, UuidForm uuids, Func<Type, Schema, RowNode[], Schema>? mark)
    {
        LogicalSchema given = IrOps.InferSchema(rows.Plan);
        (RowMember Member, LogicalField Field)[]? members = rows.Members is { } all
            ? [.. from member in all
                  let field = member.IsRow && given.Fields is [var only] ? only : given.Fields.FirstOrDefault(f => f.Name == member.Name)
                  where field is not null
                  select (member, field)]
            : null;
        // (A type of rows whose members are not the plan's columns is none to name them by.)
        if (members is { Length: 0 }) members = null;
        Tuple<string, ScalarExpr>[] columns = members is null
            ? [.. given.Fields.Select(f => Tuple.Create(f.Name, Untyped(f, uuids)))]
            : [.. members.Select(m => Tuple.Create(m.Member.IsRow ? ValueNames.Of(rows.Plan, rows.Sources, m.Field.Name) : m.Member.Written, Typed(m.Member.Node, m.Field, uuids)))];
        if (columns.GroupBy(static c => c.Item1).FirstOrDefault(static g => g.Count() > 1) is { } twice)
            throw new ArgumentException($"Two columns would be named '{twice.Key}' in the file: give one of the members another name, or select them under names apart.");
        LogicalPlan plan = LogicalPlan.NewProject(rows.Plan, ListModule.OfSeq(columns));
        CompiledQuery query;
        try
        {
            query = PlanRun.Create(plan, rows.Sources, rows.Options, rows.InOrder);
        }
        catch (UnsupportedPlanException refused)
        {
            throw rows.Row is null ? Refusals.Untyped(refused.Parts) : Refusals.Engine(refused.Parts);
        }
        Schema schema = query.Schema;
        if (members is null) schema = new([.. schema.FieldsList.Select(Marked)], null);
        else if (mark is not null) schema = mark(rows.Row!, schema, [.. members.Select(static m => m.Member.Node)]);
        else schema = new([.. schema.FieldsList.Select((f, i) => Marked(Merged(f, members[i].Member.Field)))], null);
        return new(query, schema, Order(plan, rows.Sources, schema));
    }

    // (Guids inside of records and lists stay the bytes .NET keeps, as rows in memory are written: the scans of a type find them there in no other form.)
    private static ScalarExpr Typed(RowNode node, LogicalField field, UuidForm uuids)
    {
        ScalarExpr column = ScalarExpr.NewColumn(field.Name);
        return uuids switch
        {
            UuidForm.Uuid when node.IsGuid => ScalarExprOps.uuidOfGuid(column),
            UuidForm.Text when node.IsGuid => Text(column),
            _ => column,
        };
    }

    private static ScalarExpr Untyped(LogicalField field, UuidForm uuids)
    {
        ScalarExpr column = ScalarExpr.NewColumn(field.Name);
        return uuids != UuidForm.Uuid && field.DataType.Equals(LogicalTypes.Uuid) ? Text(ScalarExprOps.guidOfUuid(column)) : column;
    }

    private static ScalarExpr Text(ScalarExpr guid) => ScalarExpr.NewFunction(ScalarFunction.NewGuidText('D'), ListModule.OfArray([guid]), LogicalTypes.String);

    // The marks a member has beside its type (a geometry's reference system, a whole number of 128 bits), where the query gives it in that type.
    private static Field Merged(Field given, Field member) =>
        member.HasMetadata && ArrowTypes.SameType(given.DataType, member.DataType) ? new(given.Name, given.DataType, given.IsNullable, member.Metadata) : given;

    /// <summary>A column with the UUIDs it holds marked as Arrow marks them, those inside lists, records and maps too.</summary>
    internal static Field Marked(Field field)
    {
        if (ArrowTypes.IsUuid(field.DataType)) return ArrowFields.Marked(field, field.DataType, Extension, ArrowUuid);
        IArrowType type = field.DataType switch
        {
            LargeListType list => new LargeListType(Marked(list.ValueField)),
            ListType list => new ListType(Marked(list.ValueField)),
            MapType map => new MapType(Marked(map.KeyField), Marked(map.ValueField), map.KeySorted),
            StructType record => new StructType([.. record.Fields.Select(Marked)]),
            var other => other,
        };
        return ArrowFields.Retyped(field, type);
    }

    /// <summary>The keys the rows of <paramref name="plan"/> are known to come sorted by, as far as a file can declare them.</summary>
    private static ParquetSortingColumn[] Order(LogicalPlan plan, SourceBinding[] sources, Schema schema) =>
        [.. new RowOrders(sources).Of(plan).TakeWhile(key => schema.GetFieldByName(key.Column).DataType is not NestedType)
            .Select(static key => new ParquetSortingColumn(key.Column, key.Descending, key.NullsLast is { IsValueSome: true, Value: false }))];
}
