using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;
using Polars.NET.Core;
using Polars.NET.Core.Data;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Linq;
using Polars.NET.Core.Linq.Execution;
using Kaminari.Samidare;
using Polars.NET.Core.Linq.Backend;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Sazanami.Marshalling;

namespace Polars.CSharp.Linq;

public static partial class LinqExtensions
{
    /// <inheritdoc cref="System.Linq.Enumerable.ToLookup{TSource, TKey}(IEnumerable{TSource}, Func{TSource, TKey}, IEqualityComparer{TKey})"/>
    public static PolarsLookup<TKey, TSource> ToLookup<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TKey>(
        this IQueryable<TSource> source,
        Expression<Func<TSource, TKey>> keySelector,
        IEqualityComparer<TKey>? comparer = null)
        => source.ToLookup(keySelector, e => e, comparer);

    /// <summary>
    /// Converts a queryable sequence into a PolarsLookup, grouping elements by a specified key selector and selecting elements with a specified selector.
    /// </summary>
    /// <typeparam name="TSource">The type of the source elements.</typeparam>
    /// <typeparam name="TKey">The type of the key.</typeparam>
    /// <typeparam name="TElement">The type of the element.</typeparam>
    /// <param name="source">The queryable sequence to convert.</param>
    /// <param name="keySelector">The function to extract the key from each element.</param>
    /// <param name="elementSelector">The function to extract the element from each element.</param>
    /// <param name="comparer">The equality comparer to use for the keys.</param>
    /// <returns>The resulting PolarsLookup.</returns>
    public static PolarsLookup<TKey, TElement> ToLookup<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TKey, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TElement>(
        this IQueryable<TSource> source,
        Expression<Func<TSource, TKey>> keySelector,
        Expression<Func<TSource, TElement>> elementSelector,
        IEqualityComparer<TKey>? comparer = null)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(keySelector);
        ArgumentNullException.ThrowIfNull(elementSelector);

        // The engine's failures that .NET has its own exception for (a decimal past the query's digits) are those.
        try
        {
            return LookupOf(source, keySelector, elementSelector, comparer);
        }
        catch (PolarsException e) when (EngineErrors.AsDotNet(e) is { } translated)
        {
            throw translated;
        }
    }

    private static PolarsLookup<TKey, TElement> LookupOf<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TSource, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TKey, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] TElement>(
        IQueryable<TSource> source,
        Expression<Func<TSource, TKey>> keySelector,
        Expression<Func<TSource, TElement>> elementSelector,
        IEqualityComparer<TKey>? comparer)
    {
        // 1. Evaluate preceding LINQ pipeline down to a DataFrame: its rows, which say where an element is missing.
        var df = source is PolarsQuery<TSource> query ? new DataFrame(query.CompileToRowsHandle()) : source.ToDataFrame();

        // 2. Resolve whether TSource is a scalar column or composite entity
        bool isScalarSource = ClrTypeHelper.IsScalarType(typeof(TSource)) || typeof(TSource) == typeof(string);
        string? scalarCol = isScalarSource && df.Columns.Length == 1 ? df.Columns[0] : null;

        LogicalSchema schema;
        using (var lazy = df.Lazy())
        {
            schema = PolarsExprCompiler.SchemaOf(lazy.Handle);
        }

        // Rows that say where an element is missing (RowPresence) are known by their columns: a null test of the element
        // reads that one.
        bool carriesPresence = schema.Contains(RowPresence.Column);
        TranslationContext CreateContext(string paramName) =>
            scalarCol is not null ? TranslationContext.NewScalar(paramName, scalarCol)
            : carriesPresence ? TranslationContext.NewEntityWithCols(paramName, ListModule.OfSeq(df.ColumnNames))
            : TranslationContext.NewEntity(paramName);

        Expr Compile(TranslationContext ctx, Expression body, LambdaExpression selector, string role)
        {
            var compiled = PolarsExprCompiler.TryCompile(ctx, schema, body);
            if (compiled is null)
            {
                throw new NotSupportedException(
                    $"The {role} selector '{selector}' of ToLookup cannot be computed by the engine, and ToLookup does not "
                    + "call back into .NET: compute that value in a Select before ToLookup, or insert '.AsEnumerable()' before "
                    + "ToLookup to group in .NET.");
            }
            return new Expr(compiled);
        }

        // 3. Key columns: a plain column is partitioned on directly; a computed key, or each member of a composite
        //    key (anonymous type, tuple), is first added as a temporary column.
        var evaluatedKeyBody = QueryCompiler.EvaluateCapturedValues(keySelector.Body);
        var keyParam = keySelector.Parameters[0].Name ?? "x";
        var keyCtx = CreateContext(keyParam);

        var body = evaluatedKeyBody;
        while (body is UnaryExpression { NodeType: ExpressionType.Convert or ExpressionType.ConvertChecked } u && u.Type == u.Operand.Type)
        {
            body = u.Operand;
        }

        string? singleKeyCol = body switch
        {
            MemberExpression me when me.Expression is ParameterExpression && me.Type == typeof(TKey) && schema.Contains(me.Member.Name) => me.Member.Name,
            ParameterExpression when scalarCol is not null => scalarCol, // Direct scalar key mapping
            _ => null
        };

        var compositeMembers = singleKeyCol is null ? TryCompositeKeyMembers(evaluatedKeyBody) : null;
        var tempKeyCols = new List<string>();
        var keyed = df;

        if (singleKeyCol is null)
        {
            var keyExprs = new List<Expr>();
            string TempName(int i)
            {
                var name = $"__polars_lookup_key_{i}";
                while (schema.Contains(name)) name = "_" + name;
                return name;
            }

            if (evaluatedKeyBody is ParameterExpression && IsHeldEntity(typeof(TKey)) && scalarCol is null)
            {
                // The row itself as the key (`y => y`): a struct of its members' columns, null where the row is missing.
                tempKeyCols.Add(TempName(0));
                var row = Polars.Struct([.. ClrTypeHelper.GetModelProperties(typeof(TKey)).Select(p => (IntoExprColumn)Polars.Col(p.Name))]);
                keyExprs.Add((carriesPresence ? Polars.When(Polars.Col(RowPresence.Column).IsNotNull()).Then(row).Otherwise(Polars.LitNull()) : row).Alias(tempKeyCols[0]));
            }
            else if (compositeMembers is not null)
            {
                for (int i = 0; i < compositeMembers.Count; i++)
                {
                    tempKeyCols.Add(TempName(i));
                    keyExprs.Add(Compile(keyCtx, compositeMembers[i].Expr, keySelector, "key").Alias(tempKeyCols[i]));
                }
            }
            else
            {
                tempKeyCols.Add(TempName(0));
                keyExprs.Add(Compile(keyCtx, evaluatedKeyBody, keySelector, "key").Alias(tempKeyCols[0]));
            }

            keyed = df.WithColumns([.. keyExprs]);
        }

        // 4. Translate element selector if not identity: a composite element (anonymous type, tuple, record) is selected
        //    as one column per member, named as the element type's members. The elements are computed beside the rows
        //    once, before the partition: one that reads no column (a constant) is then one per row, not a single value.
        var isIdentity = typeof(TSource) == typeof(TElement) && elementSelector.Body is ParameterExpression;
        (string Temp, string Name)[]? elements = null;
        if (!isIdentity)
        {
            var evaluatedElemBody = QueryCompiler.EvaluateCapturedValues(elementSelector.Body);
            var elemCtx = CreateContext(elementSelector.Parameters[0].Name ?? "x");
            (Expr Expr, string Name)[] elemExprs = TryCompositeKeyMembers(evaluatedElemBody) is { } elemMembers
                ? [.. elemMembers.Select(m => (Compile(elemCtx, m.Expr, elementSelector, "element"), m.Name))]
                : IsHeldEntity(typeof(TElement)) ? EntityFields<TElement>(Compile(elemCtx, evaluatedElemBody, elementSelector, "element"))
                : [(Compile(elemCtx, evaluatedElemBody, elementSelector, "element"), "element")];
            string ElementName(int i)
            {
                var name = $"__polars_lookup_element_{i}";
                while (schema.Contains(name)) name = "_" + name;
                return name;
            }
            elements = [.. elemExprs.Select((e, i) => (ElementName(i), e.Name))];
            keyed = keyed.WithColumns([.. elemExprs.Select((e, i) => e.Expr.Alias(elements[i].Temp))]);
        }

        // 5. The rows in the order of their groups (groups in the order their keys first appear, rows in theirs), and each
        //    group's key and size: a few passes of the engine, whatever the number of groups (a frame of each group cost
        //    native calls for each: 50k groups took 7 s).
        List<string> partitionColumns = singleKeyCol is not null ? [singleKeyCol] : tempKeyCols;
        string Unused(string name)
        {
            while (schema.Contains(name) || partitionColumns.Contains(name)) name = "_" + name;
            return name;
        }
        string rowName = Unused("__polars_lookup_row"), firstName = Unused("__polars_lookup_first"), sizeName = Unused("__polars_lookup_size");
        IntoExprColumn[] keyColumns = [.. partitionColumns.Select(c => (IntoExprColumn)Polars.Col(c))];
        using var keyedLazy = keyed.Lazy();
        using var numbered = keyedLazy.WithRowIndex(rowName);
        using var withFirst = numbered.WithColumns(Polars.Col(rowName).First().Over(keyColumns).Alias(firstName));
        using var ordered = withFirst.Sort(firstName, maintainOrder: true);
        using var trimmed = ordered.Drop(rowName, firstName);
        var sorted = trimmed.Collect();
        using var sizes = sorted.GroupBy(keyColumns, maintainOrder: true).Agg(Polars.Len().Alias(sizeName));
        using var sizeColumn = sizes[sizeName];
        var groupSizes = sizeColumn.ToArray<uint>();

        // 6. The keys, read once: a composite key from its member columns, an entity's from its struct, a value as the rows'
        //    values are read.
        TKey[] keys = new TKey[groupSizes.Length];
        if (compositeMembers is not null)
        {
            using var keyDf = sizes.Select([.. compositeMembers.Select((m, i) => (IntoExprColumn)Polars.Col(tempKeyCols[i]).Alias(m.Name))]);
            using var cursor = DataFrameRowMapper<TKey>.CreateCursor(keyDf.Handle);
            // The row mapper folds an all-null row to a null object (outer-join semantics); a composite key is never null,
            // so such a row is the key whose members are all null.
            for (int i = 0; i < keys.Length; i++) keys[i] = cursor.ReadRow(i) ?? AllNullCompositeKey<TKey>(compositeMembers.Count);
        }
        else if (IsHeldEntity(typeof(TKey)))
        {
            // An entity key (`t => t.Customer`) is one struct column: read back as the element of an entity is, a missing
            // one null and a present one whose members are all null the entity.
            using var keyDf = sizes.Select([.. EntityFields<TKey>(Polars.Col(singleKeyCol ?? tempKeyCols[0])).Select(f => (IntoExprColumn)f.Expr.Alias(f.Name))]);
            using var cursor = DataFrameRowMapper<TKey>.CreateCursor(keyDf.Handle, NullFolding.All);
            for (int i = 0; i < keys.Length; i++) keys[i] = cursor.ReadRow(i);
        }
        else
        {
            using var keyDf = sizes.Select([Polars.Col(singleKeyCol ?? tempKeyCols[0])]);
            using var cursor = DataFrameRowMapper<TKey>.CreateCursor(keyDf.Handle);
            for (int i = 0; i < keys.Length; i++) keys[i] = cursor.ReadRow(i);
        }

        // 7. Groups in the order their keys first appear, each a run of the rows.
        var finalDf = elements is not null
            ? sorted.Select([.. elements.Select(e => (IntoExprColumn)Polars.Col(e.Temp).Alias(e.Name))])
            : tempKeyCols.Count > 0 ? sorted.Drop([.. tempKeyCols]) : sorted;
        if (!ReferenceEquals(finalDf, sorted)) sorted.Dispose();
        var folding = QueryCompiler.MaySelectMissing(source.Expression, elementSelector) ? NullFolding.All : NullFolding.Nested;
        var rows = new GroupedRows<TElement>(finalDf, folding);
        var groups = new List<PolarsGrouping<TKey, TElement>>(keys.Length);
        int offset = 0;
        for (int i = 0; i < keys.Length; i++)
        {
            int size = checked((int)groupSizes[i]);
            groups.Add(new PolarsGrouping<TKey, TElement>(keys[i], rows, offset, size));
            offset = checked(offset + size);
        }

        return new PolarsLookup<TKey, TElement>(groups, comparer);
    }

    /// <summary>
    /// An entity of the row (`t => t.Customer`) as columns: its members, and its null as the entity's absence
    /// (RowPresence), which its rows are read by.
    /// </summary>
    private static (Expr Expr, string Name)[] EntityFields<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(Expr entity) =>
        [.. ClrTypeHelper.GetModelProperties(typeof(T)).Select(p => (entity.Struct.Field(p.Name), p.Name)),
         (Polars.When(entity.IsNotNull()).Then(Polars.Lit(true)).Otherwise(Polars.LitNull()), RowPresence.Column)];

    /// <summary>
    /// A composite key (anonymous type, tuple, member initializer) all of whose members are null.
    /// </summary>
    private static TKey AllNullCompositeKey<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)] TKey>(int memberCount)
    {
        var type = typeof(TKey);
        var ctor = type.GetConstructors().FirstOrDefault(c => c.GetParameters().Length == memberCount);
        if (ctor is not null)
        {
            return (TKey)ctor.Invoke([.. ctor.GetParameters().Select(p => p.ParameterType.IsValueType ? Activator.CreateInstance(p.ParameterType) : null)]);
        }

        return (TKey)Activator.CreateInstance(type)!;
    }

    /// <summary>
    /// The members of a composite value (an anonymous type, a Tuple / ValueTuple, or a member initializer) with the
    /// names its type is read back by (tuple elements as Item1..ItemN), or null for any other expression.
    /// </summary>
    /// <summary>An element type held in one struct column of the rows: a class or record, not a value, text or collection.</summary>
    private static bool IsHeldEntity(Type t) =>
        !t.IsValueType && t != typeof(string) && !ClrTypeHelper.IsScalarType(t) && !typeof(System.Collections.IEnumerable).IsAssignableFrom(t)
        && ClrTypeHelper.GetModelProperties(t).Length > 0;

    private static List<(string Name, Expression Expr)>? TryCompositeKeyMembers(Expression body)
    {
        static bool IsTuple(Type t) =>
            t.IsGenericType && (t.FullName?.StartsWith("System.Tuple`", StringComparison.Ordinal) == true
                || t.FullName?.StartsWith("System.ValueTuple`", StringComparison.Ordinal) == true)
            && t.GetGenericArguments().Length <= 7;

        static List<(string, Expression)> Items(IReadOnlyList<Expression> args) =>
            [.. args.Select((a, i) => ($"Item{i + 1}", a))];

        return body switch
        {
            NewExpression ne when IsTuple(ne.Type) => Items(ne.Arguments),
            NewExpression { Members: { } members } ne when members.Count == ne.Arguments.Count => [.. members.Select((m, i) => (m.Name, ne.Arguments[i]))],
            // A record built by its constructor (`new Pair(x.K, x.T)`), whose members keep its arguments; not a value
            // (`new TimeOnly(h, m)`), which is one column.
            NewExpression { Members: null, Constructor: { } constructor } ne when ne.Arguments.Count > 0 && IsHeldEntity(ne.Type)
                            && QueryCompiler.TryConstructorMembers(constructor) is { } names && names.Length == ne.Arguments.Count
                            => [.. names.Select((name, i) => (name, ne.Arguments[i]))],
            MethodCallExpression mc when mc.Method.Name == "Create"
                            && (mc.Method.DeclaringType == typeof(Tuple) || mc.Method.DeclaringType == typeof(ValueTuple))
                            && IsTuple(mc.Type) => Items(mc.Arguments),
            MemberInitExpression mi when mi.NewExpression.Arguments.Count == 0
                            && mi.Bindings.All(b => b is MemberAssignment) => [.. mi.Bindings.Select(b => (b.Member.Name, ((MemberAssignment)b).Expression))],
            _ => null,
        };
    }
}
