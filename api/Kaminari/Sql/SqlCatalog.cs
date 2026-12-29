using System.ComponentModel;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Marshalling;
using Kernel = Kaminari.Samidare.Sql;

namespace Kaminari.Sql;

/// <summary>
/// The tables SQL queries read, by name: files, rows in memory, LINQ queries and other SQL queries, all run by the managed engine.
/// <code>
/// SqlCatalog catalog = new();
/// catalog.Add("sales", Query.ScanParquet("sales/*.parquet"));
/// List&lt;ShopTotal&gt; totals = catalog.Query("SELECT shop, sum(amount) AS total FROM sales WHERE day >= @from GROUP BY shop", ("from", day)).ToList&lt;ShopTotal&gt;();
/// </code>
/// </summary>
/// <remarks>
/// A query added with steps is a view: its steps and those of the query that reads it are planned as one, and it runs as they do. An order its rows were given counts for its own limit alone:
/// which order a query's rows come in its own <c>ORDER BY</c> says. A catalog may be read by several threads, and changed by one while no other uses it.
/// </remarks>
public sealed class SqlCatalog
{
    private readonly Kernel.SqlCatalog _tables = new();
    private readonly HashSet<string> _names = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Adds files (<c>Query.ScanParquet(path)</c>) or a SQL query (<see cref="Query"/>) as a table.</summary>
    /// <param name="name">The table's name, found in any case.</param>
    /// <param name="query">Its rows.</param>
    /// <exception cref="ArgumentException">There is a table of this name.</exception>
    public void Add(string name, Query query)
    {
        ArgumentNullException.ThrowIfNull(query);
        Add(name, query.Table);
    }

    /// <summary>Adds rows of a type as a table: files (<c>Query.ScanCsv&lt;Sale&gt;(path)</c>), rows in memory (<c>Query.ScanRows(list)</c>), either with the steps of a LINQ query. Its columns are the members of <typeparamref name="T"/>; of a type that is one value, one named <c>value</c>.</summary>
    /// <param name="name">The table's name, found in any case.</param>
    /// <param name="query">Its rows.</param>
    /// <exception cref="ArgumentException">There is a table of this name, or the query is another provider's (<c>list.AsQueryable()</c>).</exception>
    /// <exception cref="NotSupportedException">The query is not the engine's as a whole.</exception>
    public void Add<T>(string name, IQueryable<T> query)
    {
        ArgumentNullException.ThrowIfNull(query);
        if (query is not Query<T> own) throw new ArgumentException($"The query is a {ClrTypeHelper.NameOf(query.GetType())}, which the engine cannot take in: read its rows, and give them with Query.ScanRows(rows).", nameof(query));
        Add(name, own.AsTable());
    }

    /// <summary>Not to be called: a table is a query, <c>Query.ScanParquet(path)</c> for files.</summary>
    [Obsolete(TextIsNoTable, error: true), EditorBrowsable(EditorBrowsableState.Never)]
    public void Add(string name, string path) => throw new NotSupportedException(TextIsNoTable);

    private const string TextIsNoTable = "A text is no table. Files are read by their format: catalog.Add(name, Query.ScanParquet(path)), ScanCsv(path), ScanJson(path), ... A view is a query of the catalog: catalog.Add(name, catalog.Query(sql)).";

    private void Add(string name, ILogicalTableSource table)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        if (!_names.Add(name)) throw new ArgumentException($"The catalog has a table '{name}' (case does not tell names apart). Remove it first to put another in its place.", nameof(name));
        _tables.Register(name, table);
    }

    /// <summary>Removes a table. Queries made before keep it.</summary>
    /// <returns>Whether there was one.</returns>
    public bool Remove(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        return _names.Remove(name) && _tables.Unregister(name);
    }

    /// <summary>
    /// A query written in SQL over the tables there are now. The text is read and its names and types are resolved here; the rows are read each time it runs (<c>ToList&lt;T&gt;()</c>, <c>ToDataReader()</c>).
    /// </summary>
    /// <param name="sql">One query (<c>SELECT</c>, <c>WITH</c>), without statements that change anything.</param>
    /// <param name="parameters">
    /// The values of the <c>@name</c>s in the text: <c>("from", day)</c>. Numbers, texts, booleans, dates, times, lengths of time and nulls; many values are a table
    /// (<c>catalog.Add("ids", Query.ScanRows(ids))</c>, then <c>id IN (SELECT value FROM ids)</c>). (<c>&lt;@</c> with a name right behind it is less than a parameter; the operator that asks whether a list holds another has a space behind it.)
    /// </param>
    /// <exception cref="Kaminari.Samidare.Sql.SqlException">The text is not a query over these tables, or names a parameter not given: the message shows the place.</exception>
    /// <exception cref="ArgumentException">A parameter is not in the text, given twice, or of a type SQL has no value of.</exception>
    public Query Query(string sql, params ReadOnlySpan<(string Name, object? Value)> parameters)
    {
        ArgumentNullException.ThrowIfNull(sql);
        return new(SqlFrontend.Table(_tables, EngineBackend.Instance, sql, parameters.ToArray()!));
    }
}
