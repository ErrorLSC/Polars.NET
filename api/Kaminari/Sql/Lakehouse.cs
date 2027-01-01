using Kaminari.Inazuma.Lakehouse;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Concurrency;
using Microsoft.FSharp.Collections;
using Microsoft.FSharp.Core;

namespace Kaminari.Sql;

/// <summary>
/// Tables that lie together outside of the process, which the SQL of a catalog names behind the name the lakehouse is added under: nothing is registered one by one.
/// <code>
/// catalog.Add("lake", Lakehouse.Delta("/data/lake"));
/// catalog.Query("SELECT s.shop, sum(s.amount) FROM lake.sales s JOIN lake.gold.shops USING (shop) GROUP BY s.shop");
/// </code>
/// </summary>
/// <remarks>Each run reads the newest version of each table there is then, and one version of a table however often it is named. One lakehouse may be added to several catalogs and read by several threads.</remarks>
public sealed class Lakehouse : ITableCatalog
{
    private readonly DeltaDirectory _directory;

    private Lakehouse(DeltaDirectory directory) => _directory = directory;

    /// <summary>The Delta tables in a directory of this machine: <c>lake.sales</c> is the one in <c>sales</c>, <c>lake.gold.sales</c> the one in <c>gold/sales</c>; no deeper. Names are found in any case, where only one is meant.</summary>
    /// <param name="directory">The directory. Nothing in it is read before a table is asked for.</param>
    /// <exception cref="NotSupportedException">It is the address of an object store.</exception>
    public static Lakehouse Delta(string directory) => new(new DeltaDirectory(directory));

    /// <summary>The names of the tables there are now, as SQL has them behind the lakehouse's own: <c>sales</c>, <c>gold.sales</c>; a part with a dot in it stands in double quotes.</summary>
    /// <exception cref="DirectoryNotFoundException">There is no such directory.</exception>
    public IReadOnlyList<string> TableNames() => DualMode.Sync(TableNamesAsync(false, CancellationToken.None));

    /// <inheritdoc cref="TableNames"/>
    public Task<IReadOnlyList<string>> TableNamesAsync(CancellationToken cancellationToken = default) => TableNamesAsync(true, cancellationToken).AsTask();

    /// <exception cref="DirectoryNotFoundException">There is no such directory.</exception>
    internal void EnsureIsThere()
    {
        if (!Directory.Exists(_directory.Root)) throw new DirectoryNotFoundException($"There is no directory '{_directory.Root}' for the tables of a lakehouse.");
    }

    // (The file system of this machine lists a directory without waiting.)
    private ValueTask<IReadOnlyList<string>> TableNamesAsync(bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureIsThere();
        return new([.. DeltaDirectory.List(_directory.Root, folders: true).Select(Written)]);
    }

    private static string Written(string[] name) => string.Join('.', name.Select(static part => part.AsSpan().ContainsAny('.', '"') ? $"\"{part.Replace("\"", "\"\"")}\"" : part));

    FSharpOption<FSharpList<SqlTableColumn>>? ITableCatalog.ColumnsOf(FSharpList<SqlIdentifier> name) => null;

    bool ITableCatalog.Knows(string table) => _directory.Knows(table);

    async ValueTask<ILogicalTableSource> ITableCatalog.FindAsync(FSharpList<SqlIdentifier> name, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        string shown = SqlNameText.shown(name);
        SqlIdentifier[] parts = [.. name.Tail];
        if (parts.Length > 2) throw Unreadable($"{shown} has {name.Length} parts: a lakehouse has tables, and folders of tables, and nothing deeper", "A folder within a folder is a lakehouse of its own: catalog.Add(\"inner\", Lakehouse.Delta(\"lake/a/b\")).");
        string within = _directory.Root;
        foreach (SqlIdentifier part in parts.SkipLast(1)) within = DirectoryOf(within, part) ?? throw Unknown(_directory.Root, folders: true);
        if (DirectoryOf(within, parts[^1]) is not { } directory) throw Unknown(within, folders: parts.Length == 1);
        LakeTable table = _directory.Table(directory);
        // (Within a run the tables it reads are looked up by it, but one not known of is looked for here: what asks for the columns alone looks nothing up.)
        if (!TableAsk.IsUnderWay) await table.LookAsync(async, cancellationToken).ConfigureAwait(false);
        else if (TableAsk.Latest(table) is MissingTable)
        {
            table = _directory.Anew(directory, table);
            await table.LookAsync(async, cancellationToken).ConfigureAwait(false);
        }
        if (table.Known is not MissingTable) return table;
        if (parts.Length == 1 && DeltaDirectory.List(directory, folders: false) is [[var first], ..]) throw Unreadable($"{shown} is a folder of tables, no table", $"Name one of them: {shown}.{Written([first])}.");
        throw Unreadable($"Unknown table {shown}", "There is a directory of this name, without a Delta table in it.");

        string? DirectoryOf(string within, SqlIdentifier part)
        {
            // (Each name is looked for among those of the directory: no path leads out of it.)
            if (part.Text is "." or ".." || part.Text.AsSpan().ContainsAny('/', '\\')) throw Unreadable($"{part.Text} is a path, no name of a table", $"Folders are parts of the name: {name.Head.Text}.gold.sales.");
            string[] found = DeltaDirectory.Find(within, part.Text, part.Quoted);
            return found.Length < 2 ? found.FirstOrDefault()
                : throw Unreadable($"The name {part.Text} is ambiguous in {shown}: {string.Join(", ", found.Select(Path.GetFileName).Order(StringComparer.Ordinal))}", "Quote it to match one exactly.");
        }

        Exception Unknown(string within, bool folders)
        {
            string before = string.Join('.', name.Take(within == _directory.Root ? 1 : 2).Select(static p => p.Text)) + ".";
            string[] names = [.. DeltaDirectory.List(within, folders).Select(Written)];
            string written = shown[Math.Min(before.Length, shown.Length)..];
            return Unreadable($"Unknown table {shown}", SqlNames.suggest(written, ListModule.OfSeq(names))?.Value is { } near ? $"Did you mean {before}{near}?" : $"SHOW TABLES FROM {before[..^1]} lists those there are.");
        }
    }

    ValueTask<(string, string)[]> ITableCatalog.ListAsync(FSharpList<SqlIdentifier> name, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureIsThere();
        string within = _directory.Root;
        if (name.Length > 1)
        {
            within = (name.Length == 2 ? DeltaDirectory.Find(within, name.Tail.Head.Text, name.Tail.Head.Quoted) : []) switch
            {
                [var one] when DeltaDirectory.IsTable(one) => throw Unreadable($"{SqlNameText.shown(name)} is a table", $"DESCRIBE {SqlNameText.shown(name)} gives its columns."),
                [var one] => one,
                [] => throw Unreadable($"There is no folder {SqlNameText.shown(name)}", $"SHOW TABLES FROM {name.Head.Text} lists all tables there are."),
                _ => throw Unreadable($"The name {name.Tail.Head.Text} is ambiguous", "Quote it to match one exactly."),
            };
        }
        return new([.. DeltaDirectory.List(within, folders: name.Length == 1).Select(static n => (Written(n), "TABLE"))]);
    }

    private static SqlTableUnreadable Unreadable(string reason, string hint) => new(reason, FSharpOption<string>.Some(hint));
}
