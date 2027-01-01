using System.Globalization;
using Kaminari.Inazuma.Lakehouse;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Engine;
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

    private readonly bool _canWrite;

    private Lakehouse(DeltaDirectory directory, bool canWrite) => (_directory, _canWrite) = (directory, canWrite);

    /// <summary>The Delta tables in a directory of this machine: <c>lake.sales</c> is the one in <c>sales</c>, <c>lake.gold.sales</c> the one in <c>gold/sales</c>; no deeper. Names are found in any case, where only one is meant.</summary>
    /// <param name="directory">The directory. Nothing in it is read before a table is asked for.</param>
    /// <param name="canWrite">
    /// Whether the text of a statement may make and change tables in it: <c>CREATE TABLE lake.daily (...) PARTITIONED BY (day)</c>, <c>CREATE TABLE lake.daily AS SELECT ...</c>, <c>INSERT INTO lake.daily</c>, <c>UPDATE</c>, <c>DELETE</c>, <c>TRUNCATE</c>, <c>MERGE INTO</c> and <c>ALTER TABLE</c>,
    /// and keep them: <c>OPTIMIZE lake.daily</c> puts small files together, <c>VACUUM lake.daily</c> deletes those no version has that the table keeps, <c>RESTORE TABLE lake.daily TO VERSION AS OF 3</c> brings one back.
    /// Each statement is one version of the table, there whole or not at all, for all who read the directory. False unless said: whoever writes the text then only reads.
    /// </param>
    /// <exception cref="NotSupportedException">It is the address of an object store.</exception>
    public static Lakehouse Delta(string directory, bool canWrite = false) => new(new DeltaDirectory(directory), canWrite);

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

    // (Of a table that was looked up, as whoever asks has read it.)
    FSharpOption<FSharpList<SqlTableColumn>>? ITableCatalog.ColumnsOf(FSharpList<SqlIdentifier> name)
    {
        if (Read(name) is not { } table) return null;
        try
        {
            return FSharpOption<FSharpList<SqlTableColumn>>.Some(ListModule.OfArray(table.Columns()));
        }
        catch (DeltaException)
        {
            return null; // a default that is not understood: the table is read all the same
        }
    }

    // (What a reader and a writer must know is told as Spark does, among the properties.)
    FSharpOption<(string, string)[]>? ITableCatalog.PropertiesOf(FSharpList<SqlIdentifier> name)
    {
        if (Read(name)?.Snapshot is not { } table) return null;
        (string, string)[] all =
        [
            .. table.Metadata.Configuration.Select(static p => (p.Key, p.Value)),
            .. (table.Protocol.ReaderFeatures ?? []).Union(table.Protocol.WriterFeatures ?? []).Select(static f => ("delta.feature." + f, "supported")),
            ("delta.minReaderVersion", table.Protocol.MinReaderVersion.ToString(CultureInfo.InvariantCulture)),
            ("delta.minWriterVersion", table.Protocol.MinWriterVersion.ToString(CultureInfo.InvariantCulture)),
        ];
        return FSharpOption<(string, string)[]>.Some([.. all.OrderBy(static p => p.Item1, StringComparer.Ordinal)]);
    }

    private DeltaTarget? Read(FSharpList<SqlIdentifier> name) =>
        DirectoryOf(name, isNew: false) is { } directory && TableAsk.Latest(_directory.Table(directory)) is DeltaBatchSource table ? new(directory, table.Snapshot) : null;

    bool ITableCatalog.Knows(string table) => _directory.Knows(table);

    async ValueTask<ILogicalTableSource> ITableCatalog.FindAsync(SqlTableRead read, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        FSharpList<SqlIdentifier> name = read.Name;
        string shown = SqlNameText.shown(name);
        if (DirectoryOf(name, isNew: false) is not { } directory) throw Unknown(name);
        if (read.Version?.Value is { } version)
        {
            // (Kept by the statement that reads it, and not among the tables as they are now.)
            try
            {
                return await DeltaUpkeep.OpenAsync(directory, shown, version, async, cancellationToken).ConfigureAwait(false);
            }
            catch (DeltaTableNotFoundException)
            {
                throw Unknown(name);
            }
        }
        LakeTable table = await LookedAsync(directory, async, cancellationToken).ConfigureAwait(false);
        if (table.Known is not MissingTable) return table;
        if (name.Length == 2 && DeltaDirectory.List(directory, folders: false) is [[var first], ..]) throw Unreadable($"{shown} is a folder of tables, no table", $"Name one of them: {shown}.{Written([first])}.");
        throw Unreadable($"Unknown table {shown}", "There is a directory of this name, without a Delta table in it.");
    }

    async ValueTask<ILogicalTableSource> ITableCatalog.TellAsync(FSharpList<SqlIdentifier> name, SqlTold told, bool async, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (DirectoryOf(name, isNew: false) is not { } directory) throw Unknown(name);
        try
        {
            if (told is SqlTold.History history) return await DeltaHistory.ReadAsync(directory, history.limit?.Value, async, cancellationToken).ConfigureAwait(false);
            Snapshot table = await Snapshot.LoadAsync(new LocalFileSystem(directory), null, async, cancellationToken).ConfigureAwait(false);
            IReadOnlyList<string> files = await DeltaUpkeep.VacuumAsync(directory, table, SqlNameText.shown(name), ((SqlTold.Unused)told).hours?.Value, tells: true, async, cancellationToken).ConfigureAwait(false);
            return SqlCatalog.Told(["path"], [.. files.Select(static f => (string?[])[f])]);
        }
        catch (DeltaTableNotFoundException)
        {
            throw Unknown(name);
        }
    }

    /// <summary>The table that a statement makes or changes, as it is now.</summary>
    /// <param name="name">Its name, the lakehouse's first.</param>
    /// <param name="creates">Whether the statement makes it: there need be none.</param>
    /// <param name="mayBeMissing">Whether nothing is done where there is none.</param>
    /// <param name="async">Whether the log is waited for without a thread.</param>
    /// <param name="cancellationToken">Ends it.</param>
    /// <exception cref="SqlTableUnreadable">It cannot be changed, or is not there.</exception>
    internal async ValueTask<SqlOutsideTarget> TargetAsync(FSharpList<SqlIdentifier> name, bool creates, bool mayBeMissing, bool async, CancellationToken cancellationToken)
    {
        string shown = SqlNameText.shown(name);
        if (!_canWrite)
            throw Unreadable($"{name.Head.Text} was added to be read alone", $"The program says otherwise, where whoever writes the text may change the tables for all who read them: catalog.Add(\"{name.Head.Text}\", Lakehouse.Delta(directory, canWrite: true)).");
        string? directory = DirectoryOf(name, isNew: creates);
        if (directory is null) return mayBeMissing ? Missing() : throw Unknown(name);
        ILogicalTableSource known = MissingTable.Instance;
        if (Directory.Exists(directory))
        {
            LakeTable table = await LookedAsync(directory, async, cancellationToken).ConfigureAwait(false);
            known = TableAsk.Latest(table);
        }
        if (known is DeltaBatchSource found)
        {
            DeltaTarget target = new(directory, found.Snapshot);
            return new(shown, FSharpOption<FSharpList<SqlTableColumn>>.Some(creates ? ListModule.Empty<SqlTableColumn>() : ListModule.OfArray(target.Columns())), () => target.Rows(shown), target);
        }
        if (!creates) return mayBeMissing ? Missing() : throw Unknown(name);
        if (Directory.Exists(directory) && Directory.EnumerateFileSystemEntries(directory).Any())
            throw Unreadable($"There is a directory {shown} with files in it, and no Delta table", "A table is made in a directory of its own: give it another name, or move the files away.");
        if (name.Length == 3 && DeltaDirectory.IsTable(Path.GetDirectoryName(directory)!)) throw Unreadable($"{name.Head.Text}.{name.Tail.Head.Text} is a table, no folder of tables", "Give the folder another name.");
        return new(shown, null, null, new DeltaTarget(directory, null));

        SqlOutsideTarget Missing() => new(shown, null, null, null);
    }

    // (Within a run the tables it reads are looked up by it, but one not known of is looked for here: what asks for the columns alone looks nothing up.)
    private async ValueTask<LakeTable> LookedAsync(string directory, bool async, CancellationToken cancellationToken)
    {
        LakeTable table = _directory.Table(directory);
        if (!TableAsk.IsUnderWay) await table.LookAsync(async, cancellationToken).ConfigureAwait(false);
        else if (TableAsk.Latest(table) is MissingTable)
        {
            table = _directory.Anew(directory, table);
            await table.LookAsync(async, cancellationToken).ConfigureAwait(false);
        }
        return table;
    }

    // The directory a name means; null where there is none, or with `isNew` the one it would have.
    private string? DirectoryOf(FSharpList<SqlIdentifier> name, bool isNew)
    {
        string shown = SqlNameText.shown(name);
        SqlIdentifier[] parts = [.. name.Tail];
        if (parts.Length > 2) throw Unreadable($"{shown} has {name.Length} parts: a lakehouse has tables, and folders of tables, and nothing deeper", "A folder within a folder is a lakehouse of its own: catalog.Add(\"inner\", Lakehouse.Delta(\"lake/a/b\")).");
        string within = _directory.Root;
        foreach (SqlIdentifier part in parts)
        {
            // (Each name is looked for among those of the directory: no path leads out of it.)
            if (part.Text is "." or ".." || part.Text.AsSpan().ContainsAny('/', '\\')) throw Unreadable($"{part.Text} is a path, no name of a table", $"Folders are parts of the name: {name.Head.Text}.gold.sales.");
            string[] found = Directory.Exists(within) ? DeltaDirectory.Find(within, part.Text, part.Quoted) : [];
            if (found.Length > 1) throw Unreadable($"The name {part.Text} is ambiguous in {shown}: {string.Join(", ", found.Select(Path.GetFileName).Order(StringComparer.Ordinal))}", "Quote it to match one exactly.");
            if (found.Length == 0 && !isNew) return null;
            if (found.Length == 0 && (part.Text[0] is '_' or '.' || part.Text.AsSpan().ContainsAny(Path.GetInvalidFileNameChars())))
                throw Unreadable($"{part.Text} is no name for a table of a lakehouse", "It is that of a directory: other engines pass over those that begin with _ or a dot.");
            within = found.Length == 1 ? found[0] : Path.Combine(within, part.Text);
        }
        return within;
    }

    private SqlTableUnreadable Unknown(FSharpList<SqlIdentifier> name)
    {
        // (Names are told of the folder, where there is one.)
        string within = _directory.Root, before = name.Head.Text + ".";
        bool isInFolder = name.Length == 3 && DeltaDirectory.Find(within, name.Tail.Head.Text, name.Tail.Head.Quoted) is [_];
        if (isInFolder) (within, before) = (DeltaDirectory.Find(within, name.Tail.Head.Text, name.Tail.Head.Quoted)[0], before + name.Tail.Head.Text + ".");
        string[] names = [.. DeltaDirectory.List(within, folders: !isInFolder).Select(Written)];
        string shown = SqlNameText.shown(name);
        return Unreadable($"Unknown table {shown}", SqlNames.suggest(shown[before.Length..], ListModule.OfSeq(names))?.Value is { } near ? $"Did you mean {before}{near}?" : $"SHOW TABLES FROM {before[..^1]} lists those there are.");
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
