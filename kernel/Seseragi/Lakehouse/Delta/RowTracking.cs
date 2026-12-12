using System.Text.Json;
using Kaminari.Sazanami.Json;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// Row tracking (the <c>rowTracking</c> writer feature): every row has a stable row id and the version that last
/// changed it. A data file records the id of its first row (<c>baseRowId</c>) and the version that added it
/// (<c>defaultRowCommitVersion</c>); a row's id is <c>baseRowId</c> plus its position in the file, unless the file
/// materializes it in a hidden column, as rewritten files do. The highest id assigned is the
/// <c>rowIdHighWaterMark</c> of the <c>delta.rowTracking</c> domain.
/// </summary>
/// <remarks>
/// While the feature is supported, every new file gets fresh ids (the transaction assigns them when it commits,
/// see <see cref="AssignFresh"/>), unless <see cref="SuspendedKey"/> is on: then new files get none. Only once
/// <see cref="EnableKey"/> is on are ids stable: rewritten rows then keep theirs in the materialized columns. The two
/// properties exclude each other.
/// </remarks>
public static class RowTracking
{
    /// <summary>The writer feature.</summary>
    public const string Feature = "rowTracking";

    /// <summary>The table property that makes row ids stable (every file has its ids, rewrites keep them).</summary>
    public const string EnableKey = "delta.enableRowTracking";

    /// <summary>
    /// The table property that stops assigning row ids to new files (the first step of turning row tracking off);
    /// cannot be on together with <see cref="EnableKey"/>.
    /// </summary>
    public const string SuspendedKey = "delta.rowTrackingSuspended";

    /// <summary>The table property naming the hidden column of materialized row ids.</summary>
    public const string MaterializedRowIdKey = "delta.rowTracking.materializedRowIdColumnName";

    /// <summary>The table property naming the hidden column of materialized row commit versions.</summary>
    public const string MaterializedRowCommitVersionKey = "delta.rowTracking.materializedRowCommitVersionColumnName";

    /// <summary>The domain holding the row id high water mark.</summary>
    public const string Domain = "delta.rowTracking";

    /// <summary>Whether the protocol supports row tracking: new files must then get row ids.</summary>
    public static bool IsSupported(ProtocolAction protocol) =>
        TableFeatures.WriterFeaturesOf(protocol).Contains(Feature);

    /// <summary>Whether row ids are stable: the feature is supported and turned on.</summary>
    public static bool IsEnabled(ProtocolAction protocol, MetadataAction metadata) =>
        IsSupported(protocol) && TableFeatures.IsTrue(metadata.Configuration, EnableKey);

    /// <summary>Whether new files get no row ids although the feature is supported.</summary>
    /// <exception cref="DeltaProtocolException">Row tracking is both turned on and suspended.</exception>
    public static bool IsSuspended(MetadataAction metadata)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        bool suspended = TableFeatures.IsTrue(metadata.Configuration, SuspendedKey);
        if (suspended && TableFeatures.IsTrue(metadata.Configuration, EnableKey))
            throw new DeltaProtocolException(
                $"Illegal table state: the table properties {EnableKey} and {SuspendedKey} are both set to true. " +
                "Set either of them to false.");
        return suspended;
    }


    /// <summary>The names of the hidden columns of materialized row ids and commit versions, when the table names them.</summary>
    public static (string RowId, string CommitVersion)? MaterializedColumns(MetadataAction metadata)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        return metadata.Configuration.TryGetValue(MaterializedRowIdKey, out string? id)
            && metadata.Configuration.TryGetValue(MaterializedRowCommitVersionKey, out string? version)
            ? (id, version)
            : null;
    }

    /// <summary>
    /// The configuration with names for the materialized columns, as Spark gives them when the feature comes in
    /// (<c>_row-id-col-UUID</c>, <c>_row-commit-version-col-UUID</c>); names already set are kept.
    /// </summary>
    public static Dictionary<string, string> WithMaterializedColumnNames(IReadOnlyDictionary<string, string> configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        var result = new Dictionary<string, string>(configuration, StringComparer.Ordinal);
        result.TryAdd(MaterializedRowIdKey, $"_row-id-col-{Guid.NewGuid()}");
        result.TryAdd(MaterializedRowCommitVersionKey, $"_row-commit-version-col-{Guid.NewGuid()}");
        return result;
    }

    /// <summary>The row id high water mark of the domains of a table; null when no id was assigned yet.</summary>
    public static long? HighWaterMark(IReadOnlyDictionary<string, DomainMetadataAction> domains)
    {
        ArgumentNullException.ThrowIfNull(domains);
        return domains.TryGetValue(Domain, out DomainMetadataAction? domain) ? HighWaterMark(domain) : null;
    }

    private static readonly byte[][] MarkName = JsonFields.Names("rowIdHighWaterMark");

    /// <summary>The row id high water mark a <c>delta.rowTracking</c> domain action records; null when removed.</summary>
    /// <exception cref="DeltaProtocolException">The configuration is not the domain's JSON.</exception>
    public static long? HighWaterMark(DomainMetadataAction domain)
    {
        ArgumentNullException.ThrowIfNull(domain);
        if (domain.Removed) return null;
        try
        {
            return JsonFields.ReadText(domain.Configuration, static utf8 =>
            {
                Span<JsonSlot> f = stackalloc JsonSlot[1];
                JsonFields.Object(utf8, MarkName, f, "The domain");
                if (!f[0].IsPresent) return null;
                if (f[0].Type == JsonTokenType.Null) throw new FormatException("The mark is null.");
                return JsonFields.Int64(utf8, f[0], "rowIdHighWaterMark");
            });
        }
        catch (Exception e) when (e is JsonSyntaxException or FormatException)
        {
            throw new DeltaProtocolException($"The {Domain} domain holds '{domain.Configuration}', which is not a row id high water mark.");
        }
    }

    /// <summary>The domain action recording a high water mark, as Spark writes it.</summary>
    public static DomainMetadataAction DomainFor(long highWaterMark) => new()
    {
        Domain = Domain,
        Configuration = JsonText.Write(json =>
        {
            json.WriteStartObject();
            json.WriteNumber("rowIdHighWaterMark", highWaterMark);
            json.WriteString("domainName", Domain);
            json.WriteEndObject();
        }),
    };

    /// <summary>
    /// The actions with fresh row ids for every added file that has none: consecutive ranges after
    /// <paramref name="highWaterMark"/>, each file taking as many ids as it has rows; such files, and every added
    /// file without one, get <paramref name="version"/> as their default row commit version. Files that keep their
    /// ids (re-added with a deletion vector, restored) are left as they are.
    /// </summary>
    /// <param name="actions">The actions of a commit.</param>
    /// <param name="highWaterMark">The highest id assigned so far (null for none); advanced past the ids given.</param>
    /// <param name="version">The version being committed.</param>
    /// <returns>The actions, and whether any id was assigned.</returns>
    /// <exception cref="DeltaProtocolException">An added file without ids has no row count in its statistics.</exception>
    public static (List<DeltaAction> Actions, bool Assigned) AssignFresh(IEnumerable<DeltaAction> actions, ref long? highWaterMark, long version)
    {
        ArgumentNullException.ThrowIfNull(actions);
        List<DeltaAction> result = [];
        bool assigned = false;
        foreach (DeltaAction action in actions)
        {
            if (action is not AddAction add || (add.BaseRowId is not null && add.DefaultRowCommitVersion is not null))
            {
                result.Add(action);
                continue;
            }
            long? baseRowId = add.BaseRowId;
            if (baseRowId is null)
            {
                long rows = add.ParsedStats?.NumRecords
                    ?? throw new DeltaProtocolException($"The file {add.Path} has no row count in its statistics, which row tracking needs.");
                baseRowId = (highWaterMark ?? -1) + 1;
                if (rows > 0) highWaterMark = baseRowId + rows - 1;
                assigned = true;
            }
            result.Add(add.With(add.DataChange, baseRowId, add.DefaultRowCommitVersion ?? version));
        }
        return (result, assigned);
    }
}
