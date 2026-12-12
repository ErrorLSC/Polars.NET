namespace Kaminari.Seseragi.Lakehouse.Catalog;

/// <summary>
/// Which of the credentials a catalog vends with their location prefixes serve a location (Iceberg REST's
/// <c>storage-credentials</c>, Unity's Delta API's): of those whose prefix it starts with, the longest prefix's, the
/// first of equals, as both specifications ask.
/// </summary>
internal static class CredentialPrefixes
{
    /// <summary>Whether a credential of <paramref name="prefix"/> serves <paramref name="location"/> better than the best so far (its prefix <paramref name="bestLength"/> long; -1 for none).</summary>
    public static bool Better(string location, string prefix, int bestLength) =>
        prefix.Length > bestLength && location.StartsWith(prefix, StringComparison.Ordinal);
}
