namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>Process-wide settings of the Delta kernel, as a Spark session holds them.</summary>
public static class DeltaSession
{
    /// <summary>The zone by its name and as resolved, set together (an operation reads both at once).</summary>
    private sealed record Setting(string Name, TimeZoneInfo Zone);

    private static volatile Setting s_timeZone = new("UTC", TimeZoneInfo.Utc);

    /// <summary>
    /// The session time zone (Spark's <c>spark.sql.session.timeZone</c>): the zone the SQL expressions of CHECK
    /// constraints, generated columns and column defaults read instants in (<c>CAST(ts AS DATE)</c>, <c>hour(ts)</c>,
    /// <c>current_date()</c>), and the zone timestamp partition values and statistics written without one are read in
    /// (older Delta writers and Spark's CONVERT TO DELTA write them in the writer's session time zone, which the log
    /// does not record). An IANA name; UTC by default. Each operation reads it once, when it starts.
    /// </summary>
    /// <exception cref="ArgumentException">The name is not an IANA time zone this machine knows.</exception>
    public static string TimeZone
    {
        get => s_timeZone.Name;
        set
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(value);
            if (value == "UTC")
            {
                s_timeZone = new Setting(value, TimeZoneInfo.Utc);
                return;
            }
            if (!TimeZoneInfo.TryFindSystemTimeZoneById(value, out TimeZoneInfo? zone) || !zone.HasIanaId)
                throw new ArgumentException($"Unknown time zone '{value}': give an IANA name such as UTC or America/Los_Angeles.", nameof(value));
            s_timeZone = new Setting(value, zone);
        }
    }

    /// <summary>The session time zone as resolved (see <see cref="TimeZone"/>).</summary>
    internal static TimeZoneInfo Zone => s_timeZone.Zone;
}
