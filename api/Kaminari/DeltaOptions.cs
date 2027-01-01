namespace Kaminari;

/// <summary>Which version of a Delta table a query reads. Without either, each run of the query reads the newest there is then.</summary>
public sealed record DeltaOptions
{
    /// <summary>The version to read, whatever was committed since.</summary>
    public long? Version { get; init; }

    /// <summary>A time: the last version committed at or before it is read. Not beside <see cref="Version"/>.</summary>
    public DateTimeOffset? AsOf { get; init; }
}
