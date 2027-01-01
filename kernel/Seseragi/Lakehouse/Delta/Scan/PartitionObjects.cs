using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;

namespace Kaminari.Seseragi.Lakehouse.Delta.Scan;

/// <summary>The partition values of a table's files as its log writes them, read by <see cref="PartitionText"/> and handed on as datasets take them (<see cref="Files.DatasetFile.PartitionValues"/>).</summary>
internal static class PartitionObjects
{
    private static readonly long MinMicros = (DateTime.MinValue - DateTime.UnixEpoch).Ticks / TimeSpan.TicksPerMicrosecond;
    private static readonly long MaxMicros = (DateTime.MaxValue - DateTime.UnixEpoch).Ticks / TimeSpan.TicksPerMicrosecond;

    /// <summary>A value as an object: a decimal as its text at the column's scale, others typed; null for null.</summary>
    /// <param name="text">What the log writes.</param>
    /// <param name="field">The partition column.</param>
    /// <param name="file">The file's path, for messages.</param>
    /// <exception cref="DeltaException">The text is no value of the column's type, or a time beyond .NET's years.</exception>
    public static object? Of(string? text, StructField field, string file)
    {
        PartitionValue value = PartitionText.Parse(text, field.Type, field.Name, file, DeltaSession.Zone, historicOffsets: true);
        return value.Kind switch
        {
            PartitionKind.Null => null,
            PartitionKind.Boolean => value.Boolean,
            PartitionKind.Integer => value.Integer,
            PartitionKind.Float => (float)value.Real,
            PartitionKind.Double => value.Real,
            PartitionKind.Decimal => value.ToText(),
            PartitionKind.Date when value.Integer >= -IsoTemporal.UnixEpochDayNumber && value.Integer <= DateOnly.MaxValue.DayNumber - IsoTemporal.UnixEpochDayNumber =>
                DateOnly.FromDayNumber(IsoTemporal.UnixEpochDayNumber + (int)value.Integer),
            PartitionKind.Timestamp or PartitionKind.TimestampNtz when value.Integer >= MinMicros && value.Integer <= MaxMicros =>
                DateTime.UnixEpoch.AddTicks(value.Integer * TimeSpan.TicksPerMicrosecond),
            PartitionKind.Date or PartitionKind.Timestamp or PartitionKind.TimestampNtz =>
                throw new DeltaException($"The partition value '{text}' of column '{field.Name}' lies outside the years 1 to 9999, the years partition columns are read in."),
            _ => value.Text,
        };
    }
}
