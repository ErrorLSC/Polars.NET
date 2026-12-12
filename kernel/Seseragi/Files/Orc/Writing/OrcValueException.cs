namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// A value an ORC writer refuses to write, because no ORC reader would read it back as it was given (a time of day
/// finer than microseconds, a timestamp every reader reads a second late); the message names the column, the value
/// and the reason.
/// </summary>
internal sealed class OrcValueException(string message) : ArgumentException(message);
