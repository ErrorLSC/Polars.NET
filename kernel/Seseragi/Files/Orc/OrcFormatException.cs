namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// The data is not a valid ORC file (a damaged or truncated file), or holds what this reader refuses (a version or
/// feature it does not read, a value its Arrow type cannot hold exactly); the message names the reason.
/// </summary>
public sealed class OrcFormatException(string message, Exception? inner = null) : FormatException(message, inner);
