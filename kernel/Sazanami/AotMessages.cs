namespace Kaminari.Sazanami;

/// <summary>
/// Shared messages for <c>RequiresDynamicCode</c> / <c>RequiresUnreferencedCode</c> annotations,
/// so every entry point of a non-AOT feature reports the same reason.
/// </summary>
internal static class AotMessages
{
    /// <summary>Why the reflection of types without generated code is let be (AotSuppressions.cs).</summary>
    public const string Reflected =
        "Rows of a type without generated code are read and written by reflection. The type's own members are kept by the annotation of the entry point's type parameter, the types of its members and their generic code "
        + "by the code that uses them. Where they are not (Native AOT), the type is refused by name, asking for [FrameRow] (FrameRows.Unmarked); tests/Kaminari.Aot.Tests runs both.";

    /// <summary>JSON encoding of arbitrary objects (JsonNormalize default encoder).</summary>
    public const string JsonPocoFallback =
        "JSON-shaped values (dictionaries, lists, primitives, dates, JsonElement) are encoded without reflection, " +
        "but other objects (POCOs, enums, typed dictionaries, ...) fall back to reflection-based JsonSerializer. " +
        "Safe under trimming/Native AOT when the data holds only JSON-shaped values, or when a custom encoder is passed.";
}
