using System.Diagnostics.CodeAnalysis;

namespace Kaminari.Sazanami.Marshalling;

/// <summary>
/// Code over types known only at run time: the one place that makes generic types for the assemblies that must not (Kaminari), which ask it where generated code told nothing of the types.
/// </summary>
internal static class GenericCode
{
    /// <summary>An object of <paramref name="definition"/> over <paramref name="types"/>, by its constructor without parameters.</summary>
    /// <exception cref="NotSupportedException">There is no dynamic code (Native AOT), and no code over a value type among them.</exception>
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "Over classes the code is shared, and there. Over value types it is where the compiler saw it used, or generated code asks for it (QueryTypes); elsewhere the runtime says what is missing.")]
    [UnconditionalSuppressMessage("Trimming", "IL2055", Justification = "The definitions ask nothing of their types.")]
    public static TBase New<TBase>([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)] Type definition, params Type[] types) =>
        (TBase)Activator.CreateInstance(definition.MakeGenericType(types))!;
}
