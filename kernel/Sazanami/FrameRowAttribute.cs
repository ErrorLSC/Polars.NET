namespace Kaminari.Sazanami;

/// <summary>
/// Marks a record, class or struct whose rows are read and written by code generated at compile time, in place of code
/// built by reflection when the type is first used: the first use is faster, and the type works under Native AOT. The
/// columns, the data and the errors are the same either way.
/// </summary>
/// <remarks>Only the type of the rows is marked: the types of its members are followed.</remarks>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct, Inherited = false)]
public sealed class FrameRowAttribute : Attribute;
