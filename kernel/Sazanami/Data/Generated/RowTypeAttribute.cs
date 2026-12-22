using System.ComponentModel;

namespace Kaminari.Sazanami.Data.Generated;

/// <summary>
/// Marks a type parameter that is given the type of rows: under Native AOT the analyzer of <see cref="FrameRowAttribute"/>
/// asks for that mark on what a call gives it. Not for use in code of your own.
/// </summary>
[EditorBrowsable(EditorBrowsableState.Never)]
[AttributeUsage(AttributeTargets.GenericParameter)]
public sealed class RowTypeAttribute : Attribute;
