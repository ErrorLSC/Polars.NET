// What the compiler needs for the syntax used here, which netstandard2.0 lacks.

namespace System.Runtime.CompilerServices
{
    /// <summary>For records and init-only properties.</summary>
    internal static class IsExternalInit;
}

namespace System
{
    /// <summary>For list patterns.</summary>
    internal readonly struct Index(int value, bool fromEnd = false)
    {
        public int GetOffset(int length) => fromEnd ? length - value : value;
    }
}
