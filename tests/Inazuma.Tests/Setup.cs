using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;

// Every native buffer the tests make must be released: checked once all tests ran (see LeakCheckFramework).
[assembly: TestFramework("Polars.TestSupport.LeakCheckFramework", "Polars.TestSupport")]

namespace Inazuma.Tests;

internal static class Setup
{
    /// <summary>
    /// Native blocks come filled with 0xCC in these tests: code counting on zeroed memory fails here. Sorts of some hundred rows lay them out side by side, as those of many do.
    /// </summary>
    [ModuleInitializer]
    internal static void Init()
    {
        NativeMemoryPool.Poison = true;
        InterleavedRows.LeastBytes = 4096;
    }
}
