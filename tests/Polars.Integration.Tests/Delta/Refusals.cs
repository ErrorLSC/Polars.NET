using Kaminari.Seseragi.Lakehouse.Delta;

namespace Polars.Integration.Tests;

/// <summary>Refusals of a Delta operation, as Delta refuses it: a <see cref="DeltaException"/> of some kind (thrown as it is).</summary>
internal static class Refusals
{
    public static DeltaException Of(Action action) => Assert.ThrowsAny<DeltaException>(action);
}
