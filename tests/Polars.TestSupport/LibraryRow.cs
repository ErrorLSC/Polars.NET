namespace Polars.TestSupport;

/// <summary>A type of another assembly than the rows that hold it, whose private setter the compiler does not show to them.</summary>
public sealed class LibraryRow
{
    public int Id { get; set; }
    public int Secret { get; private set; } = 1;

    public static LibraryRow Of(int id, int secret) => new() { Id = id, Secret = secret };
}
