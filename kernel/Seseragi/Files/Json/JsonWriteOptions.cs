namespace Kaminari.Seseragi.Files.Json;

/// <summary>How <see cref="JsonWriter"/> writes JSON.</summary>
public sealed record JsonWriteOptions
{
    /// <summary>The layout: one object per line (the default) or one document (an array of objects).</summary>
    public JsonFormat Format { get; init; } = JsonFormat.Lines;

    /// <summary>
    /// The compression of the bytes written: <see cref="Files.Compression.Gzip"/>, <see cref="Files.Compression.Zstd"/> or
    /// <see cref="Files.Compression.None"/>. Null (the default): a file by its name's extension (<c>.gz</c> gzip,
    /// <c>.zst</c> Zstandard, any other none), every other output none. The rows are compressed in pieces side by side,
    /// each a gzip member or Zstandard frame of its own: one valid file that every reader decompresses whole. Text
    /// outputs (<see cref="TextWriter"/>, strings) take no compression.
    /// </summary>
    public ITextCompression? Compression { get; init; }

    /// <summary>
    /// How many pieces of rows are encoded (and compressed) at once, in all (batches the writer owns, on their way side by
    /// side, included): the physical cores by default (a second hardware thread per core slows this encoding down). The
    /// bytes written do not depend on it.
    /// </summary>
    public int MaxDegreeOfParallelism { get; init; } = Kaminari.Sazanami.Platform.CpuTopology.PhysicalCores;

    /// <summary>The bytes of encoded rows in flight at most (a piece of rows goes beyond alone; tests set less).</summary>
    internal long InFlightBytes { get; init; } = 256L << 20;

    /// <summary>The encoded bytes a piece of rows aims at (tests set less, to cut batches finely).</summary>
    internal int PieceBytes { get; init; } = 1 << 20;

    /// <summary>
    /// The pieces of rows encoded and not yet written, at most (0: eight times <see cref="MaxDegreeOfParallelism"/>, which
    /// keeps the threads busy while the output takes the pieces before; tests set less): the memory a write holds.
    /// </summary>
    internal int WindowPieces { get; init; }

    /// <summary>
    /// The threads shared with the other files of a dataset written side by side (set by the dataset's format): the
    /// caller's batches are encoded on those free, up to <see cref="MaxDegreeOfParallelism"/>.
    /// </summary>
    internal IO.Writing.EncodeBudget? Budget { get; init; }

    internal void Validate()
    {
        if (!Enum.IsDefined(Format)) throw new ArgumentOutOfRangeException(nameof(Format), Format, "Unknown JSON format.");
        if (MaxDegreeOfParallelism <= 0)
            throw new ArgumentOutOfRangeException(nameof(MaxDegreeOfParallelism), MaxDegreeOfParallelism, "The degree of parallelism must be positive.");
    }
}
