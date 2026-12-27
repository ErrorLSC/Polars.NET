# Kaminari.Sazanami

The shared infrastructure of the Kaminari projects: native memory buffers, Apache Arrow builders and kernels, encodings,
compression codecs, text and JSON, Parquet variants, geometries. Managed code only, no native library, and no engine:
nothing in it depends on Polars.

Everything above it is built on it: the file readers and writers of
[Kaminari.Seseragi.Files](https://www.nuget.org/packages/Kaminari.Seseragi.Files), the query compiler
[Kaminari.Samidare](https://www.nuget.org/packages/Kaminari.Samidare), [Polars.NET](https://www.nuget.org/packages/Polars.NET)
(`Polars.NET` for C#, `Polars.FSharp` for F#), and Kaminari's own engine, written in C# and not yet released.

**You rarely install this package yourself.** It comes with the packages above. Most of it is internal to them, and
what is public follows their needs: it may change between versions.

## Links

* Documentation: <https://errorlsc.github.io/Polars.NET>
* Source and issues: <https://github.com/ErrorLSC/Polars.NET>
