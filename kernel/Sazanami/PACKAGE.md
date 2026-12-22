# Kaminari.Sazanami

The shared infrastructure of the managed packages under [Polars.NET](https://www.nuget.org/packages/Polars.NET): native
memory buffers, Apache Arrow builders and kernels, encodings, compression codecs, text and JSON, Parquet variants,
geometries. Managed code only, no native library.

**You rarely install this package yourself.** It comes with `Polars.NET`, `Polars.FSharp` and
`Kaminari.Seseragi.Files`. Most of it is internal to those packages, and what is public follows their needs: it may
change between versions.

## Links

* Documentation: <https://errorlsc.github.io/Polars.NET>
* Source and issues: <https://github.com/ErrorLSC/Polars.NET>
