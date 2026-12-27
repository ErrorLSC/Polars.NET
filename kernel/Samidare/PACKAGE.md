# Kaminari.Samidare

The query compiler of the Kaminari projects. It translates LINQ expression trees and SQL into one logical plan and
optimizes it, and knows nothing of what runs the plan: engines plug in behind it as backends. Managed code only, no
native library.

It has more than one user:

* [Polars.NET](https://www.nuget.org/packages/Polars.NET) runs its plans on the Polars engine: the LINQ queries of
  `Polars.NET` (C#) and `Polars.FSharp` (F#).
* [Kaminari.Seseragi.Files](https://www.nuget.org/packages/Kaminari.Seseragi.Files), the managed readers and writers of
  data files, takes its expressions as filters, to skip and filter rows as it reads.
* Kaminari's own engine, written in C# and not yet released, runs its plans without Polars.

**You rarely install this package yourself.** It comes with the packages above. Its public types serve them and may
change between versions.

## Links

* Documentation: <https://errorlsc.github.io/Polars.NET>
* Source and issues: <https://github.com/ErrorLSC/Polars.NET>
