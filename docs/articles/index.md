# Documentation & Guides

Welcome to the Polars.NET documentation and user guides. Here you will find quickstarts, idiom patterns, LINQ guides, and ecosystem interop references.

## Getting Started
- [Introduction](/articles/intro) - Core architecture, Lazy vs Eager evaluation, and streaming engine.
- [Quick Start](/articles/quickstart) - Installing packages and writing your first DataFrame queries.

## Core Concepts
- [Expressions & Computations](/articles/expressions) - Vectorized SIMD model, arithmetic & logic, column selectors, when/then branching, window functions (`Over`), and AST introspection.
- [LazyFrame & Query Optimization](/articles/lazy) - Deferred execution graph, Predicate & Projection pushdown, streaming execution, and async streaming batches.
- [Time Series & Advanced Analytics](/articles/timeseries) - Temporal data types, `Expr.Dt` calendar operations, timezone conversions, dynamic rolling windows, and null interpolation.

## Storage & Lakehouse
- [Delta Lake & ACID Storage](/articles/delta) - ACID transactions, Time Travel, metadata audit logs, Z-Order file compaction, CDC streaming, and ordered SQL MERGE.
- [Delta Lake: Advanced Table Features](/articles/delta-advanced) - Identity columns, row tracking, liquid clustering, and renaming, dropping and widening columns.
- [Delta Lake: Compatibility & Known Limitations](/articles/delta-limitations) - Supported table features, what cannot be written yet, and deliberate differences from Spark.
- [Apache Iceberg Tables](/articles/iceberg) - Managed Iceberg reads (v1 to v3, deletes, pruning) and writes (v2 and v3: appends, overwrites, deletes, updates and merges, copy-on-write or merge-on-read with deletion vectors; row lineage), schema and partition evolution, branches and tags (writes to a branch, fast-forwards, rollbacks), write-audit-publish and cherry-picks, table maintenance (snapshot expiry, orphan files, compaction, manifest rewrites), time travel, snapshots, and REST catalogs.

## Language Guides & Idioms
- [C# Idioms & Best Practices](/articles/csharp-idioms) - Fluent method chaining, collection expressions, schema mapping, and memory safety.
- [F# Idioms & Best Practices](/articles/fsharp-idioms) - Pipeline combinators, anonymous record queries, and typed projections.
- [LINQ & Query Expressions](/articles/linq) - Execution tiers, managed UDF pushdown, query settings, the IR optimizer, and F# `query { ... }` computation expressions.
- [LINQ: Supported .NET Members](/articles/linq-methods) - The strings, numbers, dates, lists and group operations that run in the engine, by topic, and what does not.
- [LINQ Semantics Contract](/articles/linq-semantics) - The normative rules for nulls, NaN, arithmetic, strings, ordering and joins that every query plan follows.

## Example Application
- [QMS](https://github.com/ErrorLSC/QMS) - A supply planning system whose core queries are all LINQ: an Apache Iceberg lake and SQLite, ASP.NET Core Minimal APIs, and a Blazor frontend.

## Interoperability & Platform
- [Ecosystem & Native Interop](/articles/interop) - Native runtime package distribution, Arrow C Data Interface, ADBC, ADO.NET, ML.NET DataView, and Tensors.

