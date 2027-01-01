# Polars.NET.Core.Merging

What MERGE means independently of the table format: the clauses a merge takes, the rows it plans over (the join of
target and source, the clause each row takes), what is refused, the source columns schema evolution takes, and how
struct values are fitted to a table's struct types. The Delta merge (`Delta/DeltaKernelMerge.cs`) and
the Iceberg merge (`Iceberg/IcebergMerge.cs`) both build on it. Names are compared as given (ordinal): the Delta merge spells
the source's names as the table's before it calls in.

## Files

| File | What it holds |
|---|---|
| `MergeClauses.cs` | `MergeClauseKind`, `MergeAssignment`, `MergeClause` (a kind, a condition over target and suffixed source columns, assignments or whole rows) and the two of a merge given none (`Upsert`); `MergeEvolution`: the source columns a merge's clauses take (whole rows take every one, assignments those they name) and the refusal for whole rows that lack table columns. |
| `MergeJoin.cs` | `MergeJoin`: `SourceSuffix`; the full join of target and source rows on the keys with a marker per side (`Join`, `Matched`); the clause each joined row takes (`WithClause`, `ClauseColumn`, `Taking`, `InClauses`, `Indexes`); the clause refusals both formats share (`CheckClauses`); a target row matched more than once (`RepeatedMatch`, each format words and decides its own refusal); the keys' range over the source in the table's types (`KeyBounds`). |
| `MergeStructs.cs` | `MergeStructs`: engine types as trees (`Shape`); a source struct compared with the table's by field name at any depth, through lists and maps (`Compare`, `Difference`); a value fitted to the table's struct (`Fit`: fields matched by name, missing ones null or kept from the target, new ones added with evolution); a frame's column shapes and a value's (`Shapes`, `TypeOf`, `StructShape`). |
