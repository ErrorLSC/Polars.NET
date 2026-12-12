# Kaminari.Seseragi.Lakehouse.Delta.Actions

The transaction log's actions: their model, the reader of the log's newline-delimited JSON, the conversion of a
Parquet checkpoint's rows into actions, the writer of commit lines, file statistics text, and deletion vectors.

## Which one to use

| You need | Use |
|---|---|
| The actions of a commit file, a JSON V2 checkpoint or a sidecar | `ActionParser.ParseFile` / `ParseFileAsync` (large files are cut at line ends and read side by side) |
| The actions of a Parquet checkpoint's batches | `CheckpointActions` (called by `Log/CheckpointReader`) |
| Actions written as commit lines | `ActionWriter` (`Write`, `WriteCommit`); `ActionWriter.JsonOptions` are the log's writer options |
| An add's statistics: row count, bounds, null counts | `AddAction.ParsedStats` (`FileStats`) |
| The rows a deletion vector removes | `DeletionVectorDescriptor` (from an add or remove) → `DeletionVector.Read` / `ReadAsync` |
| A deletion vector written | `DeletionVector` (built or unioned) → `WriteFile` / `WriteFileAsync`, or an inline descriptor |

## Files

| File | What it holds |
|---|---|
| `Actions.cs` | `DeltaAction` and its kinds: `ProtocolAction`, `MetadataAction`, `AddAction`, `RemoveAction`, `CdcAction`, `TxnAction`, `DomainMetadataAction`, `CommitInfoAction`, `SidecarAction`, `CheckpointMetadataAction`. `AddAction` keeps its statistics as UTF-8 and parses them when asked; `ToRemove` gives the remove Spark writes of it. |
| `ActionParser.cs` | The log's JSON read token by token into actions, only the fields an action has; partition maps shared between adds that hold the same values. |
| `CheckpointActions.cs` | Actions from a Parquet checkpoint's Arrow batches: columns resolved per batch, partition maps and statistics bytes shared. |
| `ParsedStatsText.cs` | A checkpoint's `add.stats_parsed` struct turned into the statistics JSON delta-spark writes (for checkpoints that hold only the struct). |
| `ActionValues.cs` | What the JSON and checkpoint readers share: their refusal of a missing field, numbers narrowed to 32 bits (refused when they do not fit), maps without null values. |
| `ActionWriter.cs` | Actions written as commit lines, to a buffer or a stream. |
| `JsonText.cs` | Small JSON texts kept inside the log's strings (operation parameters, field metadata). |
| `FileStats.cs` | A view of `add.stats` (`numRecords`, `tightBounds`, min, max and null count by column path); `WithLooseBounds` for a file that gains a deletion vector. |
| `DeletionVectorDescriptor.cs` | Where a deletion vector is (inline, a UUID-relative file, an absolute path): its unique id, file path, inline bytes (Z85 text, decoded by Sazanami's `Z85`). |
| `DeletionVector.cs` | A deletion vector as a `RoaringBitmap64`: read from its descriptor (checksum and cardinality checked), built, unioned, serialized, written to a file or inline; its bytes are Sazanami's `DeletionVectorBlocks` (shared with Iceberg). |
