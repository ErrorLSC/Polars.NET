# Kaminari.Seseragi.Lakehouse.Delta.Log

The files of `_delta_log` and how a version is rebuilt from them: file naming, the log segment of a version, Parquet
checkpoint reading, replay of actions into a table state, and commit times.

`Snapshot` (in the folder above) is the entry point: it finds a version's segment, reads its commits (through
`Actions/ActionParser`) and its checkpoint (through `CheckpointReader`, or `ActionParser` for a JSON one), and replays
them newest first.

## Files

| File | What it holds |
|---|---|
| `LogFile.cs` | `LogFile`, `LogFileKind`: a log file's name classified (commit, classic, multi-part or V2 checkpoint, compacted commits, checksum, `_last_checkpoint`); commit paths. |
| `LogSegment.cs` | The files that rebuild a version: the newest complete checkpoint at or before it and the commits after it, found with the `_last_checkpoint` hint, compacted commits and, for a catalog-managed table, the catalog's log. |
| `CheckpointReader.cs` | A Parquet checkpoint (classic, a part, a V2 top level or sidecar) read with only the columns asked for (`CheckpointContent`); batches decoded on the caller's thread and turned into actions side by side. |
| `LogReplay.cs` | Actions applied newest first into the active files, tombstones, protocol, metadata, app transactions and domains. |
| `CommitTimeline.cs` | The time of each commit (file times made increasing, or in-commit timestamps once enabled) and the version at a time; for time travel, history and the change feed. |
