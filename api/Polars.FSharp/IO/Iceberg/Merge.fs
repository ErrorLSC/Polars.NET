namespace Polars.FSharp

open System.Threading
open System.Threading.Tasks
open System.Collections.Generic
open Polars.NET.Core.Iceberg
open Polars.NET.Core.Merging

/// <summary>
/// Merges rows into an Apache Iceberg table, as SQL <c>MERGE INTO</c> (Spark with Iceberg 1.12): the clauses are
/// evaluated in the order they are added, and each row takes the first whose state and condition hold; a row no clause
/// takes stays as it is. Conditions and values see the table's columns as <c>ctx.TargetCol name</c> and the source's as
/// <c>ctx.SourceCol name</c>. With no clause, matched rows are updated to the source's and the others inserted.
/// <para>
/// A source row whose key is null matches nothing. With an update of matched rows, a table row matched by more than one
/// source row fails the merge. The table's <c>write.merge.mode</c> says how rows are changed: copy-on-write (the default)
/// or merge-on-read (new data files and position delete files). A merge that only inserts appends; one that changes
/// nothing commits nothing.
/// </para>
/// </summary>
type IcebergMergeBuilder internal (source: LazyFrame, keys: string array, table: unit -> LazyFrame,
                                   merge: LazyFrame -> string array -> IReadOnlyList<MergeClause> -> bool -> CancellationToken -> ValueTask<MergeRowCounts>) =
    let clauses = ResizeArray<MergeClauseKind * (MergeContext -> Expr) * SetterSpec option>()
    let always: MergeContext -> Expr = fun _ -> pl.lit true

    let add kind condition set (builder: IcebergMergeBuilder) =
        clauses.Add((kind, defaultArg condition always, set))
        builder

    /// <summary>
    /// Updates the matched table rows (that meet the condition): the columns the setters name, or (none) every table
    /// column, to the source's values (source columns the table lacks are passed over; a source lacking a table column is
    /// refused, as Spark's UPDATE SET *, unless the merge evolves: then it keeps its value).
    /// </summary>
    member this.WhenMatchedUpdate(?condition: MergeContext -> Expr, ?set: SetterSpec) = add MergeClauseKind.MatchedUpdate condition set this

    /// <summary>Deletes the matched table rows (that meet the condition).</summary>
    member this.WhenMatchedDelete(?condition: MergeContext -> Expr) = add MergeClauseKind.MatchedDelete condition None this

    /// <summary>
    /// Inserts the source rows no table row matches (that meet the condition): the columns the setters name (the
    /// others their write defaults, else null), or (none) the source row (its columns the table lacks passed over; a source
    /// lacking a table column is refused, as Spark's INSERT *, unless the merge evolves: then the column takes its write
    /// default, else null).
    /// </summary>
    member this.WhenNotMatchedInsert(?condition: MergeContext -> Expr, ?set: SetterSpec) = add MergeClauseKind.NotMatchedInsert condition set this

    /// <summary>
    /// Updates the table rows no source row matches (that meet the condition): the columns the setters name, from the
    /// table's columns only (those rows have no source row). Reads the whole table.
    /// </summary>
    member this.WhenNotMatchedBySourceUpdate(set: SetterSpec, ?condition: MergeContext -> Expr) =
        add MergeClauseKind.NotMatchedBySourceUpdate condition (Some set) this

    /// <summary>Deletes the table rows no source row matches (that meet the condition). Reads the whole table.</summary>
    member this.WhenNotMatchedBySourceDelete(?condition: MergeContext -> Expr) = add MergeClauseKind.NotMatchedBySourceDelete condition None this

    /// <summary>Runs the merge, as one snapshot of the table.</summary>
    /// <returns>The table rows its clauses inserted, updated and deleted.</returns>
    member this.Execute() : MergeCounts = this.ExecuteCore(false, CancellationToken.None).GetAwaiter().GetResult()

    /// <summary>Runs the merge, as one snapshot of the table, asynchronously.</summary>
    /// <param name="cancellationToken">Cancels the merge until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    member this.ExecuteAsync(?cancellationToken: CancellationToken) : Task<MergeCounts> =
        this.ExecuteCore(true, defaultArg cancellationToken CancellationToken.None)

    member internal _.ExecuteCore(async: bool, cancellationToken: CancellationToken) : Task<MergeCounts> =
      task {
        let ctx =
            { SourceCol = fun name -> pl.col (name + Polars.NET.Core.Merging.MergeJoin.SourceSuffix)
              TargetCol = pl.col
              TargetFrame = table () }

        let assignments (set: SetterSpec option) : IReadOnlyList<MergeAssignment> =
            match set with
            | None -> null
            | Some spec ->
                let map =
                    match spec with
                    | SetterSpec.Explicit m -> m
                    | SetterSpec.Dynamic f -> f ctx
                map |> Seq.map (fun kv -> MergeAssignment(kv.Key, kv.Value.CloneHandle())) |> ResizeArray :> IReadOnlyList<_>

        let made =
            clauses
            |> Seq.map (fun (kind, condition, set) -> new MergeClause(kind, (condition ctx).CloneHandle(), assignments set))
            |> ResizeArray

        let! counts = (merge source keys made async cancellationToken).ConfigureAwait(false)
        return MergeCounts.Of counts
      }

[<AutoOpen>]
module IcebergMergeExtensions =
    type LazyFrame with
        /// <summary>
        /// Starts a merge of these rows into the Apache Iceberg table at a path, by the merge keys (see
        /// IcebergMergeBuilder); Execute runs it.
        /// </summary>
        /// <param name="location">The table's directory (a local path or a cloud URL).</param>
        /// <param name="mergeKeys">The columns that identify a row, present in both these rows and the table.</param>
        /// <param name="canEvolve">Whether the merge evolves the table's schema (as Spark's MERGE WITH SCHEMA EVOLUTION): the source's
        /// columns a clause takes (every one for a clause of whole rows, an update or insert without assignments; else those a matched
        /// update's or an insert's assignments name) are added where the table lacks them and widened where they hold wider values,
        /// in the merge's commit, and assigned structs may lack fields (written with the field's write default, or null).</param>
        /// <param name="branch">The branch merged into (main when omitted): its snapshot read and the new one committed to it.</param>
        /// <param name="wapId">Stages the snapshot under this write-audit-publish id instead of committing it to the branch (Spark's spark.wap.id):
        /// no branch moves to it until Iceberg.PublishChanges publishes it; an id is used once. Omitted: committed to the branch.</param>
        /// <param name="cloudOptions">Options for cloud storage authentication.</param>
        member this.MergeIceberg(location: string, mergeKeys: seq<string>, ?canEvolve: bool, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : IcebergMergeBuilder =
            let keys = Seq.toArray mergeKeys
            if keys.Length = 0 then invalidArg (nameof mergeKeys) "A merge needs at least one key."
            IcebergMergeBuilder(this, keys, (fun () -> LazyFrame.ScanIceberg(location, ?reference = branch, ?cloudOptions = cloudOptions)),
                fun rows keys clauses async ct ->
                    IcebergKernelWrite.MergeAsync(location, rows.CloneHandle(), keys, clauses, defaultArg canEvolve false, CloudOptions.ToCloudArgs cloudOptions, async, ct,
                        Option.toObj branch, Option.toObj wapId))

    type DataFrame with
        /// <summary>Starts a merge of these rows into the Apache Iceberg table at a path (see LazyFrame.MergeIceberg).</summary>
        member this.MergeIceberg(location: string, mergeKeys: seq<string>, ?canEvolve: bool, ?branch: string, ?wapId: string, ?cloudOptions: CloudOptions) : IcebergMergeBuilder =
            this.Lazy().MergeIceberg(location, mergeKeys, ?canEvolve = canEvolve, ?branch = branch, ?wapId = wapId, ?cloudOptions = cloudOptions)
