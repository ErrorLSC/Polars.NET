namespace Polars.FSharp

open System.Threading
open System.Threading.Tasks
open System
open Polars.NET.Core.Wrappers

[<AutoOpen>]
module DeltaRead =
    type LazyFrame with
        /// <summary>
        /// Create a LazyFrame by scanning a Delta Lake table.
        /// </summary>
        /// <param name="path">Path to the Delta Lake table (folder containing _delta_log).</param>
        /// <param name="version">The version of the table to read (e.g., 0L, 1L); the latest when omitted. Not together with <paramref name="asOf"/>.</param>
        /// <param name="asOf">Read the latest version committed at or before this time. Not together with <paramref name="version"/>.</param>
        /// <param name="schema">Return these columns of the table, cast to these types; a column the table does not have is an error.</param>
        /// <param name="rowIdColumn">Adds each row's row id (Int64) under this name: stable across updates, merges and optimize (Spark's <c>_metadata.row_id</c>). The table must have row tracking on (<c>delta.enableRowTracking</c>).</param>
        /// <param name="rowCommitVersionColumn">Adds the version that last changed each row (Int64) under this name (Spark's <c>_metadata.row_commit_version</c>). The table must have row tracking on.</param>
        /// <param name="variantAsJson">Reads variant columns (at any depth) as JSON text, as Spark's <c>to_json</c> renders them, instead of as stored (a struct of the <c>value</c> and <c>metadata</c> binaries). Timestamps in variants are rendered in UTC.</param>
        /// <returns>A new LazyFrame.</returns>
        static member ScanDelta(path: string, ?version: int64, ?asOf: DateTimeOffset, ?nRows: uint64, ?parallelStrategy: ParallelStrategy,
            ?lowMemory: bool, ?useStatistics: bool, ?rechunk: bool, ?cache: bool, ?rowIndexName: string, ?rowIndexOffset: uint32,
            ?includePathColumn: string, ?schema: PolarsSchema, ?cloudOptions: CloudOptions, ?rowIdColumn: string, ?rowCommitVersionColumn: string,
            ?variantAsJson: bool) : LazyFrame =
            LazyFrame.ScanDeltaCore(false, CancellationToken.None, path, ?version = version, ?asOf = asOf, ?nRows = nRows,
                ?parallelStrategy = parallelStrategy, ?lowMemory = lowMemory, ?useStatistics = useStatistics, ?rechunk = rechunk, ?cache = cache,
                ?rowIndexName = rowIndexName, ?rowIndexOffset = rowIndexOffset, ?includePathColumn = includePathColumn, ?schema = schema,
                ?cloudOptions = cloudOptions, ?rowIdColumn = rowIdColumn, ?rowCommitVersionColumn = rowCommitVersionColumn,
                ?variantAsJson = variantAsJson).GetAwaiter().GetResult()

        /// <summary>
        /// Create a LazyFrame by scanning a Delta Lake table.
        /// </summary>
        /// <param name="path">Path to the Delta Lake table (folder containing _delta_log).</param>
        /// <param name="version">The version of the table to read (e.g., 0L, 1L); the latest when omitted. Not together with <paramref name="asOf"/>.</param>
        /// <param name="asOf">Read the latest version committed at or before this time. Not together with <paramref name="version"/>.</param>
        /// <param name="schema">Return these columns of the table, cast to these types; a column the table does not have is an error.</param>
        /// <param name="rowIdColumn">Adds each row's row id (Int64) under this name: stable across updates, merges and optimize (Spark's <c>_metadata.row_id</c>). The table must have row tracking on (<c>delta.enableRowTracking</c>).</param>
        /// <param name="rowCommitVersionColumn">Adds the version that last changed each row (Int64) under this name (Spark's <c>_metadata.row_commit_version</c>). The table must have row tracking on.</param>
        /// <param name="variantAsJson">Reads variant columns (at any depth) as JSON text, as Spark's <c>to_json</c> renders them, instead of as stored (a struct of the <c>value</c> and <c>metadata</c> binaries). Timestamps in variants are rendered in UTC.</param>
        /// <returns>A new LazyFrame.</returns>
        /// <param name="cancellationToken">Cancels the reads that make the frame (the table's log); the frame's runs are not concerned.</param>
        static member ScanDeltaAsync(path: string, ?version: int64, ?asOf: DateTimeOffset, ?nRows: uint64, ?parallelStrategy: ParallelStrategy,
            ?lowMemory: bool, ?useStatistics: bool, ?rechunk: bool, ?cache: bool, ?rowIndexName: string, ?rowIndexOffset: uint32,
            ?includePathColumn: string, ?schema: PolarsSchema, ?cloudOptions: CloudOptions, ?rowIdColumn: string, ?rowCommitVersionColumn: string,
            ?variantAsJson: bool, ?cancellationToken: CancellationToken) =
            LazyFrame.ScanDeltaCore(true, defaultArg cancellationToken CancellationToken.None, path, ?version = version, ?asOf = asOf, ?nRows = nRows,
                ?parallelStrategy = parallelStrategy, ?lowMemory = lowMemory, ?useStatistics = useStatistics, ?rechunk = rechunk, ?cache = cache,
                ?rowIndexName = rowIndexName, ?rowIndexOffset = rowIndexOffset, ?includePathColumn = includePathColumn, ?schema = schema,
                ?cloudOptions = cloudOptions, ?rowIdColumn = rowIdColumn, ?rowCommitVersionColumn = rowCommitVersionColumn,
                ?variantAsJson = variantAsJson)

        static member internal ScanDeltaCore(async: bool, cancellationToken: CancellationToken, path: string, ?version: int64, ?asOf: DateTimeOffset,
            ?nRows: uint64, ?parallelStrategy: ParallelStrategy, ?lowMemory: bool, ?useStatistics: bool, ?rechunk: bool, ?cache: bool,
            ?rowIndexName: string, ?rowIndexOffset: uint32, ?includePathColumn: string, ?schema: PolarsSchema, ?cloudOptions: CloudOptions,
            ?rowIdColumn: string, ?rowCommitVersionColumn: string, ?variantAsJson: bool) : Task<LazyFrame> =
            task {
                if version.IsSome && asOf.IsSome then
                    invalidArg "version/asOf" "Give a version or a time to read the table at, not both."

                let schemaHandle = match schema with Some s -> s.Handle | None -> null
                let cProv, cRet, cToMs, cInitMs, cMaxMs, cCache, cKeys, cVals = CloudOptions.ParseCloudOptions cloudOptions

                let! __r1 = PolarsWrapper.ScanDeltaAsync(
                        path,
                        Option.toNullable version,
                        Option.toNullable asOf,
                        Option.toNullable nRows,
                        (defaultArg parallelStrategy ParallelStrategy.Auto).ToNative(),
                        defaultArg lowMemory false,
                        defaultArg useStatistics true,
                        defaultArg rechunk false,
                        defaultArg cache true,
                        Option.toObj rowIndexName,
                        defaultArg rowIndexOffset 0u,
                        Option.toObj includePathColumn,
                        schemaHandle,
                        cProv,
                        cRet,
                        cToMs,
                        cInitMs,
                        cMaxMs,
                        cCache,
                        cKeys,
                        cVals,
                        Option.toObj rowIdColumn,
                        Option.toObj rowCommitVersionColumn,
                        defaultArg variantAsJson false, rowFilter = Unchecked.defaultof<_>, scannedFiles = null, async = async, cancellationToken = cancellationToken).ConfigureAwait(false)
                let h = __r1

                return new LazyFrame(h)
            }
    type DataFrame with
        /// <summary>
        /// Create a DataFrame by reading a Delta Lake table (see <c>LazyFrame.ScanDelta</c>).
        /// </summary>
        /// <param name="path">Path to the Delta Lake table (folder containing _delta_log).</param>
        /// <param name="version">The version of the table to read (e.g., 0L, 1L). Not together with <paramref name="asOf"/>.</param>
        /// <param name="asOf">Read the latest version committed at or before this time. Not together with <paramref name="version"/>.</param>
        /// <returns>A new DataFrame.</returns>
        static member ReadDelta(
            path: string,
            ?version: int64,
            ?asOf: DateTimeOffset,
            ?nRows: uint64,
            ?parallelStrategy: ParallelStrategy,
            ?lowMemory: bool,
            ?useStatistics: bool,
            ?rechunk: bool,
            ?cache: bool,
            ?rowIndexName: string,
            ?rowIndexOffset: uint32,
            ?includePathColumn: string,
            ?schema: PolarsSchema,
            ?cloudOptions: CloudOptions,
            ?rowIdColumn: string,
            ?rowCommitVersionColumn: string,
            ?variantAsJson: bool
        ) : DataFrame =
            use lf = LazyFrame.ScanDelta(
                path,
                ?version = version,
                ?asOf = asOf,
                ?nRows = nRows,
                ?parallelStrategy = parallelStrategy,
                ?lowMemory = lowMemory,
                ?useStatistics = useStatistics,
                ?rechunk = rechunk,
                ?cache = cache,
                ?rowIndexName = rowIndexName,
                ?rowIndexOffset = rowIndexOffset,
                ?includePathColumn = includePathColumn,
                ?schema = schema,
                ?cloudOptions = cloudOptions,
                ?rowIdColumn = rowIdColumn,
                ?rowCommitVersionColumn = rowCommitVersionColumn,
                ?variantAsJson = variantAsJson
            )
            lf.CollectEagerRead()
