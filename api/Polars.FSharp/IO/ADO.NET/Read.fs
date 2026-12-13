namespace Polars.FSharp
open Kaminari.Sazanami.Arrow.Interop
open Kaminari.Sazanami.Arrow.TypeSystem
open Kaminari.Sazanami.Concurrency
open Kaminari.Sazanami.Data.Building
open Kaminari.Sazanami.Data.Database
open Polars.NET.Core.Arrow

[<AutoOpen>]
module DataReaderRead =
    open System
    open Apache.Arrow
    open System.Collections.Generic
    open Polars.NET.Core.Arrow
    open Polars.NET.Core.Data
    open System.Data
    type LazyFrame with
        /// <summary>
        /// Lazily scan a sequence of objects using Apache Arrow Stream Interface.
        /// This supports predicate pushdown and streaming execution.
        /// Data is pulled from the sequence only when needed.
        /// </summary>
        /// <param name="data">The data source sequence.</param>
        /// <param name="batchSize">Rows per Arrow batch (default: 100,000).</param>
        /// <param name="useBuffered">Choose whether disk buffer file needed (for big data)</param>
        static member ScanSeq<'T>(data: seq<'T>, ?batchSize: int, ?useBuffered: bool) : LazyFrame =
                let size = defaultArg batchSize 100_000
                let buffered = defaultArg useBuffered false

                // =========================================================
                // 1. Buffered Mode (Disk IPC)
                // =========================================================
                if buffered then
                    // Read now into a temporary Arrow IPC file the engine owns (removed with the last frame).
                    let schema = ArrowRowBuilder<'T>.Schema
                    let factory = Func<IEnumerable<RecordBatch>>(fun () ->
                        seq {
                            let mutable hasYielded = false
                            for batch in ArrowStreamingExtensions.ToArrowBatches(data, size).Prefetch() do
                                hasYielded <- true
                                yield batch
                                batch.Dispose()
                            if not hasYielded then
                                let emptyBatch = ArrowStreamingExtensions.EmptyBatch<'T>()
                                yield emptyBatch
                                emptyBatch.Dispose()
                        })
                    new LazyFrame(ArrowStreamInterop.ScanStreamBuffered(factory, schema))

                // =========================================================
                // 2. Streaming Mode (Memory Safety & Lazy Fallback)
                // =========================================================
                else
                    let schema = ArrowRowBuilder<'T>.Schema

                    let streamFactory = Func<IEnumerable<RecordBatch>>(fun () ->
                        seq {
                            let mutable hasYielded = false
                            
                            let batches = ArrowStreamingExtensions.ToArrowBatches(data, size).Prefetch()

                            for batch in batches do
                                hasYielded <- true
                                yield batch
                                batch.Dispose()
                            
                            if not hasYielded then
                                let emptyBatch = ArrowStreamingExtensions.EmptyBatch<'T>()
                                yield emptyBatch
                                emptyBatch.Dispose()
                        }
                    )

                    let handle = ArrowStreamInterop.ScanStream(streamFactory, schema)
                    new LazyFrame(handle)

        /// <summary>
        /// Scan a database query lazily.
        /// Requires a factory function to create new IDataReaders for potential multi-pass scans.
        /// </summary>
        static member ScanDb(readerFactory: unit -> IDataReader, ?batchSize: int, ?useBuffered: bool) : LazyFrame =
            let size = defaultArg batchSize 50_000
            let buffered = defaultArg useBuffered false

            // =========================================================
            // 1. Buffered Mode (Disk IPC)
            // =========================================================
            if buffered then
                // Read now into a temporary Arrow IPC file the engine owns (removed with the last frame).
                use reader = readerFactory()
                let rows = DatabaseRows.Open reader
                let schema = rows.Schema
                let factory = Func<IEnumerable<RecordBatch>>(fun () ->
                    seq {
                        for batch in rows.Batches(size).Prefetch() do
                            yield batch
                            batch.Dispose()
                    })
                new LazyFrame(ArrowStreamInterop.ScanStreamBuffered(factory, schema))

            // =========================================================
            // 2. Streaming Mode (Memory)
            // =========================================================
            else
                // Probe Schema
                let schema = 
                    use reader = readerFactory()
                    (DatabaseRows.Open reader).Schema

                // Stream Factory
                let factory = Func<IEnumerable<RecordBatch>>(fun () ->
                    seq {
                        use reader = readerFactory()
                        let batches = DatabaseRows.Open(reader, schema).Batches(size).Prefetch()
                        
                        for batch in batches do
                            yield batch
                            batch.Dispose()
                    }
                )

                let handle = ArrowStreamInterop.ScanStream(factory, schema)
                new LazyFrame(handle)
        /// <summary>
        /// [Lazy][Streaming] Scan a database DataReader directly. A reader is read once: the first run of the query
        /// reads it, a later run fails (scan a factory, <c>ScanDb(unit -> IDataReader)</c>, to run the query again).
        /// </summary>
        static member ScanDb(reader: IDataReader, ?batchSize: int) : LazyFrame =
            let size = defaultArg batchSize 50_000
            let rows = DatabaseRows.Open reader
            let factory = Func<IEnumerable<RecordBatch>>(fun () -> rows.Batches(size).Prefetch())
            new LazyFrame(ArrowStreamInterop.ScanStreamOnce(factory, rows.Schema))
    type DataFrame with
        /// <summary>
        /// [Eager] Create a DataFrame from an IDataReader (e.g. SqlDataReader).
        /// <para>
        /// Uses high-performance streaming ingestion via Apache Arrow.
        /// </para>
        /// </summary>
        /// <param name="reader">The open IDataReader instance.</param>
        /// <param name="batchSize">Number of rows per Arrow batch (default 50,000).</param>
        static member ReadDb(reader: IDataReader, ?batchSize: int) : DataFrame =
            let rows = DatabaseRows.Open reader
            let schema = rows.Schema

            let size = defaultArg batchSize 50_000
            
            let batchStream = rows.Batches(size).Prefetch()
            
            let handle = ArrowStreamInterop.ImportEager(batchStream,schema)
            
            if handle.IsInvalid then

                let emptyBatch = new RecordBatch(schema, System.Array.Empty<IArrowArray>(), 0)

                let safeHandle = ArrowFfiBridge.ImportDataFrame emptyBatch
                new DataFrame(safeHandle)
            else
                new DataFrame(handle)