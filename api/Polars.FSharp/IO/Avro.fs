namespace Polars.FSharp

open System.IO
open System.IO.Pipelines
open System.Threading
open System.Threading.Tasks
open Polars.NET.Core.Wrappers

[<AutoOpen>]
module Avro =
    /// The Avro files at a path as a dataset scan (see LazyFrame.ScanAvro).
    let private scan path (nRows: uint64 option) (columns: seq<string> option) (projection: seq<int> option) (paralleling: bool option)
                     (schema: PolarsSchema option) (glob: bool option) (rowIndexName: string option) (rowIndexOffset: uint32 option)
                     (includePathColumn: string option) (hivePartitioning: bool option) (hivePartitionSchema: PolarsSchema option)
                     (tryParseHiveDates: bool option) (cloudOptions: CloudOptions option) =
        let handleOf (s: PolarsSchema option) = match s with Some s -> s.Handle | None -> null
        new LazyFrame(
            Polars.NET.Core.Avro.ManagedAvro.ScanAvro(
                path, Option.toNullable nRows, (match columns with Some c -> Seq.toArray c | None -> null),
                (match projection with Some p -> Seq.toArray p | None -> null), defaultArg paralleling true, handleOf schema, defaultArg glob true,
                Option.toObj rowIndexName, defaultArg rowIndexOffset 0u, Option.toObj includePathColumn, defaultArg hivePartitioning false,
                handleOf hivePartitionSchema, defaultArg tryParseHiveDates true, CloudOptions.ToCloudArgs cloudOptions))

    type DataFrame with
        /// <summary>
        /// Read Avro files into a DataFrame: a file, a directory (every file below it), a glob, local or in a cloud store,
        /// read as one table (see LazyFrame.ScanAvro).
        /// </summary>
        /// <param name="path">The path to the Avro file (or directory, glob, cloud URL).</param>
        /// <param name="nRows">Stop reading when `nRows` are read.</param>
        /// <param name="columns">Columns to select/project by name.</param>
        /// <param name="projection">Columns to select/project by index.</param>
        /// <param name="paralleling">Decode the files' blocks on several threads (row order is kept). Default true.</param>
        /// <param name="schema">The dataset's columns, given: no file is read to find them (files' columns convert to their types).</param>
        /// <param name="glob">Whether a path with <c>*</c>, <c>?</c> or <c>[</c> is a glob (default true).</param>
        /// <param name="rowIndexName">Adds a first column of this name numbering the rows across the files, from rowIndexOffset.</param>
        /// <param name="rowIndexOffset">The row index's first number.</param>
        /// <param name="includePathColumn">Adds a last column of this name holding each row's file path.</param>
        /// <param name="hivePartitioning">Whether the <c>key=value</c> directories under the path give partition columns.</param>
        /// <param name="hivePartitionSchema">The partition columns' types (inferred when none).</param>
        /// <param name="tryParseHiveDates">Whether partition values written as dates and timestamps are read as such (default true).</param>
        /// <param name="cloudOptions">Options for cloud storage authentication (a cloud URL as the path).</param>
        /// <returns>A new DataFrame.</returns>
        static member ReadAvro(
            path: string, 
            ?nRows: uint64, 
            ?columns: seq<string>, 
            ?projection: seq<int>,
            ?paralleling: bool,
            ?schema: PolarsSchema,
            ?glob: bool,
            ?rowIndexName: string,
            ?rowIndexOffset: uint32,
            ?includePathColumn: string,
            ?hivePartitioning: bool,
            ?hivePartitionSchema: PolarsSchema,
            ?tryParseHiveDates: bool,
            ?cloudOptions: CloudOptions
        ) =
            use lf =
                scan path nRows columns projection paralleling schema glob rowIndexName rowIndexOffset includePathColumn hivePartitioning
                    hivePartitionSchema tryParseHiveDates cloudOptions
            lf.CollectEagerRead()

        /// <summary>
        /// Read an Avro memory buffer into a DataFrame.
        /// </summary>
        /// <param name="buffer">The byte array containing Avro data.</param>
        /// <param name="nRows">Stop reading when `nRows` are read.</param>
        /// <param name="columns">Columns to select/project by name.</param>
        /// <param name="projection">Columns to select/project by index.</param>
        /// <param name="paralleling">Decode the file's blocks on several threads (row order is kept). Default true.</param>
        /// <returns>A new DataFrame.</returns>
        static member ReadAvro(
            buffer: byte[], 
            ?nRows: uint64, 
            ?columns: seq<string>, 
            ?projection: seq<int>,
            ?paralleling: bool
        ) =
            let pNRows = Option.toNullable nRows
            let pCols = match columns with Some c -> Seq.toArray c | None -> null
            let pProj = match projection with Some p -> Seq.toArray p | None -> null
            new DataFrame(PolarsWrapper.ReadAvro(System.ReadOnlySpan<byte>(buffer), pNRows, pCols, pProj, defaultArg paralleling true))

        /// <summary>
        /// Read Avro data from a stream into a DataFrame. The stream is read block by block and left open.
        /// </summary>
        /// <param name="stream">The stream containing Avro data.</param>
        /// <param name="nRows">Stop reading when `nRows` are read.</param>
        /// <param name="columns">Columns to select/project by name.</param>
        /// <param name="projection">Columns to select/project by index.</param>
        /// <param name="paralleling">Decode the file's blocks on several threads (row order is kept). Default true.</param>
        /// <returns>A new DataFrame.</returns>
        static member ReadAvro(
            stream: System.IO.Stream, 
            ?nRows: uint64, 
            ?columns: seq<string>, 
            ?projection: seq<int>,
            ?paralleling: bool
        ) =
            let pNRows = Option.toNullable nRows
            let pCols = match columns with Some c -> Seq.toArray c | None -> null
            let pProj = match projection with Some p -> Seq.toArray p | None -> null
            new DataFrame(PolarsWrapper.ReadAvro(stream, pNRows, pCols, pProj, defaultArg paralleling true))
        /// <summary>
        /// Write the DataFrame to an Apache Avro file.
        /// </summary>
        /// <param name="path">The file path to write to.</param>
        /// <param name="compression">The compression algorithm to use.</param>
        /// <param name="name">The name of the Avro record.</param>
        /// <returns>The same DataFrame, for chaining.</returns>
        member this.WriteAvro(
            path: string, 
            ?compression: AvroCompression, 
            ?name: string
        ) =
            let pComp = defaultArg compression AvroCompression.Uncompressed
            let pName = defaultArg name ""
            PolarsWrapper.WriteAvro(this.Handle, path, pComp.ToNative(), pName)
            this

        /// <summary>
        /// Write the DataFrame to an Apache Avro format written into a <see cref="T:System.IO.Stream"/>.
        /// Output is written block by block as the frame is exported. The stream is flushed but not disposed.
        /// </summary>
        /// <param name="stream">Writable destination stream.</param>
        /// <param name="compression">The compression algorithm to use.</param>
        /// <param name="name">The name of the Avro record.</param>
        /// <returns>The same DataFrame, for chaining.</returns>
        member this.WriteAvro(
            stream: Stream,
            ?compression: AvroCompression,
            ?name: string
        ) : DataFrame =
            let pComp = defaultArg compression AvroCompression.Uncompressed
            let pName = defaultArg name ""
            PolarsWrapper.WriteAvro(this.Handle, stream, pComp.ToNative(), pName) // completing the file flushes the stream
            this

        /// <summary>
        /// Asynchronously write the DataFrame to an Apache Avro format written into a <see cref="T:System.IO.Stream"/>.
        /// Safe for destinations that disallow synchronous writes (e.g. ASP.NET Core response bodies).
        /// The stream is flushed but not disposed.
        /// </summary>
        member this.WriteAvroAsync(
            stream: Stream,
            ?compression: AvroCompression,
            ?name: string,
            ?cancellationToken: CancellationToken
        ) : Task =
            let pComp = defaultArg compression AvroCompression.Uncompressed
            let pName = defaultArg name ""
            let ct = defaultArg cancellationToken CancellationToken.None
            PolarsWrapper.WriteAvroAsync(this.Handle, stream, pComp.ToNative(), pName, ct)

        /// <summary>
        /// Asynchronously write the DataFrame to an Apache Avro format written into a <see cref="T:System.IO.Pipelines.PipeWriter"/>.
        /// The writer is flushed but not completed.
        /// </summary>
        member this.WriteAvroAsync(
            writer: PipeWriter,
            ?compression: AvroCompression,
            ?name: string,
            ?cancellationToken: CancellationToken
        ) : Task =
            let pComp = defaultArg compression AvroCompression.Uncompressed
            let pName = defaultArg name ""
            let ct = defaultArg cancellationToken CancellationToken.None
            PolarsWrapper.WriteAvroAsync(this.Handle, writer.AsStream(true), pComp.ToNative(), pName, ct)

        /// <summary>
        /// Write the DataFrame to an Apache Avro memory buffer.
        /// </summary>
        /// <param name="compression">The compression algorithm to use.</param>
        /// <param name="name">The name of the Avro record.</param>
        /// <returns>A byte array containing the Avro data.</returns>
        member this.WriteAvroMemory(
            ?compression: AvroCompression, 
            ?name: string
        ) : byte[] =
            let pComp = defaultArg compression AvroCompression.Uncompressed
            let pName = defaultArg name ""
            PolarsWrapper.WriteAvroToMemory(this.Handle, pComp.ToNative(), pName)

        /// <summary>
        /// Write the DataFrame to an Apache Avro memory buffer in native memory, without copying into the managed heap.
        /// </summary>
        /// <param name="compression">The compression algorithm to use.</param>
        /// <param name="name">The name of the Avro record.</param>
        /// <returns>A <see cref="T:Polars.NET.Core.NativeBuffer"/> owning the Avro data. Dispose it to release the native memory.</returns>
        member this.WriteAvroNativeMemory(
            ?compression: AvroCompression,
            ?name: string
        ) : Polars.NET.Core.NativeBuffer =
            let pComp = defaultArg compression AvroCompression.Uncompressed
            let pName = defaultArg name ""
            PolarsWrapper.WriteAvroNativeMemory(this.Handle, pComp.ToNative(), pName)

    type LazyFrame with
        /// <summary>
        /// Lazily scan Avro files: a file, a directory (every file below it), a glob, local or in a cloud store, read as one
        /// table by Polars.NET's own Avro reader. The first file's header is read now for the columns (unless schema gives
        /// them); each time the query runs, the files are streamed in units of whole blocks, decoded side by side, only the
        /// columns and leading rows the query uses: the rows a filter rules out are left out as they are decoded, and with
        /// Hive partitions a filter over partition columns decides which files are read. Files' columns convert to the
        /// dataset's types by lossless widenings (a column a file lacks is an error).
        /// </summary>
        /// <param name="path">The path to the Avro file (or directory, glob, cloud URL).</param>
        /// <param name="nRows">Stop reading when `nRows` are read.</param>
        /// <param name="columns">Columns to select/project by name.</param>
        /// <param name="projection">Columns to select/project by index.</param>
        /// <param name="paralleling">Decode the files' blocks on several threads (row order is kept). Default true.</param>
        /// <param name="schema">The dataset's columns, given: no file is read to find them (files' columns convert to their types).</param>
        /// <param name="glob">Whether a path with <c>*</c>, <c>?</c> or <c>[</c> is a glob (default true).</param>
        /// <param name="rowIndexName">Adds a first column of this name numbering the rows across the files, from rowIndexOffset.</param>
        /// <param name="rowIndexOffset">The row index's first number.</param>
        /// <param name="includePathColumn">Adds a last column of this name holding each row's file path.</param>
        /// <param name="hivePartitioning">Whether the <c>key=value</c> directories under the path give partition columns.</param>
        /// <param name="hivePartitionSchema">The partition columns' types (inferred when none).</param>
        /// <param name="tryParseHiveDates">Whether partition values written as dates and timestamps are read as such (default true).</param>
        /// <param name="cloudOptions">Options for cloud storage authentication (a cloud URL as the path).</param>
        static member ScanAvro(
            path: string,
            ?nRows: uint64,
            ?columns: seq<string>,
            ?projection: seq<int>,
            ?paralleling: bool,
            ?schema: PolarsSchema,
            ?glob: bool,
            ?rowIndexName: string,
            ?rowIndexOffset: uint32,
            ?includePathColumn: string,
            ?hivePartitioning: bool,
            ?hivePartitionSchema: PolarsSchema,
            ?tryParseHiveDates: bool,
            ?cloudOptions: CloudOptions
        ) : LazyFrame =
            scan path nRows columns projection paralleling schema glob rowIndexName rowIndexOffset includePathColumn hivePartitioning
                hivePartitionSchema tryParseHiveDates cloudOptions

        /// <summary>
        /// Run the query on the streaming engine and write the result as Avro into a stream as batches arrive.
        /// The stream is flushed but not disposed.
        /// </summary>
        member this.SinkAvro(stream: Stream, ?compression: AvroCompression, ?name: string) : unit =
            let pComp = defaultArg compression AvroCompression.Uncompressed
            use sink = new PolarsWrapper.AvroBatchSink(stream, pComp.ToNative(), defaultArg name "")
            let newHandle = PolarsWrapper.SinkBatches(this.CloneHandle(), System.Action<Apache.Arrow.RecordBatch>(sink.Write))
            use lfRes = new LazyFrame(newHandle)
            use _ = lfRes.Collect(Engine.Streaming)
            sink.Complete(this.Handle) // completing the file flushes the stream

        /// <summary>
        /// Run the query on the streaming engine and write the result to an Avro file as batches arrive
        /// (a failure deletes the partial file).
        /// </summary>
        member this.SinkAvro(path: string, ?compression: AvroCompression, ?name: string) : unit =
            try
                use stream = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.None)
                this.SinkAvro(stream, defaultArg compression AvroCompression.Uncompressed, defaultArg name "")
            with _ ->
                File.Delete path
                reraise ()
