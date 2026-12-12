using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Polars.NET.Core.Native;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Helpers;

namespace Polars.NET.Core.Wrappers;

public readonly partial struct PolarsWrapper
{
    /// <summary>
    /// Get the schema handle for LazyFrame
    /// </summary>
    public static SchemaHandle GetLazySchema(LazyFrameHandle lf)
        => ErrorHelper.Check(NativeBindings.pl_lazyframe_get_schema(lf));

    /// <summary>
    /// The row count of a frame that directly reads a file scan or a DataFrame, from their metadata (nothing is
    /// executed); null when the frame is anything else or its metadata cannot be read.
    /// </summary>
    public static long? LazyEstimatedRows(LazyFrameHandle lf)
    {
        if (!NativeBindings.pl_lazyframe_estimated_rows(lf, out long rows))
            ErrorHelper.CheckVoid();
        return rows < 0 ? null : rows;
    }

    /// <summary>
    /// The value range of an integer or date column of a frame that directly scans one Parquet file, from the file's
    /// footer (nothing is executed); null when the frame is anything else or a row group lacks statistics.
    /// </summary>
    public static (long Min, long Max)? LazyParquetIntRange(LazyFrameHandle lf, string column)
    {
        if (!NativeBindings.pl_lazyframe_parquet_int_range(lf, column, out bool found, out long min, out long max))
            ErrorHelper.CheckVoid();
        return found ? (min, max) : null;
    }

    /// <summary>
    /// Marks the frame's plan as computed once: every clone of the returned frame reads the same cached result.
    /// </summary>
    public static LazyFrameHandle LazyFrameCache(LazyFrameHandle lf)
    {
        var h = ErrorHelper.Check(NativeBindings.pl_lazyframe_cache(lf));
        lf.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static LazyFrameHandle LazyFrameReverse(LazyFrameHandle lf)
    {
        var h = ErrorHelper.Check(NativeBindings.pl_lazyframe_reverse(lf));
        lf.TransferOwnership();
        return ErrorHelper.Check(h);
    }

    public static string Explain(LazyFrameHandle lf, bool optimized)
    {
        int status = NativeBindings.pl_lazy_explain(lf, optimized, out IntPtr ptr, out nuint len);
        ErrorHelper.CheckStatus(status);
        return ErrorHelper.CheckUtf8String(ptr, len);
    }
    public static LazyFrameHandle LazySelect(LazyFrameHandle lf, ExprHandle[] exprs)
    {
        var rawExprs = HandlesToPtrs(exprs);
        var newLf = NativeBindings.pl_lazy_select(lf, rawExprs, (UIntPtr)rawExprs.Length);
        lf.TransferOwnership();
        return ErrorHelper.Check(newLf);
    }

    /// <summary>
    /// Rejects <see cref="PlEngine.Gpu"/>: the Polars Rust core has no GPU executor (py-polars hands GPU plans to
    /// the cudf-polars Python package), so the native engine would silently run the query in memory on the CPU.
    /// </summary>
    internal static void EnsureEngineSupported(PlEngine engine)
    {
        if (engine == PlEngine.Gpu)
            throw new NotSupportedException(GpuEngineNotSupportedMessage);
    }

    internal const string GpuEngineNotSupportedMessage =
        "The GPU engine is not supported in Polars.NET: the Polars Rust core has no GPU executor "
        + "(GPU execution in Python Polars comes from the cudf-polars Python package). Use Engine.Auto, "
        + "Engine.InMemory or Engine.Streaming.";

    public static DataFrameHandle LazyCollect(LazyFrameHandle lf, PlEngine engine)
    {
        EnsureEngineSupported(engine);
        var df = NativeBindings.pl_lazy_collect(lf, engine);
        lf.TransferOwnership();
        return ErrorHelper.Check(df);
    }
    /// <summary>
    /// Collects the plan of an eager operation in memory, as Python Polars collects its eager methods: an operation of a
    /// DataFrame or Series without optimizations (<paramref name="optimize"/> false), an eager read with them.
    /// </summary>
    public static DataFrameHandle LazyCollectEager(LazyFrameHandle lf, bool optimize)
    {
        var df = NativeBindings.pl_lazy_collect_eager(lf, optimize);
        lf.TransferOwnership();
        return ErrorHelper.Check(df);
    }
    public static DataFrameHandle[] LazyCollectAll(LazyFrameHandle[] lfs, PlEngine engine)
    {
        EnsureEngineSupported(engine);
        if (lfs == null || lfs.Length == 0) return [];

        var inPtrs = HandlesToPtrs(lfs)!;

        var outPtrs = new nint[lfs.Length];

        int status = NativeBindings.pl_lazy_collect_all(
            inPtrs,
            (nuint)lfs.Length,
            outPtrs,
            engine
        );

        ErrorHelper.CheckStatus(status);

        var result = new DataFrameHandle[lfs.Length];
        for (int i = 0; i < lfs.Length; i++)
        {
            result[i] = new DataFrameHandle(outPtrs[i]);
        }

        return result;
    }

    public static Task<DataFrameHandle[]> LazyCollectAllAsync(LazyFrameHandle[] lfs, PlEngine engine)
    {
        EnsureEngineSupported(engine);
        return EngineWork.RunAsync(_ => LazyCollectAll(lfs, engine), async: true, default).AsTask();
    }
    public static string LazyExplainAll(LazyFrameHandle[] lfs)
    {
        if (lfs == null || lfs.Length == 0) return "";

        var inPtrs = HandlesToPtrs(lfs)!;

        int status = NativeBindings.pl_lazy_explain_all(
            inPtrs,
            (nuint)lfs.Length,
            out IntPtr ptr,
            out nuint len
        );

        ErrorHelper.CheckStatus(status);

        return ErrorHelper.CheckUtf8String(ptr, len);
    }
    public static LazyFrameHandle LazyFilter(LazyFrameHandle lf, ExprHandle expr)
    {
        var h = NativeBindings.pl_lazy_filter(lf, expr);
        lf.TransferOwnership();
        expr.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static LazyFrameHandle LazySlice(LazyFrameHandle lf, long offset, uint len)
    {
        var h = NativeBindings.pl_lazyframe_slice(lf, offset, len);
        lf.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static LazyFrameHandle LazyRename(LazyFrameHandle lf, string[] existing, string[] newNames, bool strict)
    {
        var h = NativeBindings.pl_lazyframe_rename(
            lf,
            existing,
            (nuint)existing.Length,
            newNames,
            (nuint)newNames.Length,
            strict
        );
        lf.TransferOwnership();

        return ErrorHelper.Check(h);
    }
    public static LazyFrameHandle LazyFrameSort(
        LazyFrameHandle lf,
        ExprHandle[] exprs,
        bool[] descending,
        bool[] nullsLast,
        bool maintainOrder)
    {
        if ((descending.Length != 1 && descending.Length != exprs.Length) ||
            (nullsLast.Length != 1 && nullsLast.Length != exprs.Length))
        {
            throw new ArgumentException("Sort options length mismatch.");
        }

        var exprPtrs = HandlesToPtrs(exprs);

        unsafe
        {
            fixed (bool* descPtr = descending)
            fixed (bool* nullsPtr = nullsLast)
            {
                var h = NativeBindings.pl_lazyframe_sort(
                    lf,
                    exprPtrs,
                    (UIntPtr)exprs.Length,
                    descPtr,
                    (UIntPtr)descending.Length,
                    nullsPtr,
                    (UIntPtr)nullsLast.Length,
                    maintainOrder
                );

                lf.TransferOwnership();

                return ErrorHelper.Check(h);
            }
        }
    }
    public static LazyFrameHandle LazyFrameTopK(LazyFrameHandle lf, uint k, ExprHandle[] by, bool[] reverse)
    {
        var byPtrs = HandlesToPtrs(by);
        unsafe
        {
            fixed (bool* rPtr = reverse)
            {
                var h = NativeBindings.pl_lazyframe_top_k(
                    lf,
                    k,
                    byPtrs,
                    (UIntPtr)byPtrs.Length,
                    rPtr,
                    (UIntPtr)reverse.Length
                );
                lf.TransferOwnership();
                return ErrorHelper.Check(h);
            }
        }
    }

    public static LazyFrameHandle LazyFrameBottomK(LazyFrameHandle lf, uint k, ExprHandle[] by, bool[] reverse)
    {
        var byPtrs = HandlesToPtrs(by);
        unsafe
        {
            fixed (bool* rPtr = reverse)
            {
                var h = NativeBindings.pl_lazyframe_bottom_k(
                    lf,
                    k,
                    byPtrs,
                    (UIntPtr)byPtrs.Length,
                    rPtr,
                    (UIntPtr)reverse.Length
                );
                lf.TransferOwnership();
                return ErrorHelper.Check(h);
            }
        }
    }
    public static LazyFrameHandle LazyFrameUnnest(LazyFrameHandle lf, SelectorHandle selector, string? separator)
    {
        var h = ErrorHelper.Check(NativeBindings.pl_lazyframe_unnest(lf, selector, separator));
        lf.TransferOwnership();
        selector.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static LazyFrameHandle LazyFrameDrop(LazyFrameHandle lf, SelectorHandle selector)
    {
        var h = ErrorHelper.Check(NativeBindings.pl_lazyframe_drop(lf, selector));
        lf.TransferOwnership();
        selector.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static LazyFrameHandle LazyFrameDropNulls(LazyFrameHandle lf, SelectorHandle? selector)
    {
        var selPtr = selector?.TransferOwnership() ?? IntPtr.Zero;
        var h = ErrorHelper.Check(NativeBindings.pl_lazyframe_drop_nulls(lf, selPtr));
        lf.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static LazyFrameHandle LazyFrameDropNans(LazyFrameHandle lf, SelectorHandle? selector)
    {
        var selPtr = selector?.TransferOwnership() ?? IntPtr.Zero;
        var h = ErrorHelper.Check(NativeBindings.pl_lazyframe_drop_nans(lf, selPtr));
        lf.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static LazyFrameHandle LazyUnique(
        LazyFrameHandle lfHandle,
        SelectorHandle selector,
        PlUniqueKeepStrategy keep,
        bool maintainOrder)
    {
        IntPtr selPtr = selector?.DangerousGetHandle() ?? IntPtr.Zero;
        var h = NativeBindings.pl_lazyframe_unique(lfHandle, selPtr, keep, maintainOrder);
        lfHandle.TransferOwnership();
        selector?.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static LazyFrameHandle LazyGroupByAgg(LazyFrameHandle lf, ExprHandle[] keys, ExprHandle[] aggs, ExprHandle? havingExpr, bool maintainOrder)
    {
        var keyPtrs = HandlesToPtrs(keys);
        var aggPtrs = HandlesToPtrs(aggs);
        IntPtr havingExprPtr = havingExpr?.TransferOwnership() ?? IntPtr.Zero;

        var h = NativeBindings.pl_lazy_groupby_agg(
            lf,
            keyPtrs, (UIntPtr)keyPtrs.Length,
            aggPtrs, (UIntPtr)aggPtrs.Length, havingExprPtr, maintainOrder
        );

        lf.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    /// <summary>
    /// Wrapper for Lazy GroupBy Dynamic.
    /// </summary>
    public static LazyFrameHandle LazyGroupByDynamic(
        LazyFrameHandle lf,
        string indexCol,
        string every,
        string period,
        string offset,
        PlLabel label,
        bool includeBoundaries,
        PlClosedInterval ClosedInterval,
        PlStartBy startBy,
        ExprHandle[] keys,
        ExprHandle[] aggs,
        ExprHandle? havingExpr)
    {
        var keyPtrs = HandlesToPtrs(keys);
        var aggPtrs = HandlesToPtrs(aggs);
        nint havingExprPtr = havingExpr?.TransferOwnership() ?? nint.Zero;
        var h = NativeBindings.pl_lazy_group_by_dynamic(
            lf,
            indexCol,
            every,
            period,
            offset,
            label,
            includeBoundaries,
            ClosedInterval,
            startBy,
            keyPtrs, (nuint)keys.Length,
            aggPtrs, (nuint)aggs.Length,
            havingExprPtr
        );
        lf.TransferOwnership();

        return ErrorHelper.Check(h);
    }
    public static LazyFrameHandle LazyGroupByRolling(
        LazyFrameHandle lf,
        string indexCol,
        string period,
        string offset,
        PlClosedInterval ClosedInterval,
        ExprHandle[] keys,
        ExprHandle[] aggs,
        ExprHandle? havingExpr)
    {
        var keyPtrs = HandlesToPtrs(keys);
        var aggPtrs = HandlesToPtrs(aggs);
        nint havingExprPtr = havingExpr?.TransferOwnership() ?? nint.Zero;
        var h = NativeBindings.pl_lazy_group_by_rolling(
            lf,
            indexCol,
            period,
            offset,
            ClosedInterval,
            keyPtrs, (nuint)keys.Length,
            aggPtrs, (nuint)aggs.Length,
            havingExprPtr
        );
        lf.TransferOwnership();

        return ErrorHelper.Check(h);
    }
    public static LazyFrameHandle LazyWithColumns(LazyFrameHandle lf, ExprHandle[] handles)
    {
        var raw = HandlesToPtrs(handles);
        var h = NativeBindings.pl_lazy_with_columns(lf, raw, (UIntPtr)raw.Length);
        lf.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static LazyFrameHandle LazyExplode(LazyFrameHandle lf, SelectorHandle selector, bool emptyAsNull, bool keepNulls)
    {
        var newLf = NativeBindings.pl_lazyframe_explode(lf, selector, emptyAsNull, keepNulls);
        lf.TransferOwnership();
        selector.TransferOwnership();
        return ErrorHelper.Check(newLf);
    }
    public static LazyFrameHandle LazyPivot(
        LazyFrameHandle lf,
        SelectorHandle on,
        DataFrameHandle onColumns,
        SelectorHandle index,
        SelectorHandle values,
        ExprHandle? aggExpr,
        PlPivotAgg aggCode,
        bool maintainOrder,
        string? separator,
        PlPivotColumnNaming columnNaming)
    {
        IntPtr aggExprPtr = aggExpr?.TransferOwnership() ?? IntPtr.Zero;

        var h = NativeBindings.pl_lazyframe_pivot(
            lf,
            on,
            onColumns,
            index,
            values,
            aggExprPtr,
            aggCode,
            maintainOrder,
            separator,
            columnNaming
        );

        lf.TransferOwnership();

        on.TransferOwnership();
        index.TransferOwnership();
        values.TransferOwnership();

        return ErrorHelper.Check(h);
    }
    public static LazyFrameHandle LazyUnpivot(LazyFrameHandle lf, SelectorHandle index, SelectorHandle? on, string? variableName, string? valueName)
    {
        var onPtr = on?.TransferOwnership() ?? IntPtr.Zero;
        var h = NativeBindings.pl_lazyframe_unpivot(
            lf,
            index,
            onPtr,
            variableName,
            valueName
        );
        lf.TransferOwnership();
        index.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    /// <summary>
    /// Lazily concatenates LazyFrames. Defaults mirror Polars' UnionArgs / HConcatOptions defaults;
    /// in particular vertical concatenation keeps input order (<paramref name="maintainOrder"/> = true).
    /// </summary>
    public static LazyFrameHandle LazyConcat(
        LazyFrameHandle[] handles,
        PlConcatType how,
        bool rechunk = false,
        bool parallel = true,
        bool toSupertypes = false,
        bool maintainOrder = true,
        bool strict = false,
        bool broadcastUnitLength = false)
    {
        var ptrs = HandlesToPtrs(handles);
        var h = NativeBindings.pl_lazy_concat(
            ptrs, (UIntPtr)ptrs.Length, (int)how,
            parallel, rechunk, toSupertypes, maintainOrder, strict, broadcastUnitLength);
        foreach (var handle in handles)
        {
            handle.TransferOwnership();
        }
        return ErrorHelper.Check(h);
    }
    public static LazyFrameHandle Join(
        LazyFrameHandle left,
        LazyFrameHandle right,
        ExprHandle[] leftOn,
        ExprHandle[] rightOn,
        PlJoinType how,
        string? suffix,
        PlJoinValidation validation,
        PlJoinCoalesce coalesce,
        PlJoinMaintainOrder maintainOrder,
        PlJoinSide joinSide,
        bool nullsEqual,
        long? sliceOffset,
        ulong sliceLen)
    {
        var lPtrs = HandlesToPtrs(leftOn);
        var rPtrs = HandlesToPtrs(rightOn);
        unsafe
        {
            long offsetVal = sliceOffset.GetValueOrDefault();
            IntPtr offsetPtr = sliceOffset.HasValue ? (IntPtr)(&offsetVal) : IntPtr.Zero;

            var h = NativeBindings.pl_lazyframe_join(
                left,
                right,
                lPtrs, (UIntPtr)lPtrs.Length,
                rPtrs, (UIntPtr)rPtrs.Length,
                how,
                suffix,
                validation,
                coalesce,
                maintainOrder,
                joinSide,
                nullsEqual,
                offsetPtr,
                (UIntPtr)sliceLen
            );
            left.TransferOwnership();
            right.TransferOwnership();

            return ErrorHelper.Check(h);
        }
    }
    public static LazyFrameHandle JoinAsOf(
        LazyFrameHandle left, LazyFrameHandle right,
        ExprHandle[] leftOn, ExprHandle[] rightOn,
        ExprHandle[]? leftBy, ExprHandle[]? rightBy,
        // Options
        PlAsofStrategy strategy, // "backward", etc. (Need convert to byte inside Wrapper or pass enum)
        string? toleranceStr,
        long? toleranceInt,
        double? toleranceFloat,
        bool allowEq,
        bool checkSorted,
        // JoinArgs
        string? suffix,
        PlJoinValidation validation,
        PlJoinCoalesce coalesce,
        PlJoinMaintainOrder maintainOrder,
        PlJoinSide joinSide,
        bool nullsEqual,
        long? sliceOffset,
        ulong sliceLen)
    {
        var lPtrs = HandlesToPtrs(leftOn);
        var rPtrs = HandlesToPtrs(rightOn);
        var lByPtrs = HandlesToPtrs(leftBy ?? []);
        var rByPtrs = HandlesToPtrs(rightBy ?? []);

        unsafe
        {
            // Tolerance Pointers
            long tIntVal = toleranceInt.GetValueOrDefault();
            IntPtr tIntPtr = toleranceInt.HasValue ? (IntPtr)(&tIntVal) : IntPtr.Zero;

            double tFloatVal = toleranceFloat.GetValueOrDefault();
            IntPtr tFloatPtr = toleranceFloat.HasValue ? (IntPtr)(&tFloatVal) : IntPtr.Zero;

            // Slice Pointer
            long sOffVal = sliceOffset.GetValueOrDefault();
            IntPtr sOffPtr = sliceOffset.HasValue ? (IntPtr)(&sOffVal) : IntPtr.Zero;

            var h = NativeBindings.pl_lazyframe_join_asof(
                left, right,
                lPtrs, (UIntPtr)lPtrs.Length,
                rPtrs, (UIntPtr)rPtrs.Length,
                lByPtrs, (UIntPtr)lByPtrs.Length,
                rByPtrs, (UIntPtr)rByPtrs.Length,
                strategy,
                toleranceStr,
                tIntPtr,
                tFloatPtr,
                allowEq,
                checkSorted,
                suffix,
                validation,
                coalesce,
                maintainOrder,
                joinSide,
                nullsEqual,
                sOffPtr,
                (UIntPtr)sliceLen
            );

            left.TransferOwnership();
            right.TransferOwnership();

            return ErrorHelper.Check(h);
        }
    }
    public static LazyFrameHandle JoinWhere(
        LazyFrameHandle left,
        LazyFrameHandle right,
        ExprHandle[] predicates,
        PlJoinType how,
        string? suffix,
        PlJoinValidation validation,
        PlJoinCoalesce coalesce,
        PlJoinMaintainOrder maintainOrder,
        bool nullsEqual)
    {
        var lPtrs = HandlesToPtrs(predicates);

        var h = NativeBindings.pl_lazyframe_join_where(
            left,
            right,
            lPtrs, (nuint)lPtrs.Length,
            how,
            suffix,
            validation,
            coalesce,
            maintainOrder,
            nullsEqual
        );
        left.TransferOwnership();
        right.TransferOwnership();

        return ErrorHelper.Check(h);
    }
    public struct PlMatchToSchemaConfig
    {
        public PlMissingColumnsPolicyType MissingColumnsType;
        public ExprHandle? MissingColumnsExpr;
        public PlMissingColumnsPolicy MissingStructFields;
        public PlExtraColumnsPolicy ExtraStructFields;
        public PlUpcastOrForbid IntegerCast;
        public PlUpcastOrForbid FloatCast;
    }
    public static LazyFrameHandle MatchToSchema(
        LazyFrameHandle lf,
        SchemaHandle schema,
        PlExtraColumnsPolicy extraColumnsCode,
        PlMatchToSchemaConfig defaultConfig,
        IReadOnlyDictionary<string, PlMatchToSchemaConfig>? overrides)
    {
        int ovLen = overrides?.Count ?? 0;

        string[]? ovNames = ovLen > 0 ? new string[ovLen] : null;
        byte[]? ovMissingType = ovLen > 0 ? new byte[ovLen] : null;
        IntPtr[]? ovMissingExprPtrs = ovLen > 0 ? new IntPtr[ovLen] : null;
        byte[]? ovMissingStruct = ovLen > 0 ? new byte[ovLen] : null;
        byte[]? ovExtraStruct = ovLen > 0 ? new byte[ovLen] : null;
        byte[]? ovIntCast = ovLen > 0 ? new byte[ovLen] : null;
        byte[]? ovFloatCast = ovLen > 0 ? new byte[ovLen] : null;

        IntPtr defExprPtr = defaultConfig.MissingColumnsExpr?.TransferOwnership() ?? IntPtr.Zero;

        if (overrides != null && ovLen > 0)
        {
            int i = 0;
            foreach (var kvp in overrides)
            {
                var cfg = kvp.Value;

                ovNames![i] = kvp.Key;
                ovMissingType![i] = (byte)cfg.MissingColumnsType;
                ovMissingExprPtrs![i] = cfg.MissingColumnsExpr?.TransferOwnership() ?? IntPtr.Zero;
                ovMissingStruct![i] = (byte)cfg.MissingStructFields;
                ovExtraStruct![i] = (byte)cfg.ExtraStructFields;
                ovIntCast![i] = (byte)cfg.IntegerCast;
                ovFloatCast![i] = (byte)cfg.FloatCast;
                i++;
            }
        }

        var h = NativeBindings.pl_lazyframe_match_to_schema(
            lf, schema, (byte)extraColumnsCode,
            (byte)defaultConfig.MissingColumnsType, defExprPtr,
            (byte)defaultConfig.MissingStructFields, (byte)defaultConfig.ExtraStructFields,
            (byte)defaultConfig.IntegerCast, (byte)defaultConfig.FloatCast,
            ovNames, ovMissingType, ovMissingExprPtrs, ovMissingStruct, ovExtraStruct, ovIntCast, ovFloatCast,
            (nuint)ovLen
        );

        lf.TransferOwnership();

        return ErrorHelper.Check(h);
    }
    public static LazyFrameHandle LazyFrameWithRowIndex(LazyFrameHandle lf, string name, int? offset = null)
    {
        int rustOffset = offset ?? -1;
        var h = NativeBindings.pl_lazyframe_with_row_index(lf, name, rustOffset);
        lf.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static LazyFrameHandle MergeSorted(
        LazyFrameHandle lf,
        LazyFrameHandle other,
        string[] key,
        bool maintainOrder)
    {
        var h = NativeBindings.pl_lazyframe_merge_sorted(lf, other, key, (UIntPtr)key.Length, maintainOrder);
        lf.TransferOwnership();
        other.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static LazyFrameHandle LazyFrameGather(
        LazyFrameHandle lf,
        LazyFrameHandle index,
        bool nullOnOob)
    {
        var h = NativeBindings.pl_lazyframe_gather(lf, index, nullOnOob);
        lf.TransferOwnership();
        index.TransferOwnership();
        return ErrorHelper.Check(h);
    }
    public static Task<DataFrameHandle> LazyCollectAsync(
        LazyFrameHandle handle,
        PlEngine engine,
        CancellationToken cancellationToken)
    {
        EnsureEngineSupported(engine);
        return EngineWork.RunAsync(_ => LazyCollect(handle, engine), async: true, cancellationToken).AsTask();
    }
    public static CollectBatchesHandle LazyCollectBatches(
        LazyFrameHandle lf,
        PlEngine engine = PlEngine.Auto,
        bool maintainOrder = false,
        nuint chunkSize = 0)
    {
        ArgumentNullException.ThrowIfNull(lf);
        EnsureEngineSupported(engine);
        var h = NativeBindings.pl_lazy_collect_batches(lf, engine, maintainOrder, chunkSize);
        lf.TransferOwnership();
        return h;
    }

    /// <summary>
    /// Pulls the next materialized batch DataFrame from the channel.
    /// </summary>
    public static DataFrameHandle CollectBatchesNext(
        CollectBatchesHandle batches,
        out bool isCompleted)
    {
        ArgumentNullException.ThrowIfNull(batches);
        // The caller holds what it made of the batches before (a managed writer's buffers): the engine makes room for it
        // before it produces more.
        Kaminari.Sazanami.Buffers.NativeMemoryLedger.SafePoint();
        var df = NativeBindings.pl_collect_batches_next(batches, out isCompleted);
        // A null handle without completion is an engine error, not the end of the stream.
        return isCompleted ? df : ErrorHelper.Check(df);
    }
    public static async IAsyncEnumerable<DataFrameHandle> LazyCollectBatchesStreamAsync(
        LazyFrameHandle lf,
        PlEngine engine = PlEngine.Auto,
        bool maintainOrder = false,
        long chunkSize = 0,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(lf);

        // 1. Fail immediately on a pre-cancelled token before allocating any native resources
        cancellationToken.ThrowIfCancellationRequested();

        // 2. Consume and start streaming batch execution on native engine. Off the caller's thread: starting can
        // read a .NET source to a temporary file first.
        EnsureEngineSupported(engine);
        using var batches = await EngineWork.RunAsync(
            _ => LazyCollectBatches(lf, engine, maintainOrder, (nuint)Math.Max(0, chunkSize)), async: true, cancellationToken)
            .ConfigureAwait(false);

        while (true)
        {
            // 3. Cooperative cancellation check before offloading batch read
            cancellationToken.ThrowIfCancellationRequested();

            var (dfHandle, isCompleted) = await EngineWork.RunAsync(_ =>
            {
                var df = CollectBatchesNext(batches, out var completed);
                return (df, completed);
            }, async: true, cancellationToken).ConfigureAwait(false);

            if (isCompleted || dfHandle.IsInvalid)
            {
                break;
            }

            yield return dfHandle;
        }
    }
    // --- Clone Ops ---
    public static LazyFrameHandle LazyClone(LazyFrameHandle lf)
        => ErrorHelper.Check(NativeBindings.pl_lazy_clone(lf));
}