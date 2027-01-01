using System.Buffers.Binary;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Text.Unicode;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Pruning;
using Kaminari.Seseragi.Files.Parquet.Schema;
using Kaminari.Seseragi.Files.Parquet.Thrift;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// The statistics of placed leaves gathered from a Parquet footer, parsed or read in place from its bytes: two ways in,
/// one fold (<see cref="LeafBoundsFold"/>) and one rule of what is written.
/// </summary>
internal static class FooterStatistics
{
    /// <summary>Per thread: the statistics of the leaves of the file being described.</summary>
    [ThreadStatic] private static LeafStatistics[]? t_results;

    /// <summary>Per thread: the chunks of one row group, by leaf, while a footer's bytes are read.</summary>
    [ThreadStatic] private static Statistic[]? t_chunks;

    /// <summary>Per thread: the column orders of the footer whose bytes are read.</summary>
    [ThreadStatic] private static ColumnOrder[]? t_orders;

    /// <summary>This thread's statistics of <paramref name="count"/> leaves, cleared.</summary>
    public static LeafStatistics[] Rent(int count)
    {
        LeafStatistics[] results = t_results is { } kept && kept.Length >= count ? kept : t_results = new LeafStatistics[Math.Max(count, 16)];
        results.AsSpan(0, count).Clear();
        return results;
    }

    /// <summary>What a leaf's statistics are in one file: gathered row group by row group, then what is written.</summary>
    internal struct LeafStatistics
    {
        public LeafBoundsFold Fold;                  // while gathering
        public bool Missing;
        public Bound Min, Max;                       // what is written
        public long NullCount;
        public bool HasMin, HasMax, HasNullCount;
    }

    /// <summary>The statistics of one column chunk, as the footer has them (the bounds that may be used).</summary>
    private readonly record struct Statistic(BoundBytes Min, BoundBytes Max, long? NullCount);

    /// <summary>Gathers the statistics of the placed leaves from a parsed footer (its Thrift objects, or its views alone).</summary>
    public static void GatherParsed(ParquetMetadata metadata, LeafPlacement placement, LeafStatistics[] results)
    {
        var chunks = new Chunks(metadata, placement.LeafCount);
        int groups = chunks.GroupCount;
        for (int g = 0; g < groups; g++)
        {
            long rows = chunks.Rows(g);
            for (int i = 0; i < placement.Count; i++)
            {
                if (placement.Element[i] < 0 || results[i].Missing) continue;
                if (chunks.TryGet(g, placement.Ordinal[i], placement.Paths[i], placement.Orders[i], out Statistic chunk))
                    Fold(ref results[i], chunk, rows, placement, i, []);
                else results[i].Missing = true;
            }
        }
        Finish(placement, results, metadata.RowCount, []);
    }

    /// <summary>
    /// Gathers the statistics of the leaves (or of the top-level leaves) from a footer's Thrift bytes, read in place;
    /// false when they are not as a valid footer has them (its row groups before its schema, a column count that is
    /// not the schema's, a chunk without metadata or of another path, an encrypted footer, damage).
    /// </summary>
    public static bool GatherBytes(ReadOnlySpan<byte> footer, StatisticsLeaves leaves, bool topLevel,
        [NotNullWhen(true)] out LeafPlacement? placement, [NotNullWhen(true)] out LeafStatistics[]? results, out long rowCount)
    {
        placement = null;
        results = null;
        rowCount = 0;
        try
        {
            var r = new ThriftCompactReader(footer);
            r.EnterStruct();
            bool hasRows = false, hasGroups = false;
            int orderCount = -1; // none read
            ColumnOrder[] orders = t_orders ??= new ColumnOrder[64];
            short last = 0;
            while (r.NextField(ref last, out short id, out byte type))
            {
                switch (id)
                {
                    case 2 when type == ThriftType.List && placement is null:
                        int at = r.Position;
                        r.Skip(type);
                        placement = LeafPlacement.Placed(leaves, leaves.Interner.Schema(r.Since(at)), topLevel);
                        results = Rent(placement.Count);
                        break;
                    case 3 when type == ThriftType.I64:
                        rowCount = r.ReadI64();
                        hasRows = true;
                        break;
                    case 4 when type == ThriftType.List && placement is not null && !hasGroups:
                        if (!RowGroups(ref r, footer, placement, results!)) return false;
                        hasGroups = true;
                        break;
                    case 7 when type == ThriftType.List && orderCount < 0:
                        orderCount = r.ReadListHeader(out byte element);
                        if (element != ThriftType.Struct) return false;
                        if (orders.Length < orderCount) orders = t_orders = new ColumnOrder[orderCount];
                        for (int k = 0; k < orderCount; k++) orders[k] = FileMetaData.ReadColumnOrder(ref r);
                        break;
                    case 2 or 3 or 4 or 7 or 8: return false; // out of order, repeated, of another type; 8: encrypted
                    default:
                        r.Skip(type);
                        break;
                }
            }
            if (!hasRows || !hasGroups || placement is null || results is null) return false;
            // Bounds are min_value / max_value under the file's column orders (FooterBounds): a footer without them is
            // read parsed (the deprecated min / max of some types then count), a leaf of another order has none.
            if (orderCount < 0 && placement.Bounded) return false;
            ReadOnlySpan<ColumnOrder> read = orders.AsSpan(0, Math.Max(orderCount, 0));
            for (int i = 0; i < placement.Count; i++)
            {
                if (placement.Orders[i] is { } order && !FooterBounds.Typed(read, placement.LeafCount, placement.Ordinal[i], order))
                    results[i].Fold.MinUnknown = results[i].Fold.MaxUnknown = true;
            }
            Finish(placement, results, rowCount, footer);
            return true;
        }
        catch (ParquetFormatException)
        {
            return false;
        }

        // The row groups: per group, its chunks of the placed leaves, folded once its row count is read.
        static bool RowGroups(ref ThriftCompactReader r, ReadOnlySpan<byte> footer, LeafPlacement placement, LeafStatistics[] results)
        {
            int count = r.ReadListHeader(out byte element);
            if (element != ThriftType.Struct) return false;
            Statistic[] chunks = t_chunks is { } kept && kept.Length >= placement.Count ? kept : t_chunks = new Statistic[Math.Max(placement.Count, 16)];
            for (int g = 0; g < count; g++)
            {
                chunks.AsSpan(0, placement.Count).Clear();
                r.EnterStruct();
                long? rows = null;
                bool columns = false;
                short last = 0;
                while (r.NextField(ref last, out short id, out byte type))
                {
                    if (id == 1 && type == ThriftType.List && !columns)
                    {
                        if (!Columns(ref r, placement, chunks)) return false;
                        columns = true;
                    }
                    else if (id == 3 && type == ThriftType.I64) rows = r.ReadI64();
                    else r.Skip(type);
                }
                r.ExitStruct();
                if (rows is not long n || !columns) return false;
                for (int i = 0; i < placement.Count; i++)
                {
                    if (placement.Element[i] >= 0) Fold(ref results[i], chunks[i], n, placement, i, footer);
                }
            }
            return true;
        }

        // A row group's column chunks: one per schema leaf, each with its metadata; the placed leaves' read.
        static bool Columns(ref ThriftCompactReader r, LeafPlacement placement, Statistic[] chunks)
        {
            int count = r.ReadListHeader(out byte element);
            if (element != ThriftType.Struct || count != placement.LeafCount) return false;
            for (int c = 0; c < count; c++)
            {
                int[] wanted = placement.LeavesAt[c];
                r.EnterStruct();
                bool meta = false;
                short last = 0;
                while (r.NextField(ref last, out short id, out byte type))
                {
                    if (id == 3 && type == ThriftType.Struct && !meta)
                    {
                        meta = true;
                        if (wanted.Length == 0) r.Skip(type);
                        else if (!Chunk(ref r, placement.Utf8Paths[wanted[0]], wanted, chunks)) return false;
                    }
                    else r.Skip(type);
                }
                r.ExitStruct();
                if (!meta) return false;
            }
            return true;
        }

        // A chunk's metadata: its path (the leaf's, or the footer is not read in place) and its statistics.
        static bool Chunk(ref ThriftCompactReader r, byte[][] path, int[] wanted, Statistic[] chunks)
        {
            r.EnterStruct();
            bool pathRead = false;
            BoundBytes min = default, max = default;
            long? nulls = null;
            short last = 0;
            while (r.NextField(ref last, out short id, out byte type))
            {
                switch (id)
                {
                    case 3 when type == ThriftType.List && !pathRead:
                        if (!SamePath(ref r, path)) return false;
                        pathRead = true;
                        break;
                    case 12 when type == ThriftType.Struct:
                        Statistics(ref r, out min, out max, out nulls);
                        break;
                    default:
                        r.Skip(type);
                        break;
                }
            }
            r.ExitStruct();
            if (!pathRead) return false;
            foreach (int i in wanted) chunks[i] = new Statistic(min, max, nulls);
            return true;
        }

        static bool SamePath(ref ThriftCompactReader r, byte[][] path)
        {
            int count = r.ReadListHeader(out byte element);
            if (element != ThriftType.Binary || count != path.Length) return false;
            for (int i = 0; i < count; i++)
            {
                if (!r.ReadBinary().SequenceEqual(path[i])) return false;
            }
            return true;
        }

        // The min_value / max_value bounds (ranges of the footer) and the null count; the legacy min / max ignored.
        static void Statistics(ref ThriftCompactReader r, out BoundBytes min, out BoundBytes max, out long? nulls)
        {
            (min, max, nulls) = (default, default, null);
            r.EnterStruct();
            short last = 0;
            while (r.NextField(ref last, out short id, out byte type))
            {
                switch (id)
                {
                    case 3 when type == ThriftType.I64: nulls = r.ReadI64(); break;
                    case 5 when type == ThriftType.Binary: max = Here(ref r); break;
                    case 6 when type == ThriftType.Binary: min = Here(ref r); break;
                    default: r.Skip(type); break;
                }
            }
            r.ExitStruct();

            static BoundBytes Here(ref ThriftCompactReader r)
            {
                int length = r.ReadBinary().Length;
                return BoundBytes.At(r.Position - length, length);
            }
        }
    }

    /// <summary>
    /// Folds one row group's chunk of a leaf into its statistics (<see cref="LeafBoundsFold"/>): a bound that does not
    /// decode as the column's type (<see cref="Decode"/>) is none.
    /// </summary>
    private static void Fold(ref LeafStatistics result, in Statistic chunk, long rows, LeafPlacement placement, int i, ReadOnlySpan<byte> footer)
    {
        DeltaType type = placement.Types[i];
        ParquetSchemaElement leaf = placement.Schema[placement.Element[i]];
        BoundBytes min = chunk.Min.Present && Decode(chunk.Min, footer, type, leaf, out _) ? chunk.Min : default;
        BoundBytes max = chunk.Max.Present && Decode(chunk.Max, footer, type, leaf, out _) ? chunk.Max : default;
        result.Fold.Add(min, max, chunk.NullCount, nans: null, rows, placement.Orders[i], footer);
    }

    private static long Int32(ReadOnlySpan<byte> bytes, bool unsigned) =>
        unsigned ? BinaryPrimitives.ReadUInt32LittleEndian(bytes) : BinaryPrimitives.ReadInt32LittleEndian(bytes);

    /// <summary>Decodes a PLAIN-encoded bound; false when the physical type does not fit the column type.</summary>
    private static bool Decode(BoundBytes slice, ReadOnlySpan<byte> footer, DeltaType type, ParquetSchemaElement element, out Bound bound)
    {
        bound = default;
        ReadOnlySpan<byte> bytes = slice.In(footer);
        int? physical = element.PhysicalType;
        switch (type)
        {
            case DecimalType decimalType:
            {
                if (element.DecimalScale is null) return false;
                if (physical is not (1 or 2 or 6 or 7) || (physical is 1 && bytes.Length != 4) || (physical is 2 && bytes.Length != 8) || bytes.Length == 0)
                    return false;
                if (element.DecimalScale != decimalType.Scale) return false;
                bound = physical switch
                {
                    1 => new Bound { Kind = BoundKind.Integer, Integer = BinaryPrimitives.ReadInt32LittleEndian(bytes) },
                    2 => new Bound { Kind = BoundKind.Integer, Integer = BinaryPrimitives.ReadInt64LittleEndian(bytes) },
                    // Two's complement, big-endian: wider than 16 bytes only when the rest is sign extension, else a long decimal.
                    _ when TwosComplement.TryReadInt128(bytes, out Int128 unscaled) => new Bound { Kind = BoundKind.Integer, Integer = unscaled },
                    _ => new Bound { Kind = BoundKind.LongDecimal, Bytes = slice },
                };
                return true;
            }
            case PrimitiveType p:
                switch (p.Name)
                {
                    // An unsigned integer as its unsigned value (CONVERT reads UINT8, UINT16, UINT32 as the next wider type).
                    case PrimitiveType.Byte or PrimitiveType.Short or PrimitiveType.Integer or PrimitiveType.Date:
                        if (physical != 1 || bytes.Length != 4) return false;
                        bound = new Bound { Kind = BoundKind.Integer, Integer = Int32(bytes, element.IsUnsigned) };
                        return true;
                    case PrimitiveType.Long:
                        if (physical == 2 && bytes.Length == 8 && !element.IsUnsigned) bound = new Bound { Kind = BoundKind.Integer, Integer = BinaryPrimitives.ReadInt64LittleEndian(bytes) };
                        else if (physical == 1 && bytes.Length == 4) bound = new Bound { Kind = BoundKind.Integer, Integer = Int32(bytes, element.IsUnsigned) };
                        else return false; // (a UINT64 is no long)
                        return true;
                    case PrimitiveType.Float or PrimitiveType.Double:
                    {
                        double value;
                        if (physical == 4 && bytes.Length == 4) value = BinaryPrimitives.ReadSingleLittleEndian(bytes);
                        else if (physical == 5 && bytes.Length == 8) value = BinaryPrimitives.ReadDoubleLittleEndian(bytes);
                        else return false;
                        if (double.IsNaN(value)) return false;
                        bound = new Bound { Kind = BoundKind.Float, Float = value };
                        return true;
                    }
                    case PrimitiveType.Timestamp or PrimitiveType.TimestampNtz:
                    {
                        if (physical != 2 || bytes.Length != 8 || element.TimeUnit is not ParquetTimeUnit unit) return false;
                        long raw = BinaryPrimitives.ReadInt64LittleEndian(bytes);
                        Int128 micros = unit switch
                        {
                            ParquetTimeUnit.Millis => (Int128)raw * 1000,
                            ParquetTimeUnit.Micros => raw,
                            _ => unchecked(raw - (raw < 0 && raw % 1000 != 0 ? 1000 : 0)) / 1000, // floor
                        };
                        bound = new Bound { Kind = BoundKind.Integer, Integer = micros };
                        return true;
                    }
                    case PrimitiveType.String:
                        // A bound that is not valid UTF-8 (a cut inside a character) is not trusted.
                        if (physical != 6 || !Utf8.IsValid(bytes)) return false;
                        bound = new Bound { Kind = BoundKind.Utf8, Bytes = slice };
                        return true;
                }
                break;
        }
        return false;
    }

    /// <summary>
    /// Settles what is written for each leaf once every row group is folded, leaf by leaf: nothing where a row group
    /// has no chunk for it, every row null where the file has no such leaf.
    /// </summary>
    private static void Finish(LeafPlacement placement, LeafStatistics[] results, long rowCount, ReadOnlySpan<byte> footer)
    {
        for (int i = 0; i < placement.Count; i++)
        {
            ref LeafStatistics result = ref results[i];
            if (placement.Element[i] < 0)
            {
                // Not in the file: every row is null (an old file read with a newer schema has the same shape).
                result = default;
                result.NullCount = rowCount;
                result.HasNullCount = true;
                continue;
            }
            if (result.Missing)
            {
                result = default;
                continue;
            }
            LeafBoundsFold fold = result.Fold;
            (result.NullCount, result.HasNullCount) = (fold.NullCount, !fold.NullsUnknown);
            DeltaType type = placement.Types[i];
            if (!LeafPlacement.HasBounds(type)) continue;
            ParquetSchemaElement leaf = placement.Schema[placement.Element[i]];
            result.HasMin = fold.HasMin && Decode(fold.Min, footer, type, leaf, out result.Min) && Written(result.Min, type, isMax: false, footer);
            result.HasMax = fold.HasMax && Decode(fold.Max, footer, type, leaf, out result.Max) && Written(result.Max, type, isMax: true, footer);
        }

        // Whether a bound is written: not a non-finite float, not a string maximum longer than the prefix kept, not a
        // date or time beyond those the log's text holds (years 1 to 9999), as a checkpoint's typed statistics leave it out.
        static bool Written(in Bound bound, DeltaType type, bool isMax, ReadOnlySpan<byte> footer) => type switch
        {
            PrimitiveType { Name: PrimitiveType.Float or PrimitiveType.Double } => double.IsFinite(bound.Float),
            PrimitiveType { Name: PrimitiveType.String } => !isMax || Utf8Text.Utf16UnitEnd(bound.Bytes.In(footer), FileStatistics.StringPrefixLength) == bound.Bytes.Length,
            PrimitiveType { Name: PrimitiveType.Date } => bound.Day is not null,
            PrimitiveType { Name: PrimitiveType.Timestamp or PrimitiveType.TimestampNtz } => bound.Instant is not null,
            _ => true,
        };
    }

    /// <summary>
    /// The column chunks of a footer, found by path: in its Thrift objects (no views made) first at the leaf's ordinal,
    /// where a valid file has it, else (a footer built from its views alone, or one whose chunks name other paths)
    /// by search.
    /// </summary>
    private readonly struct Chunks(ParquetMetadata metadata, int leafCount)
    {
        private readonly FileMetaData? _thrift = metadata.Thrift;
        private readonly FooterBounds _bounds = new(metadata.Thrift?.ColumnOrders, leafCount);

        public int GroupCount => _thrift?.RowGroups.Length ?? metadata.RowGroups.Count;

        public long Rows(int group) => _thrift is { } thrift ? thrift.RowGroups[group].NumRows : metadata.RowGroups[group].RowCount;

        /// <summary>
        /// The chunk of the leaf in the group, its bounds those <see cref="FooterBounds"/> trusts (a footer of views
        /// alone: its <c>min_value</c> / <c>max_value</c>); false when the group has none.
        /// </summary>
        public bool TryGet(int group, int ordinal, ReadOnlySpan<string> path, BoundOrder? order, out Statistic statistic)
        {
            if (_thrift is { } thrift)
            {
                ColumnChunk[] columns = thrift.RowGroups[group].Columns;
                if ((uint)ordinal < (uint)columns.Length && columns[ordinal].MetaData is { } meta && Same(meta.PathInSchema, path))
                    return Found(meta, _bounds, ordinal, order, out statistic);
                foreach (ColumnChunk chunk in columns)
                {
                    if (chunk.MetaData is { } other && Same(other.PathInSchema, path)) return Found(other, _bounds, ordinal, order, out statistic);
                }
            }
            else
            {
                foreach (ParquetColumnChunk chunk in metadata.RowGroups[group].Columns)
                {
                    if (!Same(chunk.Path, path)) continue;
                    ParquetColumnStatistics? s = chunk.Statistics;
                    statistic = new Statistic(BoundBytes.Of(s?.Min), BoundBytes.Of(s?.Max), s?.NullCount);
                    return true;
                }
            }
            statistic = default;
            return false;

            static bool Found(ColumnMetaData meta, FooterBounds bounds, int ordinal, BoundOrder? order, out Statistic statistic)
            {
                var (min, max) = bounds.Pick(meta.Statistics, ordinal, order);
                statistic = new Statistic(BoundBytes.Of(min), BoundBytes.Of(max), meta.Statistics?.NullCount);
                return true;
            }

            static bool Same(IReadOnlyList<string> a, ReadOnlySpan<string> b)
            {
                if (a.Count != b.Length) return false;
                for (int i = 0; i < b.Length; i++)
                {
                    if (a[i] != b[i]) return false;
                }
                return true;
            }
        }
    }

    // ------------------------------------------------------------------
    // Values
    // ------------------------------------------------------------------

    internal enum BoundKind : byte { None, Integer, Float, Utf8, LongDecimal }

    /// <summary>
    /// A decoded bound: an integer (also dates, timestamps in microseconds, decimals unscaled), a float, UTF-8 bytes,
    /// or the big-endian bytes of a decimal wider than 128 bits; the bytes are the footer's own (an array of a parsed
    /// footer, or a range of its Thrift bytes).
    /// </summary>
    internal readonly struct Bound
    {
        public BoundKind Kind { get; init; }
        public Int128 Integer { get; init; }
        public double Float { get; init; }
        public BoundBytes Bytes { get; init; }

        public BigInteger Big(ReadOnlySpan<byte> footer) =>
            Kind == BoundKind.LongDecimal ? new BigInteger(Bytes.In(footer), isUnsigned: false, isBigEndian: true) : (BigInteger)Integer;

        /// <summary>The day of a date bound (days since the epoch); null when .NET holds no such date.</summary>
        public DateOnly? Day
        {
            get
            {
                Int128 day = IsoTemporal.UnixEpochDayNumber + Integer;
                return day >= DateOnly.MinValue.DayNumber && day <= DateOnly.MaxValue.DayNumber ? DateOnly.FromDayNumber((int)day) : null;
            }
        }

        /// <summary>
        /// The instant of a timestamp bound (microseconds since the epoch), cut down to milliseconds (readers allow for the
        /// cut); null when .NET holds no such time.
        /// </summary>
        public DateTime? Instant
        {
            get
            {
                Int128 micros = Integer;
                Int128 millis = micros / 1000 - (micros % 1000 < 0 ? 1 : 0); // floor
                return millis >= MinMillis && millis <= MaxMillis ? DateTime.UnixEpoch.AddMilliseconds((long)millis) : null;
            }
        }

        private static readonly long MinMillis = (DateTime.MinValue.Ticks - DateTime.UnixEpoch.Ticks) / TimeSpan.TicksPerMillisecond;
        private static readonly long MaxMillis = (DateTime.MaxValue.Ticks - DateTime.UnixEpoch.Ticks) / TimeSpan.TicksPerMillisecond;
    }
}
