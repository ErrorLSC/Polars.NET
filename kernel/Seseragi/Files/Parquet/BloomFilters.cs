using System.IO.Hashing;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet.Encryption;
using Kaminari.Seseragi.Files.Parquet.Metadata;

namespace Kaminari.Seseragi.Files.Parquet;

/// <summary>
/// The Bloom filters of some of a file's column chunks, loaded for one reader's plan (nearby ones in one read), their
/// bitsets in native memory until this is disposed. A filter that is missing, lies outside the file, is not a split
/// block filter of XXH64 hashes over uncompressed bits, or does not parse, is taken as absent: it then rules nothing out.
/// </summary>
internal sealed class BloomFilters(ParquetFile file) : IDisposable
{
    private const int MaxBytes = 128 << 20;
    private const int HeaderGuess = 64; // a header takes about 15 bytes; writers that give no length are read in two steps

    private readonly Dictionary<(int Group, int Leaf), SplitBlockBloomFilter?> _filters = [];

    /// <summary>The filter of a chunk loaded before (null when it has none or it is unusable).</summary>
    public SplitBlockBloomFilter? Get(int group, int leaf) => _filters.GetValueOrDefault((group, leaf));

    /// <summary>Whether a chunk's metadata points at a Bloom filter.</summary>
    public bool Has(int group, int leaf) => file.Thrift.RowGroups[group].Columns[leaf].MetaData?.BloomFilterOffset is long offset && offset >= 0;

    /// <summary>The hash a value's PLAIN bytes have in a Parquet Bloom filter (XXH64, seed 0).</summary>
    public static ulong Hash(ReadOnlySpan<byte> plain) => XxHash64.HashToUInt64(plain);

    /// <summary>Loads the filters of <paramref name="chunks"/> not loaded yet.</summary>
    public async ValueTask LoadAsync(IEnumerable<(int Group, int Leaf)> chunks, bool useAsync, CancellationToken ct)
    {
        List<(long Start, int Length, (int, int) Key)> wanted = [];
        foreach (var key in chunks.Distinct())
        {
            if (_filters.ContainsKey(key)) continue;
            ColumnMetaData? meta = file.Thrift.RowGroups[key.Group].Columns[key.Leaf].MetaData;
            long length = file.Source.Length;
            if (meta?.BloomFilterOffset is long offset && offset >= 0 && offset < length)
            {
                int bytes = meta.BloomFilterLength is int l && l > 0 && l <= MaxBytes + 1024 && offset <= length - l ? l : (int)Math.Min(HeaderGuess, length - offset);
                wanted.Add((offset, bytes, key));
            }
            else _filters[key] = null;
        }
        if (wanted.Count == 0) return;
        // One read for filters that lie close together; small, and read while planning (under the dataset's place for
        // it): whole, one after another.
        using var reads = new CoalescedReads([.. wanted.Select(w => (w.Start, (long)w.Length))]);
        await reads.ReadAsync(file.Source, ParquetFile.EndedEarly, null, 0, useAsync, ct, parallel: 1).ConfigureAwait(false);
        for (int i = 0; i < wanted.Count; i++)
        {
            var (at, _, key) = wanted[i];
            _filters[key] = await LoadAsync(key, reads.Memory(i), at, useAsync, ct).ConfigureAwait(false);
        }
    }

    /// <summary>The filter of a chunk from the bytes read at its offset: in plain, or (an encrypted chunk) as two modules.</summary>
    private async ValueTask<SplitBlockBloomFilter?> LoadAsync((int Group, int Leaf) key, ReadOnlyMemory<byte> bytes, long offset, bool useAsync, CancellationToken ct)
    {
        if (file.Decryptor is not { } decryptor) return await ParseAsync(bytes, offset, useAsync, ct).ConfigureAwait(false);
        RowGroup group = file.Thrift.RowGroups[key.Group];
        using ColumnDecryptor? crypto = decryptor.TryForChunk(group.Columns[key.Leaf], group.Ordinal ?? key.Group, key.Leaf, out bool missing);
        if (missing) return null; // without the chunk's key its filter rules nothing out
        if (crypto is null) return await ParseAsync(bytes, offset, useAsync, ct).ConfigureAwait(false);
        try
        {
            BloomFilterHeader header;
            int headerStored;
            using (Module headerModule = await ModuleAtAsync(bytes, offset, useAsync, ct).ConfigureAwait(false))
            {
                headerStored = headerModule.Length;
                using var plain = new NativeByteBuffer(crypto.PlainLength(ParquetModule.BloomFilterHeader, headerModule.Span));
                if (!crypto.TryDecrypt(ParquetModule.BloomFilterHeader, -1, headerModule.Span, plain.Span)) throw crypto.WrongKey();
                header = BloomFilterHeader.Parse(plain.Span, out _);
            }
            if (header.Algorithm != 1 || header.Hash != 1 || header.Compression != 1) return null;
            int n = header.NumBytes;
            if (n <= 0 || n > MaxBytes || n % SplitBlockBloomFilter.BlockBytes != 0) return null;
            ReadOnlyMemory<byte> rest = bytes.Length > headerStored ? bytes[headerStored..] : ReadOnlyMemory<byte>.Empty;
            using Module bitsetModule = await ModuleAtAsync(rest, offset + headerStored, useAsync, ct).ConfigureAwait(false);
            if (crypto.PlainLength(ParquetModule.BloomFilterBitset, bitsetModule.Span) != n) return null;
            var filter = SplitBlockBloomFilter.Unwritten(n);
            bool opened = false;
            try
            {
                opened = crypto.TryDecrypt(ParquetModule.BloomFilterBitset, -1, bitsetModule.Span, filter.Memory.Span);
            }
            finally
            {
                if (!opened) filter.Dispose();
            }
            return opened ? filter : throw crypto.WrongKey();
        }
        catch (ParquetFormatException)
        {
            return null; // a damaged filter is no filter
        }
    }

    /// <summary>An encrypted module read into native memory: its stored bytes.</summary>
    private readonly record struct Module(NativeByteBuffer Buffer, int Length) : IDisposable
    {
        public ReadOnlySpan<byte> Span => Buffer.Span[..Length];

        public void Dispose() => Buffer.Release();
    }

    /// <summary>The encrypted module at <paramref name="offset"/> (its length first), from <paramref name="bytes"/> read there when they hold it.</summary>
    private async ValueTask<Module> ModuleAtAsync(ReadOnlyMemory<byte> bytes, long offset, bool useAsync, CancellationToken ct)
    {
        long available = file.Source.Length - offset;
        var module = new NativeByteBuffer(4);
        try
        {
            if (bytes.Length >= 4) bytes.Span[..4].CopyTo(module.Span);
            else if (available < 4) throw new ParquetFormatException("An encrypted Bloom filter runs past the end of the file.");
            else await RandomAccessReads.ReadExactlyAsync(file.Source, offset, module.Memory[..4], useAsync, ParquetFile.EndedEarly, ct).ConfigureAwait(false);
            int stored = ModuleCipher.StoredLength(module.Span[..4], Math.Min(available, MaxBytes + 1024), "a Bloom filter");
            module.EnsureCapacity(stored);
            if (bytes.Length >= stored) bytes.Span[..stored].CopyTo(module.Span);
            else await RandomAccessReads.ReadExactlyAsync(file.Source, offset, module.Memory[..stored], useAsync, ParquetFile.EndedEarly, ct).ConfigureAwait(false);
            return new Module(module, stored);
        }
        catch
        {
            module.Release();
            throw;
        }
    }

    /// <summary>A filter from its header and bitset at <paramref name="offset"/>; reads the bitset when only the header came.</summary>
    private async ValueTask<SplitBlockBloomFilter?> ParseAsync(ReadOnlyMemory<byte> bytes, long offset, bool useAsync, CancellationToken ct)
    {
        BloomFilterHeader header;
        int headerLength;
        try
        {
            header = BloomFilterHeader.Parse(bytes.Span, out headerLength);
        }
        catch (ParquetFormatException)
        {
            return null;
        }
        // Members by field id: algorithm BLOCK = 1, hash XXHASH = 1, compression UNCOMPRESSED = 1.
        if (header.Algorithm != 1 || header.Hash != 1 || header.Compression != 1) return null;
        int n = header.NumBytes;
        if (n <= 0 || n > MaxBytes || n % SplitBlockBloomFilter.BlockBytes != 0 || offset + headerLength > file.Source.Length - n) return null;
        var filter = SplitBlockBloomFilter.Unwritten(n);
        try
        {
            if (bytes.Length >= headerLength + n) bytes.Slice(headerLength, n).CopyTo(filter.Memory);
            else await RandomAccessReads.ReadExactlyAsync(file.Source, offset + headerLength, filter.Memory, useAsync, ParquetFile.EndedEarly, ct).ConfigureAwait(false);
            return filter;
        }
        catch
        {
            filter.Dispose();
            throw;
        }
    }

    /// <summary>Frees the filters' bitsets.</summary>
    public void Dispose()
    {
        foreach (SplitBlockBloomFilter? filter in _filters.Values) filter?.Dispose();
        _filters.Clear();
    }
}
