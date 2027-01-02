using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Arrow.Ipc;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Compression;
using Microsoft.Win32.SafeHandles;

namespace Kaminari.Sazanami.Arrow.Spilling;

/// <summary>
/// A temporary file of record batches that make room in memory: the buffers of each, compressed once there are many, one behind another, with where they lie kept in memory
/// (<see cref="SpilledBatch"/>), as no one but this process reads them. Batches are written and read by any number of threads at once.
/// </summary>
/// <remarks>
/// The file has no name any more once it is open (on Windows the system deletes it as it is closed), so that nothing stays behind a process that ends in any way.
/// </remarks>
internal sealed unsafe class SpillFile : IDisposable
{
    private const int Alignment = NativeMemoryPool.Alignment;

    private readonly string _directory;
    private readonly SafeFileHandle _file;
    private readonly long _asTheyAre;
    private long _end;
    private int _disposed;

    private static long s_stored; // of all files there are

    /// <param name="directory">Where the file is made; the directory is made too where it is not there.</param>
    /// <param name="asTheyAre">The bytes up to which the files of the process hold buffers as they are: what the system can keep of them in memory, where they cost no more than two copies. Beyond, buffers are compressed.</param>
    /// <remarks>
    /// (Linux makes threads wait that write more than a small part of the memory a container has left, one at a time with the file locked: TPC-DS Q51 over SF10 in a container of 1 GB took 3 to 6 s, compressed 2.3.
    /// With memory for the files compressing them costs a tenth of the time.)
    /// </remarks>
    /// <exception cref="IOException">No file can be made there.</exception>
    public SpillFile(string directory, long asTheyAre = long.MaxValue)
    {
        (_directory, _asTheyAre) = (directory, asTheyAre);
        string path = Path.Combine(directory, $"kaminari-{Environment.ProcessId}-{Guid.NewGuid():N}.spill");
        try
        {
            Directory.CreateDirectory(directory);
            _file = File.OpenHandle(path, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.Delete, OperatingSystem.IsWindows() ? FileOptions.DeleteOnClose : FileOptions.None);
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            throw new IOException($"Rows that do not fit into memory are written to a temporary file, and none can be made in '{directory}': {e.Message} Name another directory for them.", e);
        }
        if (OperatingSystem.IsWindows()) return;
        try
        {
            File.Delete(path);
        }
        catch
        {
            _file.Dispose();
            throw;
        }
    }

    /// <summary>Where files go unless told: a directory on a disk. (On Linux the one for temporary files is often memory itself.)</summary>
    public static string DefaultDirectory { get; } = !OperatingSystem.IsWindows() && Directory.Exists("/var/tmp") ? "/var/tmp" : Path.GetTempPath();

    /// <summary>The bytes written.</summary>
    public long Bytes => Volatile.Read(ref _end);

    /// <summary>Writes a batch, which stays the caller's. Its arrays start at the first value of their buffers, which are written whole: one made for this, not a part of a larger one.</summary>
    /// <exception cref="ArgumentException">An array is a part of another one.</exception>
    /// <exception cref="IOException">The file cannot be written: the disk may be full.</exception>
    public SpilledBatch Write(RecordBatch batch)
    {
        long bytes = 0, most = 0, stored = 0;
        bool packs = Volatile.Read(ref s_stored) >= _asTheyAre;
        for (int c = 0; c < batch.ColumnCount; c++) Count(batch.Column(c).Data);
        var columns = new SpilledColumn[batch.ColumnCount];
        byte* to = NativeMemoryPool.Alloc(Math.Max(1, most));
        try
        {
            for (int c = 0; c < columns.Length; c++)
            {
                long start = bytes, at = stored;
                SpilledArray array = Add(batch.Column(c).Data);
                columns[c] = new(array, start, bytes - start, at, stored - at);
            }
            long place = Interlocked.Add(ref _end, stored) - stored;
            Interlocked.Add(ref s_stored, stored);
            try
            {
                for (long done = 0; done < stored;)
                {
                    int length = (int)Math.Min(stored - done, 1 << 30);
                    RandomAccess.Write(_file, new ReadOnlySpan<byte>(to + done, length), place + done);
                    done += length;
                }
            }
            catch (IOException e)
            {
                throw new IOException($"Rows that do not fit into memory could not be written to a temporary file in '{_directory}', after {place >> 20} MiB: {e.Message} The disk may be full: make room there, or name another directory for them.", e);
            }
            return new(batch.Length, bytes, place, stored, columns);
        }
        finally
        {
            NativeMemoryPool.Free(to);
        }

        void Count(ArrayData data)
        {
            if (data.Offset != 0) throw new ArgumentException($"A part of a {data.DataType.Name} array, from its value {data.Offset} on, is not written: only whole ones are.", nameof(batch));
            foreach (ArrowBuffer buffer in data.Buffers ?? []) most += Most(buffer.Length);
            foreach (ArrayData child in data.Children ?? []) Count(child);
            if (data.Dictionary is not null) Count(data.Dictionary);
        }

        SpilledArray Add(ArrayData data)
        {
            var buffers = new SpilledBuffer[data.Buffers?.Length ?? 0];
            for (int b = 0; b < buffers.Length; b++)
            {
                ReadOnlySpan<byte> values = data.Buffers![b].Span;
                int length = Pack(values, new(to + stored, (int)Most(values.Length)), packs);
                buffers[b] = new(bytes, values.Length, stored, length);
                bytes += Aligned(values.Length);
                stored += length;
            }
            return new(data.DataType, data.Length, data.NullCount, buffers, [.. (data.Children ?? []).Select(Add)], data.Dictionary is null ? null : Add(data.Dictionary));
        }
    }

    /// <summary>The bytes of a buffer from which on it is compressed, and up to which.</summary>
    private const int LeastPacked = 256, MostPacked = 1 << 30;

    private static long Aligned(long bytes) => (bytes + Alignment - 1) & -Alignment;

    /// <summary>The bytes that a buffer may take in the file, while it is not known what it does.</summary>
    private static long Most(int bytes) => bytes is >= LeastPacked and <= MostPacked ? Lz4Block.MaxCompressedLength(bytes) : bytes;

    /// <summary>Writes a buffer's bytes, compressed where that saves an eighth of them: as many as they are, they are as they were.</summary>
    private static int Pack(ReadOnlySpan<byte> values, Span<byte> to, bool packs)
    {
        if (values.Length is >= LeastPacked and <= MostPacked && packs)
        {
            int packed = Lz4Block.Compress(values, to);
            if (packed <= values.Length - values.Length / 8) return packed;
        }
        values.CopyTo(to);
        return values.Length;
    }


    /// <summary>The batch written as <paramref name="batch"/>, in memory of its own: all its columns, or those <paramref name="columns"/> names, under <paramref name="schema"/>'s fields.</summary>
    /// <exception cref="IOException">The file cannot be read.</exception>
    public RecordBatch Read(SpilledBatch batch, Schema schema, ReadOnlySpan<int> columns = default)
    {
        bool whole = columns.IsEmpty;
        int count = whole ? batch.Columns.Length : columns.Length;
        var arrays = new IArrowArray[count];
        IpcBodyMemory memory = new();
        try
        {
            if (whole)
            {
                byte* at = memory.Allocate(batch.Bytes);
                Fill(batch.Columns, batch.Stored, batch.Start, at, 0);
                for (int c = 0; c < count; c++) arrays[c] = ArrowArrayFactory.BuildArray(Array(batch.Columns[c].Array, at).ToArrayData());
            }
            else
            {
                for (int c = 0; c < count; c++)
                {
                    SpilledColumn column = batch.Columns[columns[c]];
                    byte* at = memory.Allocate(column.Bytes);
                    Fill([column], column.Stored, batch.Start + column.At, at - column.Start, column.At);
                    arrays[c] = ArrowArrayFactory.BuildArray(Array(column.Array, at - column.Start).ToArrayData());
                }
            }
            return new(schema, arrays, batch.Rows);
        }
        catch
        {
            foreach (IArrowArray? array in arrays) array?.Dispose();
            throw;
        }
        finally
        {
            memory.Sealed();
        }

        IpcArray Array(SpilledArray array, byte* start) => new(array.Type, array.Length, array.NullCount,
            [.. array.Buffers.Select(b => b.Length == 0 ? IpcSlice.Empty : new(memory, (nint)(start + b.Start), b.Length))],
            [.. array.Children.Select(child => Array(child, start))], array.Dictionary is null ? null : Array(array.Dictionary, start));
    }

    /// <summary>Reads some columns of a batch that lie one behind another, <paramref name="stored"/> bytes of the file from <paramref name="from"/> on, which are the batch's from <paramref name="first"/> on, to where they lie in the batch that begins at <paramref name="to"/>.</summary>
    private void Fill(ReadOnlySpan<SpilledColumn> columns, long stored, long from, byte* to, long first)
    {
        byte* packed = NativeMemoryPool.Alloc(Math.Max(1, stored));
        try
        {
            Fill(packed, stored, from);
            foreach (SpilledColumn column in columns) Unpack(column.Array);
        }
        finally
        {
            NativeMemoryPool.Free(packed);
        }

        void Unpack(SpilledArray array)
        {
            foreach (SpilledBuffer buffer in array.Buffers)
            {
                ReadOnlySpan<byte> there = new(packed + (buffer.At - first), buffer.Stored);
                Span<byte> values = new(to + buffer.Start, (int)Math.Min(int.MaxValue, Aligned(buffer.Length)));
                if (buffer.Stored == buffer.Length) there.CopyTo(values);
                else if (Lz4Block.Decompress(there, values[..buffer.Length]) != buffer.Length) throw new IOException($"A temporary file in '{_directory}' does not hold what was written to it.");
                values[buffer.Length..].Clear();
            }
            foreach (SpilledArray child in array.Children) Unpack(child);
            if (array.Dictionary is not null) Unpack(array.Dictionary);
        }
    }

    private void Fill(byte* to, long bytes, long from)
    {
        for (long done = 0; done < bytes;)
        {
            int read = RandomAccess.Read(_file, new Span<byte>(to + done, (int)Math.Min(bytes - done, 1 << 30)), from + done);
            if (read == 0) throw new IOException($"A temporary file in '{_directory}' ends at {from + done} bytes, before the rows written to it do.");
            done += read;
        }
    }

    /// <summary>Lets go of the file, and its place on the disk: once no batch of it is read any more.</summary>
    public void Dispose()
    {
        _file.Dispose();
        if (Interlocked.Exchange(ref _disposed, 1) == 0) Interlocked.Add(ref s_stored, -Bytes);
    }
}

/// <summary>Where a batch lies in its file.</summary>
/// <param name="Rows">Its rows.</param>
/// <param name="Bytes">Its bytes in memory.</param>
/// <param name="Start">Its first byte in the file.</param>
/// <param name="Stored">Its bytes there.</param>
/// <param name="Columns">Its columns.</param>
internal sealed record SpilledBatch(int Rows, long Bytes, long Start, long Stored, SpilledColumn[] Columns);

/// <summary>A column of a batch in a file: its array, whose buffers lie from <paramref name="Start"/> on in the batch, <paramref name="Bytes"/> in all; of what is stored of the batch they are <paramref name="Stored"/> bytes from <paramref name="At"/> on.</summary>
internal readonly record struct SpilledColumn(SpilledArray Array, long Start, long Bytes, long At, long Stored);

/// <summary>An array of a batch in a file.</summary>
internal sealed record SpilledArray(IArrowType Type, int Length, int NullCount, SpilledBuffer[] Buffers, SpilledArray[] Children, SpilledArray? Dictionary);

/// <summary>A buffer's first byte in its batch, and its bytes; and the same of what is stored of it: as many bytes, and it is stored as it is, else compressed (<see cref="Lz4Block"/>).</summary>
internal readonly record struct SpilledBuffer(long Start, int Length, long At, int Stored);
