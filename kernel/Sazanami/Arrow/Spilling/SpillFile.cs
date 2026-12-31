using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Arrow.Ipc;
using Kaminari.Sazanami.Buffers;
using Microsoft.Win32.SafeHandles;

namespace Kaminari.Sazanami.Arrow.Spilling;

/// <summary>
/// A temporary file of record batches that make room in memory: the buffers of each as they are, one behind another, with where they lie kept in memory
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
    private long _end;

    /// <param name="directory">Where the file is made; the directory is made too where it is not there.</param>
    /// <exception cref="IOException">No file can be made there.</exception>
    public SpillFile(string directory)
    {
        _directory = directory;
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
        List<ReadOnlyMemory<byte>> parts = [];
        long length = 0;
        var columns = new SpilledColumn[batch.ColumnCount];
        for (int c = 0; c < columns.Length; c++)
        {
            long start = length;
            SpilledArray array = Add(batch.Column(c).Data);
            columns[c] = new(array, start, length - start);
        }
        long at = Interlocked.Add(ref _end, length) - length;
        if (length > 0)
        {
            try
            {
                RandomAccess.Write(_file, parts, at);
            }
            catch (IOException e)
            {
                throw new IOException($"Rows that do not fit into memory could not be written to a temporary file in '{_directory}', after {at >> 20} MiB: {e.Message} The disk may be full: make room there, or name another directory for them.", e);
            }
        }
        return new(batch.Length, at, length, columns);

        SpilledArray Add(ArrayData data)
        {
            if (data.Offset != 0) throw new ArgumentException($"A part of a {data.DataType.Name} array, from its value {data.Offset} on, is not written: only whole ones are.", nameof(batch));
            var buffers = new SpilledBuffer[data.Buffers?.Length ?? 0];
            for (int b = 0; b < buffers.Length; b++)
            {
                ReadOnlyMemory<byte> bytes = data.Buffers![b].Memory;
                buffers[b] = new(length, bytes.Length);
                if (bytes.IsEmpty) continue;
                parts.Add(bytes);
                length += bytes.Length;
                int rest = (int)(-length & (Alignment - 1));
                if (rest == 0) continue;
                parts.Add(s_zeros[..rest]);
                length += rest;
            }
            return new(data.DataType, data.Length, data.NullCount, buffers, [.. (data.Children ?? []).Select(Add)], data.Dictionary is null ? null : Add(data.Dictionary));
        }
    }

    private static readonly ReadOnlyMemory<byte> s_zeros = PointerMemory.Of(IpcZeros.Instance.Pointer, Alignment);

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
                Fill(at, batch.Bytes, batch.Start);
                for (int c = 0; c < count; c++) arrays[c] = ArrowArrayFactory.BuildArray(Array(batch.Columns[c].Array, at).ToArrayData());
            }
            else
            {
                for (int c = 0; c < count; c++)
                {
                    SpilledColumn column = batch.Columns[columns[c]];
                    byte* at = memory.Allocate(column.Bytes);
                    Fill(at, column.Bytes, batch.Start + column.Start);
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
    public void Dispose() => _file.Dispose();
}

/// <summary>Where a batch lies in its file.</summary>
/// <param name="Rows">Its rows.</param>
/// <param name="Start">Its first byte in the file.</param>
/// <param name="Bytes">Its bytes there.</param>
/// <param name="Columns">Its columns.</param>
internal sealed record SpilledBatch(int Rows, long Start, long Bytes, SpilledColumn[] Columns);

/// <summary>A column of a batch in a file: its array, whose buffers lie from <paramref name="Start"/> on in the batch, <paramref name="Bytes"/> in all.</summary>
internal readonly record struct SpilledColumn(SpilledArray Array, long Start, long Bytes);

/// <summary>An array of a batch in a file.</summary>
internal sealed record SpilledArray(IArrowType Type, int Length, int NullCount, SpilledBuffer[] Buffers, SpilledArray[] Children, SpilledArray? Dictionary);

/// <summary>A buffer's first byte in its batch, and its bytes.</summary>
internal readonly record struct SpilledBuffer(long Start, int Length);
