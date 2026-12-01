using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.C;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Arrow.Interop;

// C Struct: ArrowArrayStream 
[StructLayout(LayoutKind.Sequential)]
public unsafe struct CArrowArrayStream
{
    public delegate* unmanaged[Cdecl]<CArrowArrayStream*, CArrowSchema*, int> get_schema;
    public delegate* unmanaged[Cdecl]<CArrowArrayStream*, CArrowArray*, int> get_next;
    public delegate* unmanaged[Cdecl]<CArrowArrayStream*, byte*> get_last_error;
    public delegate* unmanaged[Cdecl]<CArrowArrayStream*, void> release;
    public void* private_data;
}

public unsafe class ArrowStreamExporter(IEnumerator<RecordBatch> enumerator, Schema schema) : IDisposable
{
    private readonly IEnumerator<RecordBatch> _enumerator = enumerator;
    private readonly Schema _schema = schema;
    private bool _isDisposed;

    internal IntPtr _lastErrorPointer = IntPtr.Zero;

    /// <summary>
    /// Called with the schema and the C schema it was just exported to, before the consumer gets it (a consumer's own
    /// type names can be put in; the C schema is the consumer's, released by it).
    /// </summary>
    public Action<Schema, nint>? SchemaExported { get; init; }

    /// <summary>
    /// When true, each batch is exported with the schema's columns only, found by name (a batch may have more, in
    /// any order); the batch is still disposed whole once exported.
    /// </summary>
    public bool SelectByName { get; init; }

    /// <summary>The batch schema the last column indices were found for, and those indices.</summary>
    private Schema? _selectedFrom;
    private int[]? _selected;

    /// <summary>The indices of the exported schema's columns in the batch (null: the batch as it is).</summary>
    private int[]? Selection(RecordBatch batch)
    {
        if (!SelectByName) return null;
        if (ReferenceEquals(batch.Schema, _selectedFrom)) return _selected;
        var fields = _schema.FieldsList;
        var indices = new int[fields.Count];
        for (int i = 0; i < indices.Length; i++)
        {
            indices[i] = batch.Schema.GetFieldIndex(fields[i].Name);
            if (indices[i] < 0) throw new InvalidOperationException($"The batch has no column \"{fields[i].Name}\".");
        }
        (_selectedFrom, _selected) = (batch.Schema, indices);
        return indices;
    }

    // Export as C pointer
    public void Export(CArrowArrayStream* outStream)
    {
        outStream->get_schema = &GetSchemaStatic;
        outStream->get_next = &GetNextStatic;
        outStream->get_last_error = &GetLastErrorStatic;
        outStream->release = &ReleaseStatic;

        // GCHandle let GC not move or recycle data
        outStream->private_data = (void*)GCHandle.ToIntPtr(GCHandle.Alloc(this));
    }

    internal void SetLastError(string message)
    {
        if (_lastErrorPointer != IntPtr.Zero)
        {
            Marshal.FreeCoTaskMem(_lastErrorPointer);
        }
        _lastErrorPointer = Marshal.StringToCoTaskMemUTF8(message);
    }

    // --- Static Callbacks ---

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int GetSchemaStatic(CArrowArrayStream* stream, CArrowSchema* outSchema)
    {
        try
        {
            var exporter = GetExporter(stream);
            CArrowSchemaExporter.ExportSchema(exporter._schema, outSchema);
            exporter.SchemaExported?.Invoke(exporter._schema, (nint)outSchema);
            return 0; // Success
        }
        catch (Exception ex)
        {
            SafelySetLastError(stream, $"GetSchema Error: {ex.Message}");
            return 5;
        }
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int GetNextStatic(CArrowArrayStream* stream, CArrowArray* outArray)
    {
        try
        {
            var exporter = GetExporter(stream);

            if (exporter._enumerator.MoveNext())
            {
                // The stream consumes its batches: the export retains the buffers it hands on.
                using var batch = exporter._enumerator.Current;
                NativeMemoryLedger.SafePoint(); // the consumer pulls from a thread that may wait while room is made
                ArrowCExport.ExportRecordBatch(batch, exporter.Selection(batch), outArray);
            }
            else
            {
                // Indicate End of Stream
                *outArray = default;
            }
            return 0;
        }
        catch (Exception ex)
        {
            SafelySetLastError(stream, $"GetNext Error: {ex.Message}");
            return 5;
        }
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static byte* GetLastErrorStatic(CArrowArrayStream* stream)
    {
        if (stream == null || stream->private_data == null) return null;

        try
        {
            var handle = GCHandle.FromIntPtr((IntPtr)stream->private_data);

            if (handle.Target is ArrowStreamExporter exporter)
            {
                return (byte*)exporter._lastErrorPointer;
            }
        }
        catch
        {

        }

        return null;
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static void ReleaseStatic(CArrowArrayStream* stream)
    {
        if (stream == null) return;

        var ptr = (IntPtr)stream->private_data;
        if (ptr != IntPtr.Zero)
        {
            var handle = GCHandle.FromIntPtr(ptr);
            if (handle.IsAllocated)
            {
                var exporter = (ArrowStreamExporter)handle.Target!;
                exporter.Dispose();
                handle.Free();
            }
            stream->private_data = null;
        }

        stream->release = null;
    }

    // --- Helper Methods ---

    private static ArrowStreamExporter GetExporter(CArrowArrayStream* stream)
    {
        var handle = GCHandle.FromIntPtr((IntPtr)stream->private_data);
        return (ArrowStreamExporter)handle.Target!;
    }

    private static void SafelySetLastError(CArrowArrayStream* stream, string message)
    {
        if (stream == null || stream->private_data == null) return;
        try
        {
            var handle = GCHandle.FromIntPtr((IntPtr)stream->private_data);
            if (handle.Target is ArrowStreamExporter exp)
            {
                exp.SetLastError(message);
            }
        }
        catch { }
    }

    public void Dispose()
    {
        if (_isDisposed) return;

        if (_lastErrorPointer != IntPtr.Zero)
        {
            Marshal.FreeCoTaskMem(_lastErrorPointer);
            _lastErrorPointer = IntPtr.Zero;
        }

        _enumerator.Dispose();
        _isDisposed = true;

        GC.SuppressFinalize(this);
    }
}