using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Kaminari.Sazanami.Marshalling;

namespace Kaminari.Sazanami.Arrow.Compute;

/// <summary>
/// The values of a string or binary array (offsets, large offsets, views, fixed size) read in a loop: the layout
/// resolved once, not tested per value as <see cref="ArrowBytes.Of"/> tests it; a view's data buffer kept while values
/// share it. Value <c>i</c> is the array's own (its offset counted); a null slot reads as whatever it holds.
/// </summary>
internal ref struct ArrowByteValues
{
    private enum Layout { Offsets, LargeOffsets, Views, Fixed }

    private readonly Layout _layout;
    private readonly ReadOnlySpan<int> _offsets;
    private readonly ReadOnlySpan<long> _largeOffsets;
    private readonly ReadOnlySpan<ArrowStringView> _views;
    private readonly ReadOnlySpan<byte> _data;
    private readonly int _width;
    private readonly BinaryViewArray? _viewArray;
    private ReadOnlySpan<byte> _buffer;
    private int _bufferIndex;

    /// <exception cref="NotSupportedException">The array is not a string or binary array.</exception>
    public ArrowByteValues(IArrowArray array)
    {
        _bufferIndex = -1;
        switch (array)
        {
            case BinaryArray b:
                _layout = Layout.Offsets;
                _offsets = b.ValueOffsets;
                _data = b.ValueBuffer.Span;
                break;
            case LargeBinaryArray b:
                _layout = Layout.LargeOffsets;
                _largeOffsets = b.ValueOffsets;
                _data = b.ValueBuffer.Span;
                break;
            case BinaryViewArray b:
                _layout = Layout.Views;
                _viewArray = b;
                _views = MemoryMarshal.Cast<byte, ArrowStringView>(b.ViewsBuffer.Span).Slice(b.Offset, b.Length);
                break;
            case FixedSizeBinaryArray f:
                _layout = Layout.Fixed;
                _width = ((Apache.Arrow.Types.FixedSizeBinaryType)f.Data.DataType).ByteWidth;
                _data = f.ValueBuffer.Span.Slice(f.Offset * _width, f.Length * _width);
                break;
            default:
                throw new NotSupportedException($"{array.Data.DataType.Name} holds no strings or binaries.");
        }
    }

    /// <summary>The bytes of value <paramref name="i"/>.</summary>
    public ReadOnlySpan<byte> Get(int i)
    {
        switch (_layout)
        {
            case Layout.Offsets:
                {
                    int start = _offsets[i];
                    return _data.Slice(start, _offsets[i + 1] - start);
                }
            case Layout.Views:
                {
                    ref readonly ArrowStringView view = ref _views[i];
                    int length = view.Length;
                    if (length <= 12) return MemoryMarshal.CreateReadOnlySpan(ref Unsafe.Add(ref Unsafe.As<ArrowStringView, byte>(ref Unsafe.AsRef(in view)), 4), length);
                    if (view.BufferIndex != _bufferIndex)
                    {
                        _bufferIndex = view.BufferIndex;
                        _buffer = _viewArray!.DataBuffer(_bufferIndex).Span;
                    }
                    return _buffer.Slice(view.Offset, length);
                }
            case Layout.LargeOffsets:
                {
                    long start = _largeOffsets[i];
                    return _data.Slice(checked((int)start), checked((int)(_largeOffsets[i + 1] - start)));
                }
            default:
                return _data.Slice(i * _width, _width);
        }
    }
}
