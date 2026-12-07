using System.Buffers;
using System.Runtime.InteropServices;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Encodings;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// A column's row index over the stripe being written (its <c>ROW_INDEX</c> stream): per row group, the positions of
/// the column's streams where the group starts (the PRESENT stream's apart: they are kept only when the stripe has a
/// null) and the group's statistics, gathered as the groups go and written out when the stripe ends. Native memory only.
/// </summary>
internal sealed class OrcRowIndex : IDisposable
{
    /// <summary>The PRESENT stream's position values: a compressed stream's 2, the byte runs' count, the bits of the open byte.</summary>
    public const int PresentSlots = 4;

    /// <summary>The most position values the column's own streams take (a timestamp's two compressed integer runs).</summary>
    public const int OwnSlots = 6;

    private const int Slots = PresentSlots + OwnSlots;

    private readonly NativeArray<long> _positions = new(0);
    private readonly NativeArray<int> _statisticsEnds = new(0);
    private readonly NativeBufferWriter _statistics = new(256), _message = new(256);
    private int _groups, _statisticsCount;

    /// <summary>The groups begun in the stripe.</summary>
    public int Groups => _groups;

    /// <summary>The native memory it holds.</summary>
    public long HeldBytes => 8L * _positions.Capacity + 4L * _statisticsEnds.Capacity + _statistics.Capacity + _message.Capacity;

    /// <summary>Begins a row group; returns its number in the stripe.</summary>
    public int Begin()
    {
        int group = _groups++;
        if (_positions.Capacity < _groups * Slots) _positions.Grow(Math.Max(16, _groups) * Slots, group * Slots);
        _positions.AsSpan(group * Slots, Slots).Clear();
        return group;
    }

    /// <summary>Where group <paramref name="group"/>'s PRESENT position goes.</summary>
    public Span<long> Present(int group) => _positions.AsSpan(group * Slots, PresentSlots);

    /// <summary>Where group <paramref name="group"/>'s positions of the column's own streams go.</summary>
    public Span<long> Own(int group) => _positions.AsSpan(group * Slots + PresentSlots, OwnSlots);

    /// <summary>The statistics of the next group (groups' statistics come in their order).</summary>
    public void AddStatistics(OrcStatisticsBuilder statistics)
    {
        statistics.Write(new ProtobufWriter(_statistics), 2);
        if (_statisticsEnds.Capacity <= _statisticsCount) _statisticsEnds.Grow(Math.Max(16, _statisticsCount + 1), _statisticsCount);
        _statisticsEnds[_statisticsCount++] = _statistics.WrittenCount;
    }

    /// <summary>
    /// Writes the <c>RowIndex</c> message into <paramref name="stream"/>: an entry per group, its positions (the first
    /// <paramref name="present"/> PRESENT values, then <paramref name="own"/> of the column's own) and statistics.
    /// </summary>
    public void WriteTo(OrcOutStream stream, int present, int own)
    {
        if (_statisticsCount != _groups) throw new InvalidOperationException($"The row index has {_groups} groups but statistics of {_statisticsCount}.");
        _message.ResetWrittenCount();
        var proto = new ProtobufWriter(_message);
        Span<ulong> positions = stackalloc ulong[Slots];
        int start = 0;
        for (int g = 0; g < _groups; g++)
        {
            int entry = proto.Begin(1);
            ReadOnlySpan<ulong> stored = MemoryMarshal.Cast<long, ulong>(_positions.AsSpan(g * Slots, Slots));
            stored[..present].CopyTo(positions);
            stored.Slice(PresentSlots, own).CopyTo(positions[present..]);
            proto.Packed(1, positions[..(present + own)]);
            int end = _statisticsEnds[g];
            _message.Write(_statistics.WrittenSpan[start..end]);
            start = end;
            proto.End(entry);
        }
        stream.Write(_message.WrittenSpan);
    }

    /// <summary>
    /// Makes the positions <see cref="OrcOutStream.Provisional"/> (taken while chunks were being compressed) the offsets
    /// of the chunks they name in <paramref name="streams"/> (the column's, by their tags; finished).
    /// </summary>
    public void Resolve(IReadOnlyList<OrcOutStream> streams)
    {
        Span<long> positions = _positions.AsSpan(0, _groups * Slots);
        for (int i = 0; i < positions.Length; i++)
        {
            if (positions[i] < 0) positions[i] = OrcOutStream.Resolve(positions[i], streams);
        }
    }

    /// <summary>Empties it for the next stripe, keeping its memory.</summary>
    public void Reset()
    {
        _groups = _statisticsCount = 0;
        _statistics.ResetWrittenCount();
    }

    public void Dispose()
    {
        _positions.Dispose();
        _statisticsEnds.Dispose();
        _statistics.Dispose();
        _message.Dispose();
    }
}
