using System.Runtime.CompilerServices;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.Parquet.Schema;

namespace Kaminari.Seseragi.Files.Parquet.Reading;

/// <summary>
/// Builds nested columns from Dremel levels: after the leaves of a column read a batch of records (their values in
/// their builders, their levels kept), each struct, list and map node takes its slots, validity and list lengths
/// from the levels of its first leaf (the rules of <see cref="ReadNode"/>). The other leaves must agree: the array
/// lengths are checked once a column is assembled.
/// </summary>
internal static class NestedAssembler
{
    /// <summary>The builder tree of a column, its leaves the readers' builders.</summary>
    /// <remarks>Built in <see cref="ReadNode.BuildType"/>: variants as their Parquet fields (put together after export).</remarks>
    public static NativeColumnBuilder CreateBuilder(ReadNode node, IReadOnlyDictionary<ReadNode, LeafReader> readers) => node.Kind switch
    {
        ReadKind.Leaf => readers[node].Builder,
        ReadKind.Struct or ReadKind.Variant => new NativeStructBuilder((StructType)node.BuildType, [.. node.Children.Select(c => CreateBuilder(c, readers))]),
        ReadKind.FixedSizeList => new NativeFixedSizeListBuilder((FixedSizeListType)node.BuildType, CreateBuilder(node.Children[0], readers)),
        _ => new NativeListBuilder(node.BuildType, CreateBuilder(node.Children[0], readers)), // lists and maps
    };

    /// <summary>Assembles the batch read by the leaves into the builders of <paramref name="node"/>.</summary>
    /// <exception cref="ParquetFormatException">The leaves disagree, a fixed-size list has another length, or the levels are inconsistent.</exception>
    public static void Assemble(ReadNode node, NativeColumnBuilder builder, IReadOnlyDictionary<ReadNode, LeafReader> readers, string where)
    {
        if (node.Kind == ReadKind.Leaf) return;
        LeafReader source = readers[node.FirstLeaf];
        ReadOnlySpan<byte> def = source.BatchDefinitions, rep = source.BatchRepetitions;
        NativeScratch<byte> maskScratch = default;
        NativeScratch<int> lengthScratch = default;
        try
        {
            maskScratch.Reserve(Math.Max(1, def.Length));
            Span<byte> mask = maskScratch.AsSpan(0, Math.Max(1, def.Length));
            switch (node.Kind)
            {
                case ReadKind.Struct or ReadKind.Variant:
                {
                    int slots = Structs(def, rep, mask, node);
                    ((NativeStructBuilder)builder).EndStructs(mask[..slots]);
                    break;
                }
                default: // lists, maps, fixed-size lists
                {
                    lengthScratch.Reserve(Math.Max(1, def.Length));
                    Span<int> lengths = lengthScratch.AsSpan(0, Math.Max(1, def.Length));
                    var (slots, nulls) = Lists(def, rep, mask, lengths, node);
                    if (node.Kind == ReadKind.FixedSizeList)
                    {
                        for (int k = 0; k < slots; k++)
                        {
                            if (mask[k] != 0 && lengths[k] != node.ListSize)
                                throw new ParquetFormatException($"'{where}' is a fixed-size list of {node.ListSize}, but an entry holds {lengths[k]} items.");
                        }
                        ((NativeFixedSizeListBuilder)builder).AppendSlots(slots, nulls == 0 ? default : mask[..slots]);
                    }
                    else ((NativeListBuilder)builder).AppendLists(lengths[..slots], nulls == 0 ? default : mask[..slots]);
                    break;
                }
            }
        }
        finally
        {
            maskScratch.Dispose();
            lengthScratch.Dispose();
        }

        for (int c = 0; c < node.Children.Length; c++)
        {
            ReadNode child = node.Children[c];
            NativeColumnBuilder childBuilder = builder switch
            {
                NativeStructBuilder s => s.Children[c],
                NativeListBuilder l => l.Values,
                NativeFixedSizeListBuilder f => f.Values,
                _ => throw new InvalidOperationException(),
            };
            Assemble(child, childBuilder, readers, $"{where}.{child.Field.Name}");
            long expected = builder switch
            {
                NativeStructBuilder s => s.Length,
                NativeListBuilder l => l.ItemCount,
                NativeFixedSizeListBuilder f => f.Length * f.ListSize,
                _ => 0,
            };
            if (childBuilder.Length != expected)
                throw new ParquetFormatException($"The columns under '{where}' disagree: '{child.Field.Name}' holds {childBuilder.Length} entries where {expected} are expected.");
        }

        // The loops below are branch-free (an entry's kind is data: a list's items and its empty or null lists come
        // mixed) and apart from the try above, whose locals would live on the stack. The mask byte (and length) written
        // for an entry that starts no slot is overwritten by the next slot's.

        // A struct's slots and their validity; returns the slots.
        static int Structs(ReadOnlySpan<byte> def, ReadOnlySpan<byte> rep, Span<byte> mask, ReadNode node)
        {
            int slots = 0, slotRep = node.SlotRep, slotDef = node.SlotDef, nullDef = node.NullDef;
            for (int i = 0; i < def.Length; i++)
            {
                int d = def[i];
                mask[slots] = (byte)Bit(d >= nullDef);
                slots += Bit(rep[i] <= slotRep) & Bit(d >= slotDef);
            }
            return slots;
        }

        // A list's slots, their validity and lengths: an entry starts a slot, adds an item to the last one, or neither
        // (deeper, or empty above the slots). Up to the first slot apart (an item there continues no list); then the
        // last slot's length is kept in a register and stored every entry (no load of what was just stored).
        static (int Slots, int Nulls) Lists(ReadOnlySpan<byte> def, ReadOnlySpan<byte> rep, Span<byte> mask, Span<int> lengths, ReadNode node)
        {
            int slots = 0, nulls = 0, slotRep = node.SlotRep, slotDef = node.SlotDef, nullDef = node.NullDef;
            int elementRep = node.ElementRep, elementDef = node.ElementDef;
            int i = 0;
            for (; i < def.Length && slots == 0; i++)
            {
                if (rep[i] <= slotRep && def[i] >= slotDef)
                {
                    mask[0] = (byte)Bit(def[i] >= nullDef);
                    nulls += mask[0] ^ 1;
                    lengths[slots++] = Bit(def[i] >= elementDef);
                }
                else if (rep[i] == elementRep) throw new ParquetFormatException("an element continues a list that never started.");
            }
            int length = slots > 0 ? lengths[0] : 0;
            for (; i < def.Length; i++)
            {
                int r = rep[i], d = def[i];
                int slot = Bit(r <= slotRep) & Bit(d >= slotDef), valid = Bit(d >= nullDef);
                lengths[slots - 1] = length;
                mask[slots] = (byte)valid;
                nulls += slot & (valid ^ 1);
                // A new slot's length is 0 or 1; else the last one's grows by an item.
                length = ((length + Bit(r == elementRep)) & (slot - 1)) | (Bit(d >= elementDef) & -slot);
                slots += slot;
            }
            if (slots > 0) lengths[slots - 1] = length;
            return (slots, nulls);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        static int Bit(bool value) => value ? 1 : 0;
    }
}
